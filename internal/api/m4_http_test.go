// 本文件是 M4 契约 §3.1/§3.2 的 HTTP 层测试（真实 SQLite + 真实 auth/access service + api.Server）：
//
//   - POST /auth/devices/{deviceId}/purge：401/403 角色门禁、404 未知/跨账号、400 当前设备、
//     409 未吊销、200 {ok:true,deviceId}；成功后 devices/tokens/device_roles/harnesses/
//     agent_attachments/cursors 级联清理、device_requests.approved_by SET NULL、其他设备/账号不受影响；
//     重复删除 404；不向已吊销设备发 device_revoked（auth 事件层单测已断言事件类型，本文件断 HTTP 行为）。
//   - DELETE /agents/{id}：仅 owner app 可删；只软删，attachment 行仍 attached、harness 仍在线、
//     同 harness 的 a2 仍 attached/online；不触发 HarnessAgentsChanged，也不做 app+harness 的 state
//     广播（只向 app 连接推 state）；仍 bump rev；
//     重复删 404、跨账号 403、harness 角色 403；随后 DELETE /auth/devices/{harnessDevice} 仍级联 detach；
//     再 purge 该设备清除 harness/attachments。
package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"pod-server-go/internal/access"
	"pod-server-go/internal/auth"
	"pod-server-go/internal/config"
	"pod-server-go/internal/domain"
	"pod-server-go/internal/store"
)

// m4Runtime 是 access.Runtime 的测试替身：记录 SSE 通知，不建立真实连接。
type m4Runtime struct {
	online         map[string]bool
	agentsChanged  []string
	deletedHarness []string
	stateRevs      []int64
	appStateRevs   []int64
}

func newM4Runtime() *m4Runtime { return &m4Runtime{online: make(map[string]bool)} }

func (r *m4Runtime) HarnessOnline(harnessID string) bool { return r.online[harnessID] }

func (r *m4Runtime) HarnessAgentsChanged(harnessID string, _ []string, _ []string) {
	r.agentsChanged = append(r.agentsChanged, harnessID)
}

func (r *m4Runtime) HarnessDeleted(harnessID string) {
	r.deletedHarness = append(r.deletedHarness, harnessID)
}

func (r *m4Runtime) StateChanged(_ []string, rev int64) {
	r.stateRevs = append(r.stateRevs, rev)
}

func (r *m4Runtime) AppStateChanged(_ []string, rev int64) {
	r.appStateRevs = append(r.appStateRevs, rev)
}

// m4APITestEnv 是同时装配 auth + access 的 HTTP 测试环境。
type m4APITestEnv struct {
	*v4APITestEnv
	access  *access.Service
	runtime *m4Runtime
}

// newM4APITestEnv 建临时库 + 真实 auth/access 服务 + 完整 api.Server。
func newM4APITestEnv(t *testing.T) *m4APITestEnv {
	t.Helper()
	ctx := context.Background()
	db, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Setup(ctx); err != nil {
		t.Fatalf("db.Setup: %v", err)
	}
	hasher := auth.NewArgon2idHasher(8*1024, 1, 1, 16, 32)
	authService, err := auth.NewService(auth.ServiceOptions{
		Repo: auth.NewRepository(db, store.AuthExtras{}),
		Config: auth.ConfigFrom(config.Config{
			Registration: config.Registration{Mode: config.ModeOpen},
			Auth:         config.Auth{MaxDevicesPerAccount: 10},
		}),
		Logger:         slog.New(slog.DiscardHandler),
		Now:            time.Now,
		Passwords:      hasher,
		AccountAdmin:   auth.NewAccountAdmin(db),
		DeviceRequests: auth.NewDeviceRequestAdmin(db),
	})
	if err != nil {
		t.Fatalf("auth.NewService: %v", err)
	}
	t.Cleanup(func() { _ = authService.Close() })
	runtime := newM4Runtime()
	accessService, err := access.New(access.Options{
		DB:      db,
		Runtime: runtime,
		Logger:  slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatalf("access.New: %v", err)
	}
	server, err := New(Options{
		Config: config.Config{ServerName: "Pod Relay", Registration: config.Registration{Mode: config.ModeOpen}},
		Logger: slog.New(slog.DiscardHandler),
		Deps: Deps{
			Auth:   AuthDeps{Service: authService},
			Access: AccessDeps{Service: accessService},
		},
	})
	if err != nil {
		t.Fatalf("api.New: %v", err)
	}
	return &m4APITestEnv{
		v4APITestEnv: &v4APITestEnv{handler: server.Handler(), db: db, service: authService},
		access:       accessService,
		runtime:      runtime,
	}
}

// m4HarnessEnv 是一套「一个 app 账号 + 一台 harness 设备（承载 a1/a2）」的 HTTP 测试世界。
type m4HarnessEnv struct {
	*m4APITestEnv
	account         registeredAccount
	harnessDeviceID string
	harnessID       string
	harnessToken    string
	harnessDigest   string
	a1              string
	a2              string
}

// bearer 构造 Authorization 头。
func bearer(token string) map[string]string {
	return map[string]string{"Authorization": "Bearer " + token}
}

// newM4HarnessEnv 注册 app 账号（d1），直接 seed 一台 harness 设备（下一个号段 ID）、harness h1 与
// harness token；再通过真实 HTTP 端点创建 a1/a2 并 attach 到 h1。
func newM4HarnessEnv(t *testing.T) *m4HarnessEnv {
	t.Helper()
	env := newM4APITestEnv(t)
	ctx := context.Background()
	account := env.registerAccount(t, "阿岚")
	now := time.Now().UnixMilli()

	// 分配下一个设备号段 ID 作为 harness 设备（不复用注册产生的 d1）。
	var deviceID string
	if err := env.db.WithinTx(ctx, func(tx *store.Tx) error {
		id, err := store.NextID(ctx, tx, store.SeqDevice, now)
		deviceID = id
		return err
	}); err != nil {
		t.Fatalf("allocate harness device id: %v", err)
	}
	pubkey := strings.Repeat("H", 43)
	if err := store.CreateDevice(ctx, env.db, &store.Device{
		ID: deviceID, AccountID: account.AccountID, Pubkey: pubkey,
		Fingerprint: "00000000000000aa", Name: "桥接", CreatedAt: now,
	}); err != nil {
		t.Fatalf("create harness device: %v", err)
	}
	if err := store.AddDeviceRole(ctx, env.db, deviceID, string(auth.RoleHarness), now); err != nil {
		t.Fatalf("add harness role: %v", err)
	}
	// token 明文须为 43 字符 base64url（auth.Authenticate 形态校验）；直接播种而非走登录。
	harnessToken := strings.Repeat("h", 43)
	digest := auth.TokenDigest(harnessToken)
	if err := store.InsertToken(ctx, env.db, &store.Token{
		AccountID: account.AccountID, DeviceID: deviceID, Role: store.TokenRoleHarness,
		Digest: digest, CreatedAt: now,
	}); err != nil {
		t.Fatalf("insert harness token: %v", err)
	}

	var harnessID string
	if err := env.db.WithinTx(ctx, func(tx *store.Tx) error {
		id, err := store.NextID(ctx, tx, store.SeqHarness, now)
		harnessID = id
		return err
	}); err != nil {
		t.Fatalf("allocate harness id: %v", err)
	}
	if err := store.CreateHarness(ctx, env.db, &store.Harness{
		ID: harnessID, AccountID: account.AccountID, DeviceID: deviceID,
		Type: "dsh", Name: "家里的 DSH", Version: "0.4.2", Capabilities: `{}`, CreatedAt: now,
	}); err != nil {
		t.Fatalf("create harness: %v", err)
	}
	world := &m4HarnessEnv{
		m4APITestEnv: env, account: account, harnessDeviceID: deviceID,
		harnessID: harnessID, harnessToken: harnessToken, harnessDigest: digest,
	}
	world.runtime.online[harnessID] = true

	world.a1 = world.createAgentHTTP(t, "小助")
	world.a2 = world.createAgentHTTP(t, "备用助手")
	for _, agentID := range []string{world.a1, world.a2} {
		recorder := env.doJSON(t, http.MethodPost, "/agents/"+agentID+"/attach", map[string]any{}, bearer(harnessToken))
		if recorder.Code != http.StatusOK {
			t.Fatalf("attach %s 应 200，实际 %d: %s", agentID, recorder.Code, recorder.Body.String())
		}
	}
	// 两次 attach 会触发 harness agents_changed 与 state；清空基线，后续只断言被测操作的通知。
	world.runtime.agentsChanged = nil
	world.runtime.deletedHarness = nil
	world.runtime.stateRevs = nil
	world.runtime.appStateRevs = nil
	return world
}

// createAgentHTTP 通过 POST /agents 创建 agent，返回 agentId。
func (w *m4HarnessEnv) createAgentHTTP(t *testing.T, name string) string {
	t.Helper()
	recorder := w.doJSON(t, http.MethodPost, "/agents", map[string]any{"name": name}, bearer(w.account.Token))
	if recorder.Code != http.StatusOK {
		t.Fatalf("POST /agents 应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	agent, _ := decodeMap(t, recorder)["agent"].(map[string]any)
	agentID, _ := agent["agentId"].(string)
	if agentID == "" {
		t.Fatalf("POST /agents 响应缺 agentId: %s", recorder.Body.String())
	}
	return agentID
}

// TestHTTPDeleteAgentKeepsAttachmentAndHarness 覆盖 DELETE /agents/{id} 的新语义（HTTP 层）。
func TestHTTPDeleteAgentKeepsAttachmentAndHarness(t *testing.T) {
	world := newM4HarnessEnv(t)
	env := world.m4APITestEnv
	ctx := context.Background()
	other := env.registerAccount(t, "小满")

	// 权限边界不变：跨账号 app → 403 forbidden_owner；harness 角色 → 403 forbidden_role。
	recorder := env.doJSON(t, http.MethodDelete, "/agents/"+world.a1, nil, bearer(other.Token))
	if recorder.Code != http.StatusForbidden {
		t.Fatalf("跨账号删 agent 应 403，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	if code := decodeMap(t, recorder)["code"]; code != "forbidden_owner" {
		t.Fatalf("跨账号删 agent 错误码应为 forbidden_owner，实际 %+v", code)
	}
	recorder = env.doJSON(t, http.MethodDelete, "/agents/"+world.a1, nil, bearer(world.harnessToken))
	if recorder.Code != http.StatusForbidden {
		t.Fatalf("harness 删 agent 应 403，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	if code := decodeMap(t, recorder)["code"]; code != "forbidden_role" {
		t.Fatalf("harness 删 agent 错误码应为 forbidden_role，实际 %+v", code)
	}

	beforeA1, err := store.LatestAgentAttachment(ctx, env.db, world.a1)
	if err != nil || beforeA1 == nil || beforeA1.Status != "attached" {
		t.Fatalf("seed a1 attachment 应 attached: %+v err=%v", beforeA1, err)
	}
	beforeA2, err := store.LatestAgentAttachment(ctx, env.db, world.a2)
	if err != nil || beforeA2 == nil || beforeA2.Status != "attached" {
		t.Fatalf("seed a2 attachment 应 attached: %+v err=%v", beforeA2, err)
	}
	revBefore, err := store.GetRev(ctx, env.db)
	if err != nil {
		t.Fatalf("GetRev: %v", err)
	}

	// owner app 删除 a1 → 200 {ok:true, agentId, deletedAt}。
	recorder = env.doJSON(t, http.MethodDelete, "/agents/"+world.a1, nil, bearer(world.account.Token))
	if recorder.Code != http.StatusOK {
		t.Fatalf("DELETE /agents/a1 应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	deleted := decodeMap(t, recorder)
	if deleted["ok"] != true || deleted["agentId"] != world.a1 {
		t.Fatalf("删除响应不符: %s", recorder.Body.String())
	}
	if deletedAt, _ := deleted["deletedAt"].(float64); deletedAt <= 0 {
		t.Fatalf("删除响应应带 deletedAt: %s", recorder.Body.String())
	}

	// DB：a1 软删；attachment 行未改（仍 attached、未 detached）；a2 原样。
	agentRow, err := store.GetAgentRecord(ctx, env.db, world.a1)
	if err != nil || agentRow.DeletedAt == nil {
		t.Fatalf("a1 应软删（deleted_at 非空）: %+v err=%v", agentRow, err)
	}
	afterA1, err := store.LatestAgentAttachment(ctx, env.db, world.a1)
	if err != nil || afterA1 == nil || afterA1.ID != beforeA1.ID || afterA1.Status != "attached" || afterA1.DetachedAt != nil {
		t.Fatalf("a1 attachment 行应保持 attached（不得 detach）: before=%+v after=%+v err=%v", beforeA1, afterA1, err)
	}
	afterA2, err := store.LatestAgentAttachment(ctx, env.db, world.a2)
	if err != nil || afterA2 == nil || afterA2.ID != beforeA2.ID || afterA2.Status != "attached" || afterA2.DetachedAt != nil {
		t.Fatalf("a2 attachment 不应受影响: before=%+v after=%+v err=%v", beforeA2, afterA2, err)
	}

	// 无 harness agents_changed / harness_deleted；只推一次 state 且 rev bump 一次。
	if len(env.runtime.agentsChanged) != 0 {
		t.Fatalf("删除 agent 不应向 harness 发 agents_changed: %+v", env.runtime.agentsChanged)
	}
	if len(env.runtime.deletedHarness) != 0 {
		t.Fatalf("删除 agent 不应发 harness_deleted: %+v", env.runtime.deletedHarness)
	}
	revAfter, err := store.GetRev(ctx, env.db)
	if err != nil || revAfter != revBefore+1 {
		t.Fatalf("删除 agent 应 bump rev 一次: before=%d after=%d err=%v", revBefore, revAfter, err)
	}
	if len(env.runtime.stateRevs) != 0 {
		t.Fatalf("删除 agent 不应做 app+harness 的 state 广播（harness 会收到）: %+v", env.runtime.stateRevs)
	}
	if len(env.runtime.appStateRevs) != 1 || env.runtime.appStateRevs[0] != revAfter {
		t.Fatalf("删除 agent 应只向 app 推一次 state（新 rev）: %+v", env.runtime.appStateRevs)
	}

	// GET /agents/a1 → 404 agent_not_found；GET /agents 只剩 a2；重复删 → 404。
	recorder = env.doJSON(t, http.MethodGet, "/agents/"+world.a1, nil, bearer(world.account.Token))
	if recorder.Code != http.StatusNotFound || decodeMap(t, recorder)["code"] != "agent_not_found" {
		t.Fatalf("删除后 GET a1 应 404 agent_not_found，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	recorder = env.doJSON(t, http.MethodGet, "/agents", nil, bearer(world.account.Token))
	if recorder.Code != http.StatusOK {
		t.Fatalf("GET /agents 应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	agentList, _ := decodeMap(t, recorder)["agents"].([]any)
	if len(agentList) != 1 {
		t.Fatalf("GET /agents 应只剩 a2: %s", recorder.Body.String())
	}
	if only, _ := agentList[0].(map[string]any); only["agentId"] != world.a2 {
		t.Fatalf("GET /agents 应只剩 a2，实际 %+v", only)
	}
	recorder = env.doJSON(t, http.MethodDelete, "/agents/"+world.a1, nil, bearer(world.account.Token))
	if recorder.Code != http.StatusNotFound || decodeMap(t, recorder)["code"] != "agent_not_found" {
		t.Fatalf("重复删除应 404 agent_not_found，实际 %d: %s", recorder.Code, recorder.Body.String())
	}

	// h1 仍在线，agents 列表不因删除改变（旧登记保留 a1+a2）；a2 仍 attached/online。
	recorder = env.doJSON(t, http.MethodGet, "/harnesses/"+world.harnessID, nil, bearer(world.account.Token))
	if recorder.Code != http.StatusOK {
		t.Fatalf("GET /harnesses/h1 应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	harness, _ := decodeMap(t, recorder)["harness"].(map[string]any)
	if harness["online"] != true {
		t.Fatalf("删除 a1 后 harness 应仍在线: %s", recorder.Body.String())
	}
	refs, _ := harness["agents"].([]any)
	seen := map[string]bool{}
	for _, ref := range refs {
		if item, _ := ref.(map[string]any); item != nil {
			if agentID, _ := item["agentId"].(string); agentID != "" {
				seen[agentID] = true
			}
		}
	}
	if len(refs) != 2 || !seen[world.a1] || !seen[world.a2] {
		t.Fatalf("GET /harnesses/h1 的 agents 应保留 a1+a2: %s", recorder.Body.String())
	}
	recorder = env.doJSON(t, http.MethodGet, "/agents/"+world.a2, nil, bearer(world.account.Token))
	if recorder.Code != http.StatusOK {
		t.Fatalf("删除 a1 后 GET a2 应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	a2View, _ := decodeMap(t, recorder)["agent"].(map[string]any)
	a2Attachment, _ := a2View["attachment"].(map[string]any)
	if a2View["online"] != true || a2Attachment == nil || a2Attachment["status"] != "attached" {
		t.Fatalf("a2 应仍 online/attached: %s", recorder.Body.String())
	}

	// 吊销 h1 所在设备 d3：仍级联 detach 该 harness 的所有 attachment（含删除 a1 后遗留的 attached 行）。
	recorder = env.doJSON(t, http.MethodDelete, "/auth/devices/"+world.harnessDeviceID, nil, bearer(world.account.Token))
	if recorder.Code != http.StatusOK {
		t.Fatalf("吊销 harness 设备应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	for _, agentID := range []string{world.a1, world.a2} {
		attachment, err := store.LatestAgentAttachment(ctx, env.db, agentID)
		if err != nil || attachment == nil || attachment.Status != "detached" || attachment.DetachedAt == nil {
			t.Fatalf("吊销 harness 设备应级联 detach %s: %+v err=%v", agentID, attachment, err)
		}
	}
}

// TestHTTPPurgeDevice 覆盖 POST /auth/devices/{deviceId}/purge 的状态码/错误码与级联清理。
func TestHTTPPurgeDevice(t *testing.T) {
	world := newM4HarnessEnv(t)
	env := world.m4APITestEnv
	ctx := context.Background()
	other := env.registerAccount(t, "小满")
	app := world.account
	purgePath := func(deviceID string) string { return "/auth/devices/" + deviceID + "/purge" }

	// 未认证 → 401 invalid_token。
	recorder := env.doJSON(t, http.MethodPost, purgePath(world.harnessDeviceID), nil, nil)
	if recorder.Code != http.StatusUnauthorized || decodeMap(t, recorder)["code"] != "invalid_token" {
		t.Fatalf("未认证 purge 应 401 invalid_token，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	// harness 角色 → 403 forbidden_role（app-only）。
	recorder = env.doJSON(t, http.MethodPost, purgePath(world.harnessDeviceID), nil, bearer(world.harnessToken))
	if recorder.Code != http.StatusForbidden || decodeMap(t, recorder)["code"] != "forbidden_role" {
		t.Fatalf("harness 调 purge 应 403 forbidden_role，实际 %d: %s", recorder.Code, recorder.Body.String())
	}

	// 当前设备（d1，未吊销）→ 400 cannot_purge_current_device。
	recorder = env.doJSON(t, http.MethodPost, purgePath(app.DeviceID), nil, bearer(app.Token))
	if recorder.Code != http.StatusBadRequest || decodeMap(t, recorder)["code"] != "cannot_purge_current_device" {
		t.Fatalf("当前设备 purge 应 400 cannot_purge_current_device，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	// 本账号未吊销设备（harness 设备）→ 409 device_not_revoked。
	recorder = env.doJSON(t, http.MethodPost, purgePath(world.harnessDeviceID), nil, bearer(app.Token))
	if recorder.Code != http.StatusConflict || decodeMap(t, recorder)["code"] != "device_not_revoked" {
		t.Fatalf("未吊销设备 purge 应 409 device_not_revoked，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	// 未知设备 → 404 device_not_found。
	recorder = env.doJSON(t, http.MethodPost, purgePath("d99"), nil, bearer(app.Token))
	if recorder.Code != http.StatusNotFound || decodeMap(t, recorder)["code"] != "device_not_found" {
		t.Fatalf("未知设备 purge 应 404 device_not_found，实际 %d: %s", recorder.Code, recorder.Body.String())
	}

	// 跨账号：other 吊销自己的设备 d2，然后 acc1 尝试 purge d2 → 404（不泄露/不删除）。
	recorder = env.doJSON(t, http.MethodDelete, "/auth/devices/"+other.DeviceID, nil, bearer(other.Token))
	if recorder.Code != http.StatusOK {
		t.Fatalf("other 吊销自己设备应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	recorder = env.doJSON(t, http.MethodPost, purgePath(other.DeviceID), nil, bearer(app.Token))
	if recorder.Code != http.StatusNotFound || decodeMap(t, recorder)["code"] != "device_not_found" {
		t.Fatalf("跨账号 purge 应 404 device_not_found，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	if _, err := store.GetDevice(ctx, env.db, other.AccountID, other.DeviceID); err != nil {
		t.Fatalf("跨账号 purge 不得删除 other 的设备: %v", err)
	}

	// 预置级联相关行：为 d3 的 harness 设备建 c1 会话与游标；建 approved_by=d3 的设备请求。
	now := time.Now().UnixMilli()
	repo := store.NewRepo(env.db)
	conversation, created, _, err := repo.CreateConversation(ctx, domain.CreateConversationCommand{
		Type: domain.ConversationDMAgent, Title: "备用助手", DMKey: app.AccountID + ":" + world.a2,
		CreatedBy: app.AccountID,
		Members: []domain.ConversationMember{
			{Kind: domain.KindAccount, ID: app.AccountID, Role: domain.RoleMember, JoinedAt: now},
			{Kind: domain.KindAgent, ID: world.a2, Role: domain.RoleMember, JoinedAt: now},
		},
		Now: now, ViewerAccountID: app.AccountID, ViewerDeviceID: app.DeviceID,
	})
	if err != nil || !created {
		t.Fatalf("create conversation: created=%v err=%v", created, err)
	}
	if _, _, err := repo.SetReadCursor(ctx, domain.SetReadCursorCommand{
		AccountID: app.AccountID, DeviceID: world.harnessDeviceID,
		ConversationID: conversation.ConversationID, Seq: 0, Now: now,
	}); err != nil {
		t.Fatalf("seed cursor: %v", err)
	}
	approvedBy := world.harnessDeviceID
	resolvedAt := now - 10
	if err := store.CreateDeviceRequest(ctx, env.db, &store.DeviceRequest{
		ID: "dr-purge", AccountID: app.AccountID, DeviceID: world.harnessDeviceID,
		Pubkey: strings.Repeat("H", 43), Fingerprint: "00000000000000aa",
		RolesJSON: `["harness"]`, Name: "桥接", State: "approved",
		RequestTokenHash: strings.Repeat("2", 64),
		CreatedAt:        now - 1000, ExpiresAt: now + 60000, ResolvedAt: &resolvedAt, ApprovedBy: &approvedBy,
	}); err != nil {
		t.Fatalf("seed device request: %v", err)
	}

	// 删除 a1（走后端 DELETE agent，留下仍 attached 的遗留行）；随后吊销 d3 并 purge。
	recorder = env.doJSON(t, http.MethodDelete, "/agents/"+world.a1, nil, bearer(app.Token))
	if recorder.Code != http.StatusOK {
		t.Fatalf("删除 a1 应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	recorder = env.doJSON(t, http.MethodDelete, "/auth/devices/"+world.harnessDeviceID, nil, bearer(app.Token))
	if recorder.Code != http.StatusOK {
		t.Fatalf("吊销 d3 应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	revBefore, _ := store.GetRev(ctx, env.db)
	recorder = env.doJSON(t, http.MethodPost, purgePath(world.harnessDeviceID), nil, bearer(app.Token))
	if recorder.Code != http.StatusOK {
		t.Fatalf("purge d3 应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	body := decodeMap(t, recorder)
	if body["ok"] != true || body["deviceId"] != world.harnessDeviceID || len(body) != 2 {
		t.Fatalf("purge 成功响应应为 {ok:true, deviceId}（仅两字段）: %s", recorder.Body.String())
	}

	// 设备行已硬删；d1 仍在；other 的已吊销设备仍在。
	if _, err := store.GetDevice(ctx, env.db, app.AccountID, world.harnessDeviceID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("purge 后 harness 设备应不存在: %v", err)
	}
	if _, err := store.GetDevice(ctx, env.db, app.AccountID, app.DeviceID); err != nil {
		t.Fatalf("当前设备 d1 不应受影响: %v", err)
	}
	if _, err := store.GetDevice(ctx, env.db, other.AccountID, other.DeviceID); err != nil {
		t.Fatalf("other 的已吊销设备不应被 acc1 purge 删除: %v", err)
	}
	// tokens / device_roles / harnesses / agent_attachments / cursors 级联清理。
	if _, err := store.FindToken(ctx, env.db, world.harnessDigest); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("harness token 应随设备级联删除: %v", err)
	}
	if roles, err := store.ListDeviceRoles(ctx, env.db, world.harnessDeviceID); err != nil || len(roles) != 0 {
		t.Fatalf("harness 设备 roles 应级联清空: %v err=%v", roles, err)
	}
	if _, err := store.GetHarness(ctx, env.db, world.harnessID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("harness 行应随设备级联删除: %v", err)
	}
	for _, agentID := range []string{world.a1, world.a2} {
		if attachment, err := store.LatestAgentAttachment(ctx, env.db, agentID); err != nil || attachment != nil {
			t.Fatalf("agent %s attachment 行应随 harness 级联删除: %+v err=%v", agentID, attachment, err)
		}
	}
	if cursors, err := store.ListDeviceCursors(ctx, env.db, app.AccountID, world.harnessDeviceID); err != nil || len(cursors) != 0 {
		t.Fatalf("harness 设备 cursors 应级联清空: %+v err=%v", cursors, err)
	}
	// device_requests：行保留、device_id 保留、approved_by SET NULL。
	request, err := store.GetDeviceRequest(ctx, env.db, app.AccountID, "dr-purge")
	if err != nil {
		t.Fatalf("device_request 应保留: %v", err)
	}
	if request.DeviceID != world.harnessDeviceID || request.ApprovedBy != nil {
		t.Fatalf("device_request 应保留 device_id 且 approved_by=NULL: %+v", request)
	}
	// agent 行仍存在（a1 软删、a2 未删）。
	if a1Row, err := store.GetAgentRecord(ctx, env.db, world.a1); err != nil || a1Row.DeletedAt == nil {
		t.Fatalf("a1 行应保留且仍为软删: %+v err=%v", a1Row, err)
	}
	if a2Row, err := store.GetAgentRecord(ctx, env.db, world.a2); err != nil || a2Row.DeletedAt != nil {
		t.Fatalf("a2 行应保留且未删: %+v err=%v", a2Row, err)
	}
	// rev bump；当前 app token 仍可用（GET /auth/me 200）。
	if revAfter, err := store.GetRev(ctx, env.db); err != nil || revAfter != revBefore+1 {
		t.Fatalf("purge 应 bump rev 一次: before=%d after=%d err=%v", revBefore, revAfter, err)
	}
	recorder = env.doJSON(t, http.MethodGet, "/auth/me", nil, bearer(app.Token))
	if recorder.Code != http.StatusOK {
		t.Fatalf("purge 后当前 app token 应仍有效，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	// 重复删除已不存在 → 404 device_not_found。
	recorder = env.doJSON(t, http.MethodPost, purgePath(world.harnessDeviceID), nil, bearer(app.Token))
	if recorder.Code != http.StatusNotFound || decodeMap(t, recorder)["code"] != "device_not_found" {
		t.Fatalf("重复 purge 应 404 device_not_found，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
}
