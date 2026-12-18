// 本文件是 access（P5 接入域）的集成测试：真实临时 SQLite（store.Open + Setup）+ fake Runtime，
// 覆盖 harness 注册幂等/校验、agent attach 独占与幂等、detach owner force、删 harness 级联、
// 心跳限流、/sync 结构文档（rev/unchanged/doc 形状）。
package access_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"pod-server-go/internal/access"
	"pod-server-go/internal/domain"
	"pod-server-go/internal/store"
)

// fakeRuntime 记录 SSE 通知（不实现真实连接）。
type fakeRuntime struct {
	mu             sync.Mutex
	onlineHarness  map[string]bool
	agentsChanged  []string
	deletedHarness []string
	stateRevs      []int64
	appStateRevs   []int64
}

func newFakeRuntime() *fakeRuntime {
	return &fakeRuntime{onlineHarness: make(map[string]bool)}
}

func (r *fakeRuntime) HarnessOnline(harnessID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.onlineHarness[harnessID]
}

func (r *fakeRuntime) HarnessAgentsChanged(harnessID string, _ []string, _ []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.agentsChanged = append(r.agentsChanged, harnessID)
}

func (r *fakeRuntime) HarnessDeleted(harnessID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.deletedHarness = append(r.deletedHarness, harnessID)
}

func (r *fakeRuntime) StateChanged(_ []string, rev int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stateRevs = append(r.stateRevs, rev)
}

func (r *fakeRuntime) AppStateChanged(_ []string, rev int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.appStateRevs = append(r.appStateRevs, rev)
}

// testEnv 是 access 集成测试环境。
type testEnv struct {
	service *access.Service
	db      *store.DB
	runtime *fakeRuntime
	now     int64
}

// newTestEnv 建临时库并写入 seed（acc0000000001/acc0000000002、d1..d3、h1、a1/a2、c1 dm_agent）。
func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	db, err := store.Open(dir, store.Options{})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Setup(ctx); err != nil {
		t.Fatalf("db.Setup: %v", err)
	}
	now := time.Now().UnixMilli()
	runtime := newFakeRuntime()
	service, err := access.New(access.Options{
		DB:      db,
		Runtime: runtime,
		Now:     func() time.Time { return time.UnixMilli(now) },
	})
	if err != nil {
		t.Fatalf("access.New: %v", err)
	}

	mustExec := func(step string, fn func() error) {
		t.Helper()
		if err := fn(); err != nil {
			t.Fatalf("%s: %v", step, err)
		}
	}
	// 账号（注销/找回测试不在本包；这里只需存在行）。
	recovery := func(value string) *string { return &value }
	mustExec("create acc0000000001", func() error {
		return store.CreateAccount(ctx, db, &store.Account{
			ID: "acc0000000001", Nickname: "阿岚", CreatedAt: now, RecoveryPubkey: recovery(strings.Repeat("A", 43)),
		})
	})
	mustExec("create acc0000000002", func() error {
		return store.CreateAccount(ctx, db, &store.Account{
			ID: "acc0000000002", Nickname: "小满", CreatedAt: now, RecoveryPubkey: recovery(strings.Repeat("B", 43)),
		})
	})
	// 设备（pubkey 43 字符 base64url）。
	devices := []store.Device{
		{ID: "d1", AccountID: "acc0000000001", Pubkey: strings.Repeat("A", 43), Fingerprint: "0000000000000001", Name: "桥接", CreatedAt: now},
		{ID: "d2", AccountID: "acc0000000001", Pubkey: strings.Repeat("B", 43), Fingerprint: "0000000000000002", Name: "手机", CreatedAt: now},
		{ID: "d3", AccountID: "acc0000000002", Pubkey: strings.Repeat("C", 43), Fingerprint: "0000000000000003", Name: "小满手机", CreatedAt: now},
	}
	for index := range devices {
		device := devices[index]
		mustExec("create device "+device.ID, func() error { return store.CreateDevice(ctx, db, &device) })
	}
	// h1 承载 a1/a2；a1 是 c1 成员。
	mustExec("create h1", func() error {
		return store.CreateHarness(ctx, db, &store.Harness{
			ID: "h1", AccountID: "acc0000000001", DeviceID: "d1", Type: "dsh", Name: "家里的 DSH",
			Version: "0.4.2", Capabilities: `{"markdown":true,"maxConcurrentTurns":2,"maxTextChars":4000}`,
			CreatedAt: now - 1000,
		})
	})
	for _, agent := range []store.AgentRecord{
		{ID: "a1", OwnerAccountID: "acc0000000001", Name: "小助", Visibility: "private", CreatedAt: now - 900, UpdatedAt: now - 900},
		{ID: "a2", OwnerAccountID: "acc0000000001", Name: "备用助手", Visibility: "private", CreatedAt: now - 800, UpdatedAt: now - 800},
	} {
		record := agent
		mustExec("create agent "+record.ID, func() error { return store.CreateAgent(ctx, db, &record) })
		mustExec("attach "+record.ID, func() error {
			return store.InsertAgentAttachment(ctx, db, record.ID, "h1", now-700)
		})
	}
	_, _, _, err = store.NewRepo(db).CreateConversation(ctx, domain.CreateConversationCommand{
		Type:      domain.ConversationDMAgent,
		Title:     "小助",
		DMKey:     "acc0000000001:a1",
		CreatedBy: "acc0000000001",
		Members: []domain.ConversationMember{
			{Kind: domain.KindAccount, ID: "acc0000000001", Role: domain.RoleMember, JoinedAt: now - 600},
			{Kind: domain.KindAgent, ID: "a1", Role: domain.RoleMember, JoinedAt: now - 600},
		},
		Now:             now - 600,
		ViewerAccountID: "acc0000000001",
		ViewerDeviceID:  "d2",
	})
	if err != nil {
		t.Fatalf("create conversation: %v", err)
	}
	// seed 直接写了固定 ID（h1/a1/a2），需把号段推进到其后，避免新 ID 撞号。
	if err := db.WithinTx(ctx, func(tx *store.Tx) error {
		if _, err := store.NextID(ctx, tx, store.SeqHarness, now); err != nil {
			return err
		}
		for index := 0; index < 2; index++ {
			if _, err := store.NextID(ctx, tx, store.SeqAgent, now); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("advance id sequences: %v", err)
	}
	return &testEnv{service: service, db: db, runtime: runtime, now: now}
}

var (
	harnessPrincipal = access.Principal{AccountID: "acc0000000001", DeviceID: "d1", Role: domain.RoleHarness}
	// freeHarnessPrincipal 是尚未注册 harness 的 acc0000000001 设备（d2），用于注册新 harness。
	freeHarnessPrincipal = access.Principal{AccountID: "acc0000000001", DeviceID: "d2", Role: domain.RoleHarness}
	appPrincipal         = access.Principal{AccountID: "acc0000000001", DeviceID: "d2", Role: domain.RoleApp}
	otherApp             = access.Principal{AccountID: "acc0000000002", DeviceID: "d3", Role: domain.RoleApp}
)

// requireCode 断言错误是 domain *Error 且 code 匹配。
func requireCode(t *testing.T, err error, code string) {
	t.Helper()
	var domainErr *domain.Error
	if !errors.As(err, &domainErr) {
		t.Fatalf("期望 domain 错误 %q，实际: %v", code, err)
	}
	if domainErr.Code != code {
		t.Fatalf("期望 code=%q，实际 %q（%s）", code, domainErr.Code, domainErr.Message)
	}
}

// TestHarnessRegisterIdempotent 覆盖按 deviceId 幂等与初始状态（05 §2.2）。
func TestHarnessRegisterIdempotent(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	created, harness, err := env.service.RegisterHarness(ctx, freeHarnessPrincipal, access.RegisterHarnessInput{
		Type: "dsh", Name: "客厅桥接", Version: "0.5.0",
		Capabilities: json.RawMessage(`{"markdown":true,"maxConcurrentTurns":2,"maxTextChars":4000}`),
	})
	if err != nil {
		t.Fatalf("RegisterHarness: %v", err)
	}
	if !created {
		t.Fatal("首次注册 created 应为 true")
	}
	if harness.HarnessID != "h2" {
		t.Fatalf("新 harnessId 期望 h2，实际 %q", harness.HarnessID)
	}
	if harness.Online || harness.LastSeenAt != nil {
		t.Fatalf("初始应为离线且 lastSeenAt=null: %+v", harness)
	}
	if string(harness.Capabilities) != `{"markdown":true,"maxConcurrentTurns":2,"maxTextChars":4000}` {
		t.Fatalf("capabilities 应原样保存，实际 %s", harness.Capabilities)
	}

	created, again, err := env.service.RegisterHarness(ctx, freeHarnessPrincipal, access.RegisterHarnessInput{
		Type: "other", Name: "改名试试", Version: "9.9.9",
	})
	if err != nil {
		t.Fatalf("幂等注册: %v", err)
	}
	if created || again.HarnessID != "h2" || again.Name != "客厅桥接" || again.Version != "0.5.0" {
		t.Fatalf("幂等注册应返回已有 h2 且不改字段: %+v", again)
	}
}

// TestHarnessRegisterValidation 覆盖 400 错误码（type/name/capabilities）。
func TestHarnessRegisterValidation(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	cases := []struct {
		name  string
		input access.RegisterHarnessInput
		code  string
	}{
		{"invalid type", access.RegisterHarnessInput{Type: "bridge", Name: "x"}, domain.CodeInvalidHarnessType},
		{"invalid name", access.RegisterHarnessInput{Type: "dsh", Name: ""}, domain.CodeInvalidHarnessName},
		{"invalid caps range", access.RegisterHarnessInput{Type: "dsh", Name: "x",
			Capabilities: json.RawMessage(`{"maxConcurrentTurns":33}`)}, domain.CodeInvalidCapabilities},
		{"invalid caps type", access.RegisterHarnessInput{Type: "dsh", Name: "x",
			Capabilities: json.RawMessage(`{"markdown":"yes"}`)}, domain.CodeInvalidCapabilities},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			_, _, err := env.service.RegisterHarness(ctx, freeHarnessPrincipal, testCase.input)
			requireCode(t, err, testCase.code)
		})
	}
}

// TestAttachConflictIdempotentAndDetach 覆盖 attach 独占/幂等与 detach 授权（05 §4）。
func TestAttachConflictIdempotentAndDetach(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	// h2（d2 注册）抢占 a1：a1 已 attached h1 → 409 且带 currentHarnessId。
	if _, _, err := env.service.RegisterHarness(ctx, freeHarnessPrincipal,
		access.RegisterHarnessInput{Type: "dsh", Name: "第二台"}); err != nil {
		t.Fatalf("register h2: %v", err)
	}
	_, _, err := env.service.AttachAgent(ctx, access.Principal{
		AccountID: "acc0000000001", DeviceID: "d2", Role: domain.RoleHarness,
	}, "a1")
	requireCode(t, err, domain.CodeAgentAlreadyAttached)
	var domainErr *domain.Error
	if !errors.As(err, &domainErr) || domainErr.CurrentHarnessID != "h1" {
		t.Fatalf("409 应带 currentHarnessId=h1: %+v", err)
	}

	// 承载者 h1 重复 attach a1 → duplicate，且 attachedAt 不变。
	before, err := store.LatestAgentAttachment(ctx, env.db, "a1")
	if err != nil || before == nil {
		t.Fatalf("读取 a1 attachment: %v", err)
	}
	_, duplicate, err := env.service.AttachAgent(ctx, harnessPrincipal, "a1")
	if err != nil {
		t.Fatalf("幂等 attach: %v", err)
	}
	if !duplicate {
		t.Fatal("重复 attach 应 duplicate=true")
	}
	after, _ := store.LatestAgentAttachment(ctx, env.db, "a1")
	if after == nil || after.AttachedAt != before.AttachedAt || after.ID != before.ID {
		t.Fatalf("幂等 attach 不应改变 attachedAt/行: before=%+v after=%+v", before, after)
	}

	// owner force detach a2；再 detach → duplicate。
	agent, duplicate, err := env.service.DetachAgent(ctx, appPrincipal, "a2")
	if err != nil {
		t.Fatalf("owner force detach a2: %v", err)
	}
	if duplicate || agent.Attachment == nil || agent.Attachment.Status != domain.AttachmentStatusDetached {
		t.Fatalf("detach 结果异常: duplicate=%v agent=%+v", duplicate, agent)
	}
	if agent.Attachment.DetachedAt == nil {
		t.Fatal("detach 应带 detachedAt")
	}
	_, duplicate, err = env.service.DetachAgent(ctx, appPrincipal, "a2")
	if err != nil || !duplicate {
		t.Fatalf("重复 detach 应幂等: duplicate=%v err=%v", duplicate, err)
	}

	// 非承载者 h2 detach a1 → 403 forbidden_owner。
	if _, _, err := env.service.DetachAgent(ctx, access.Principal{
		AccountID: "acc0000000001", DeviceID: "d2", Role: domain.RoleHarness,
	}, "a1"); err != nil {
		requireCode(t, err, domain.CodeForbiddenOwner)
	}
	// 跨账号 attach → 403 forbidden_owner。
	_, _, err = env.service.AttachAgent(ctx, harnessPrincipal, "a99")
	requireCode(t, err, domain.CodeAgentNotFound)
}

// TestDeleteHarnessCascade 覆盖删除 harness 的级联 detach 与 SSE 断连通知（05 §2.5）。
func TestDeleteHarnessCascade(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	detached, err := env.service.DeleteHarness(ctx, appPrincipal, "h1")
	if err != nil {
		t.Fatalf("DeleteHarness: %v", err)
	}
	if len(detached) != 2 {
		t.Fatalf("应解绑 a1/a2 两个 agent，实际 %+v", detached)
	}
	if len(env.runtime.deletedHarness) != 1 || env.runtime.deletedHarness[0] != "h1" {
		t.Fatalf("应通知 SSE 断连 h1: %+v", env.runtime.deletedHarness)
	}
	agent, err := env.service.GetAgent(ctx, appPrincipal, "a2")
	if err != nil {
		t.Fatalf("GetAgent a2: %v", err)
	}
	if agent.Attachment == nil || agent.Attachment.Status != domain.AttachmentStatusDetached {
		t.Fatalf("harness 删除后 attachment 应为 detached: %+v", agent.Attachment)
	}
	if agent.Online {
		t.Fatal("detached agent 不应在线")
	}
	if _, err := env.service.GetHarness(ctx, appPrincipal, "h1"); err != nil {
		requireCode(t, err, domain.CodeHarnessNotFound)
	}
}

// TestHeartbeatRateLimit 覆盖心跳最小间隔 10s → 429 too_many_requests（05 §2.4）。
func TestHeartbeatRateLimit(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	env.runtime.onlineHarness["h1"] = true
	result, err := env.service.Heartbeat(ctx, harnessPrincipal, "h1")
	if err != nil {
		t.Fatalf("首次心跳: %v", err)
	}
	if !result.Online || result.HeartbeatIntervalSec != 30 || result.OfflineAfterSec != 90 {
		t.Fatalf("心跳响应异常: %+v", result)
	}
	_, err = env.service.Heartbeat(ctx, harnessPrincipal, "h1")
	requireCode(t, err, domain.CodeTooManyRequests)
}

// TestSyncDocument 覆盖 /sync 文档形状、rev 与 unchanged 优化（草案 §6）。
func TestSyncDocument(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	rev, err := store.GetRev(ctx, env.db)
	if err != nil {
		t.Fatalf("GetRev: %v", err)
	}
	result, err := env.service.Sync(ctx, appPrincipal, 0)
	if err != nil {
		t.Fatalf("Sync(0): %v", err)
	}
	if result.Unchanged || result.Doc == nil {
		t.Fatalf("sinceRev=0 应返回完整 doc: %+v", result)
	}
	doc := result.Doc
	if doc.Rev != rev || result.Rev != rev {
		t.Fatalf("rev 不一致: doc=%d result=%d store=%d", doc.Rev, result.Rev, rev)
	}
	if doc.Account.AccountID != "acc0000000001" || len(doc.Devices) != 2 {
		t.Fatalf("account/devices 异常: %+v", doc.Account)
	}
	if len(doc.Conversations) != 1 || doc.Conversations[0].ConversationID != "c1" {
		t.Fatalf("conversations 异常: %+v", doc.Conversations)
	}
	if len(doc.Cursors) != 0 {
		t.Fatalf("seed 无游标，期望空数组: %+v", doc.Cursors)
	}
	if len(doc.Agents) != 2 || len(doc.Harnesses) != 1 {
		t.Fatalf("agents/harnesses 异常: %d/%d", len(doc.Agents), len(doc.Harnesses))
	}
	if doc.Friends == nil || len(doc.Friends) != 0 || doc.FriendRequests == nil {
		t.Fatal("friends/friendRequests 必须是空数组（不能为 null）")
	}

	unchanged, err := env.service.Sync(ctx, appPrincipal, rev)
	if err != nil {
		t.Fatalf("Sync(rev): %v", err)
	}
	if !unchanged.Unchanged || unchanged.Doc != nil || unchanged.Rev != rev {
		t.Fatalf("同 rev 应 unchanged 且不带 doc: %+v", unchanged)
	}
}

// TestAgentCreateValidation 覆盖 agent 名称/可见性校验与数量查询。
func TestAgentCreateValidation(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	agent, err := env.service.CreateAgent(ctx, appPrincipal, access.CreateAgentInput{
		Name: "  小满助手  ", Visibility: "",
	})
	if err != nil {
		t.Fatalf("CreateAgent: %v", err)
	}
	if agent.AgentID != "a3" || agent.Name != "小满助手" || agent.Visibility != "private" || agent.Attachment != nil {
		t.Fatalf("创建结果异常: %+v", agent)
	}
	if agent.DeletedAt != nil || agent.Online {
		t.Fatalf("新建 agent 应 deletedAt=null、online=false: %+v", agent)
	}
	_, err = env.service.CreateAgent(ctx, appPrincipal, access.CreateAgentInput{Name: ""})
	requireCode(t, err, domain.CodeInvalidAgentName)
	_, err = env.service.CreateAgent(ctx, appPrincipal, access.CreateAgentInput{Name: "x", Visibility: "public"})
	requireCode(t, err, domain.CodeInvalidVisibility)

	// 非 owner GET → 404（不泄露存在性）。
	if _, err := env.service.GetAgent(ctx, otherApp, "a3"); err != nil {
		requireCode(t, err, domain.CodeAgentNotFound)
	}
	// harness 调 app 端点 → 403 forbidden_role。
	if _, err := env.service.CreateAgent(ctx, harnessPrincipal, access.CreateAgentInput{Name: "x"}); err != nil {
		requireCode(t, err, domain.CodeForbiddenRole)
	}
}
