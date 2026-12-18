// 本文件是 M4 契约 §3.1（删除已吊销设备 purge）与 §3.2「吊销 harness 设备仍级联 detach」的
// auth 服务层集成测试：真实临时 SQLite（store.Open + Setup）+ 真实 auth.Service + 事件收集。
//
// 覆盖：
//   - PurgeDevice 校验：未知/跨账号 404、当前设备 400、未吊销 409、角色/空 id；
//   - PurgeDevice 硬删后行/级联清理（devices、tokens、device_roles、harnesses→agent_attachments、
//     cursors）与 device_requests.approved_by SET NULL；其他设备/账号/agent/消息不受影响；
//   - 重复删除 → 404；成功只发 state_changed（不发 device_revoked）；
//   - RevokeDevice 级联 detach 该设备 harness 的 attachments（保留 detached 历史行）、bump rev 并推 state，
//     不影响其他 harness 的 attachments；随后 purge 清理全链路。
package auth

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"pod-server-go/internal/domain"
	"pod-server-go/internal/store"
)

// purgeEnv 是 purge/吊销级联测试环境：在 accountEnv 的真实库上换一个带 Emit 的 service。
type purgeEnv struct {
	*accountEnv
	svc    *Service
	events *[]Event
}

// newPurgeEnv 建真实临时库（acc1/d1 app、acc1/acc2、c1 会话与一条消息），并注入事件收集。
func newPurgeEnv(t *testing.T) *purgeEnv {
	t.Helper()
	base := newAccountEnv(t)
	events := make([]Event, 0, 4)
	svc, err := NewService(ServiceOptions{
		Repo:           NewRepository(base.db, store.AuthExtras{}),
		Logger:         slog.New(slog.DiscardHandler),
		Now:            base.clock.Now,
		Passwords:      fakePasswordHasher{},
		AccountAdmin:   NewAccountAdmin(base.db),
		DeviceRequests: NewDeviceRequestAdmin(base.db),
		Emit:           func(event Event) { events = append(events, event) },
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	return &purgeEnv{accountEnv: base, svc: svc, events: &events}
}

// purgeFixture 是 seedPurgeFixtures 的返回值（测试断言用）。
type purgeFixture struct {
	harnessTokenDigest string
	harnessAppDigest   string
	otherAccountDigest string
	otherDeviceDigest  string
}

// seedPurgeFixtures 预置：
//   - d2（acc1）：harness 设备（是否已吊销由 revoked 决定），token×2（harness+app）、roles×2、
//     h1 与 a1/a2（attached h1）、d2 在 c1 的已读游标、approved_by=d2 的 device_request dr1；
//   - d4（acc1）：另一台 active harness 设备（h2 + a3 attached），用于验证吊销/删除的隔离范围；
//   - d3（acc2）：另一账号的已吊销设备（跨账号 404 用例 + 不受影响）。
func seedPurgeFixtures(t *testing.T, env *purgeEnv, revoked bool) purgeFixture {
	t.Helper()
	ctx := context.Background()
	now := env.clock.ms
	fixture := purgeFixture{
		harnessTokenDigest: TokenDigest("purge-harness-token"),
		harnessAppDigest:   TokenDigest("purge-harness-app-token"),
		otherAccountDigest: TokenDigest("purge-other-account-token"),
		otherDeviceDigest:  TokenDigest("purge-other-device-token"),
	}
	platform := "windows"
	revokedAt := int64(0)
	var revokedPtr *int64
	if revoked {
		revokedAt = now - 100
		revokedPtr = &revokedAt
	}
	createDevice := func(id, accountID, pubkey, fingerprint, name string, createdAt int64, revoked *int64) {
		t.Helper()
		if err := store.CreateDevice(ctx, env.db, &store.Device{
			ID: id, AccountID: accountID, Pubkey: pubkey, Fingerprint: fingerprint,
			Name: name, Platform: &platform, CreatedAt: createdAt, RevokedAt: revoked,
		}); err != nil {
			t.Fatalf("create device %s: %v", id, err)
		}
	}
	createDevice("d2", "acc0000000001", strings.Repeat("D", 43), "0000000000000002", "桥接", now+10, revokedPtr)
	createDevice("d3", "acc0000000002", strings.Repeat("E", 43), "0000000000000003", "小满手机", now+20, &revokedAt)
	createDevice("d4", "acc0000000001", strings.Repeat("F", 43), "0000000000000004", "备用桥接", now+30, nil)

	for _, role := range []string{string(RoleApp), string(RoleHarness)} {
		if err := store.AddDeviceRole(ctx, env.db, "d2", role, now); err != nil {
			t.Fatalf("add d2 role: %v", err)
		}
		if err := store.AddDeviceRole(ctx, env.db, "d4", role, now); err != nil {
			t.Fatalf("add d4 role: %v", err)
		}
	}
	if err := store.AddDeviceRole(ctx, env.db, "d3", string(RoleApp), now); err != nil {
		t.Fatalf("add d3 role: %v", err)
	}
	insertToken := func(accountID, deviceID, role, digest string) {
		t.Helper()
		if err := store.InsertToken(ctx, env.db, &store.Token{
			AccountID: accountID, DeviceID: deviceID, Role: role, Digest: digest, CreatedAt: now,
		}); err != nil {
			t.Fatalf("insert token %s/%s: %v", deviceID, role, err)
		}
	}
	insertToken("acc0000000001", "d2", string(RoleHarness), fixture.harnessTokenDigest)
	insertToken("acc0000000001", "d2", string(RoleApp), fixture.harnessAppDigest)
	insertToken("acc0000000002", "d3", string(RoleApp), fixture.otherAccountDigest)
	insertToken("acc0000000001", "d4", string(RoleApp), fixture.otherDeviceDigest)

	if err := store.CreateHarness(ctx, env.db, &store.Harness{
		ID: "h1", AccountID: "acc0000000001", DeviceID: "d2", Type: "dsh", Name: "家里的 DSH",
		Version: "0.4.2", Capabilities: `{}`, CreatedAt: now - 1000,
	}); err != nil {
		t.Fatalf("create h1: %v", err)
	}
	if err := store.CreateHarness(ctx, env.db, &store.Harness{
		ID: "h2", AccountID: "acc0000000001", DeviceID: "d4", Type: "dsh", Name: "备用 DSH",
		Version: "0.4.2", Capabilities: `{}`, CreatedAt: now - 900,
	}); err != nil {
		t.Fatalf("create h2: %v", err)
	}
	for _, agent := range []store.AgentRecord{
		{ID: "a1", OwnerAccountID: "acc0000000001", Name: "小助", Visibility: "private", CreatedAt: now - 900, UpdatedAt: now - 900},
		{ID: "a2", OwnerAccountID: "acc0000000001", Name: "备用助手", Visibility: "private", CreatedAt: now - 800, UpdatedAt: now - 800},
		{ID: "a3", OwnerAccountID: "acc0000000001", Name: "第三助手", Visibility: "private", CreatedAt: now - 700, UpdatedAt: now - 700},
	} {
		record := agent
		if err := store.CreateAgent(ctx, env.db, &record); err != nil {
			t.Fatalf("create agent %s: %v", record.ID, err)
		}
	}
	for _, attach := range []struct{ agentID, harnessID string }{{"a1", "h1"}, {"a2", "h1"}, {"a3", "h2"}} {
		if err := store.InsertAgentAttachment(ctx, env.db, attach.agentID, attach.harnessID, now-600); err != nil {
			t.Fatalf("attach %s→%s: %v", attach.agentID, attach.harnessID, err)
		}
	}
	// d2 在 c1（acc1/acc2 dm_user，newAccountEnv 已建）上的已读游标（FK → devices ON DELETE CASCADE）。
	if _, _, err := store.NewRepo(env.db).SetReadCursor(ctx, domain.SetReadCursorCommand{
		AccountID: "acc0000000001", DeviceID: "d2", ConversationID: "c1", Seq: 0, Now: now,
	}); err != nil {
		t.Fatalf("seed cursor: %v", err)
	}
	// 已处理的设备请求：device_id 无外键（保留原值），approved_by 外键 → 设备删除时 SET NULL。
	approvedBy := "d2"
	resolvedAt := now - 500
	if err := store.CreateDeviceRequest(ctx, env.db, &store.DeviceRequest{
		ID: "dr1", AccountID: "acc0000000001", DeviceID: "d2",
		Pubkey: strings.Repeat("D", 43), Fingerprint: "0000000000000002",
		RolesJSON: `["app"]`, Name: "桥接", State: "approved",
		RequestTokenHash: strings.Repeat("1", 64),
		CreatedAt:        now - 1000, ExpiresAt: now + 60000, ResolvedAt: &resolvedAt, ApprovedBy: &approvedBy,
	}); err != nil {
		t.Fatalf("seed device request: %v", err)
	}
	return fixture
}

// requireAuthCode 断言 auth 错误码。
func requireAuthCode(t *testing.T, authErr *Error, code string) {
	t.Helper()
	if authErr == nil {
		t.Fatalf("期望错误码 %q，实际 nil", code)
	}
	if authErr.Code != code {
		t.Fatalf("期望错误码 %q，实际 %q（%s）", code, authErr.Code, authErr.Message)
	}
}

// countEvents 统计指定类型事件个数。
func countEvents(events []Event, kind EventKind) int {
	count := 0
	for _, event := range events {
		if event.Kind == kind {
			count++
		}
	}
	return count
}

// TestPurgeDeviceErrors 覆盖 purge 的校验顺序、错误码与失败不产生副作用。
func TestPurgeDeviceErrors(t *testing.T) {
	env := newPurgeEnv(t)
	ctx := context.Background()
	seedPurgeFixtures(t, env, true)
	app := appPrincipal("acc0000000001", "d1")
	revBefore, err := store.GetRev(ctx, env.db)
	if err != nil {
		t.Fatalf("GetRev: %v", err)
	}

	// principal 缺失 → 401 invalid_token；harness 角色 → 403 forbidden_role。
	requireAuthCode(t, env.svc.PurgeDevice(ctx, nil, "d2"), CodeInvalidToken)
	requireAuthCode(t, env.svc.PurgeDevice(ctx,
		&Principal{AccountID: "acc0000000001", DeviceID: "d1", Role: RoleHarness}, "d2"), CodeForbiddenRole)
	// 空 deviceId / 未知设备 → 404。
	requireAuthCode(t, env.svc.PurgeDevice(ctx, app, ""), CodeDeviceNotFound)
	requireAuthCode(t, env.svc.PurgeDevice(ctx, app, "d99"), CodeDeviceNotFound)
	// 跨账号：d3 属于 acc2（且已吊销）→ 404，不得泄露/删除。
	requireAuthCode(t, env.svc.PurgeDevice(ctx, app, "d3"), CodeDeviceNotFound)
	if _, err := store.GetDevice(ctx, env.db, "acc0000000002", "d3"); err != nil {
		t.Fatalf("跨账号 purge 不得删除 d3: %v", err)
	}
	// 当前设备（d1，未吊销）→ 400 cannot_purge_current_device（优先级高于 device_not_revoked）。
	requireAuthCode(t, env.svc.PurgeDevice(ctx, app, "d1"), CodeCannotPurgeCurrentDevice)
	// 本账号另一台未吊销设备 d4 → 409 device_not_revoked。
	requireAuthCode(t, env.svc.PurgeDevice(ctx, app, "d4"), CodeDeviceNotRevoked)

	// 所有失败尝试均无副作用：d2 与其 token/roles/harness/attachments/cursor 仍在，rev 未变、无事件。
	if device, err := store.GetDevice(ctx, env.db, "acc0000000001", "d2"); err != nil || device.RevokedAt == nil {
		t.Fatalf("失败尝试后 d2 应仍存在且已吊销: %+v err=%v", device, err)
	}
	if roles, err := store.ListDeviceRoles(ctx, env.db, "d2"); err != nil || len(roles) != 2 {
		t.Fatalf("失败尝试后 d2 roles 应保持: %v err=%v", roles, err)
	}
	if harness, err := store.GetHarness(ctx, env.db, "h1"); err != nil || harness.RevokedAt != nil {
		t.Fatalf("失败尝试后 h1 应保持: %+v err=%v", harness, err)
	}
	if attachment, err := store.LatestAgentAttachment(ctx, env.db, "a1"); err != nil || attachment == nil || attachment.Status != "attached" {
		t.Fatalf("失败尝试后 a1 attachment 应保持 attached: %+v err=%v", attachment, err)
	}
	if revAfter, err := store.GetRev(ctx, env.db); err != nil || revAfter != revBefore {
		t.Fatalf("失败尝试不应 bump rev: before=%d after=%d err=%v", revBefore, revAfter, err)
	}
	if len(*env.events) != 0 {
		t.Fatalf("失败尝试不应发事件: %+v", *env.events)
	}

	// 已吊销的本账号设备 d2 → 成功；重复删除 → 404 device_not_found。
	if authErr := env.svc.PurgeDevice(ctx, app, "d2"); authErr != nil {
		t.Fatalf("PurgeDevice(d2): %+v", authErr)
	}
	requireAuthCode(t, env.svc.PurgeDevice(ctx, app, "d2"), CodeDeviceNotFound)
}

// TestPurgeDeviceCascade 覆盖硬删设备的事务与全部级联清理，以及其他设备/账号不受影响。
func TestPurgeDeviceCascade(t *testing.T) {
	env := newPurgeEnv(t)
	ctx := context.Background()
	fixture := seedPurgeFixtures(t, env, true)
	app := appPrincipal("acc0000000001", "d1")
	revBefore, err := store.GetRev(ctx, env.db)
	if err != nil {
		t.Fatalf("GetRev: %v", err)
	}

	if authErr := env.svc.PurgeDevice(ctx, app, "d2"); authErr != nil {
		t.Fatalf("PurgeDevice(d2): %+v", authErr)
	}

	// 设备行已硬删；本账号只剩 d1/d4；其他账号 d3 原样。
	if _, err := store.GetDevice(ctx, env.db, "acc0000000001", "d2"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("d2 应已硬删，GetDevice err=%v", err)
	}
	devices, err := store.ListDevices(ctx, env.db, "acc0000000001")
	if err != nil {
		t.Fatalf("ListDevices: %v", err)
	}
	if len(devices) != 2 || devices[0].ID != "d1" || devices[1].ID != "d4" {
		t.Fatalf("purge 后本账号设备应为 d1/d4，实际 %+v", devices)
	}
	if _, err := store.GetDevice(ctx, env.db, "acc0000000002", "d3"); err != nil {
		t.Fatalf("其他账号 d3 不应受影响: %v", err)
	}

	// tokens：d2 的两条（app+harness）全被级联删除；d4/d3 的 token 保留。
	for _, digest := range []string{fixture.harnessTokenDigest, fixture.harnessAppDigest} {
		if _, err := store.FindToken(ctx, env.db, digest); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("d2 token %s 应随设备级联删除，FindToken err=%v", digest, err)
		}
	}
	if _, err := store.FindToken(ctx, env.db, fixture.otherDeviceDigest); err != nil {
		t.Fatalf("d4 token 不应受影响: %v", err)
	}
	if _, err := store.FindToken(ctx, env.db, fixture.otherAccountDigest); err != nil {
		t.Fatalf("acc2 token 不应受影响: %v", err)
	}
	// device_roles：d2 全清；d4/d3 保留。
	if roles, err := store.ListDeviceRoles(ctx, env.db, "d2"); err != nil || len(roles) != 0 {
		t.Fatalf("d2 roles 应级联清空: %v err=%v", roles, err)
	}
	if roles, err := store.ListDeviceRoles(ctx, env.db, "d4"); err != nil || len(roles) != 2 {
		t.Fatalf("d4 roles 不应受影响: %v err=%v", roles, err)
	}
	if roles, err := store.ListDeviceRoles(ctx, env.db, "d3"); err != nil || len(roles) != 1 {
		t.Fatalf("d3 roles 不应受影响: %v err=%v", roles, err)
	}
	// harnesses：h1（d2）级联删除；h2（d4）保留。
	if _, err := store.GetHarness(ctx, env.db, "h1"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("h1 应随 d2 级联删除，GetHarness err=%v", err)
	}
	if _, err := store.GetHarness(ctx, env.db, "h2"); err != nil {
		t.Fatalf("h2 不应受影响: %v", err)
	}
	// agent_attachments：h1 的 a1/a2 行级联删除（LatestAgentAttachment 返回 nil）；h2 的 a3 保持 attached。
	for _, agentID := range []string{"a1", "a2"} {
		attachment, err := store.LatestAgentAttachment(ctx, env.db, agentID)
		if err != nil || attachment != nil {
			t.Fatalf("agent %s 的 attachment 应随 h1 级联删除: %+v err=%v", agentID, attachment, err)
		}
	}
	if attachment, err := store.LatestAgentAttachment(ctx, env.db, "a3"); err != nil || attachment == nil || attachment.Status != "attached" {
		t.Fatalf("a3 attachment 不应受影响: %+v err=%v", attachment, err)
	}
	// cursors：d2 的游标级联删除。
	if cursors, err := store.ListDeviceCursors(ctx, env.db, "acc0000000001", "d2"); err != nil || len(cursors) != 0 {
		t.Fatalf("d2 cursors 应级联清空: %+v err=%v", cursors, err)
	}
	// device_requests：行保留；device_id 原值保留（无外键）；approved_by 被 SET NULL。
	request, err := store.GetDeviceRequest(ctx, env.db, "acc0000000001", "dr1")
	if err != nil {
		t.Fatalf("device_request dr1 应保留: %v", err)
	}
	if request.DeviceID != "d2" || request.ApprovedBy != nil {
		t.Fatalf("dr1 应保留 device_id=d2 且 approved_by=NULL: %+v", request)
	}
	// agent 行本身不因设备 purge 而删除（a1/a2 仍未软删；它们的历史/会话保留）。
	for _, agentID := range []string{"a1", "a2"} {
		if agent, err := store.GetAgentRecord(ctx, env.db, agentID); err != nil || agent.DeletedAt != nil {
			t.Fatalf("agent %s 行不应受影响: %+v err=%v", agentID, agent, err)
		}
	}
	// 历史消息（sender 快照）保留。
	page, err := store.NewRepo(env.db).ListMessages(ctx, "c1", nil, nil, 10)
	if err != nil {
		t.Fatalf("ListMessages(c1): %v", err)
	}
	if len(page.Messages) != 1 || page.Messages[0].Text != "晚上好" {
		t.Fatalf("历史消息应保留: %+v", page.Messages)
	}
	// rev bump + 只发 state_changed；不向已吊销设备发 device_revoked。
	revAfter, err := store.GetRev(ctx, env.db)
	if err != nil || revAfter != revBefore+1 {
		t.Fatalf("purge 应 bump rev 一次: before=%d after=%d err=%v", revBefore, revAfter, err)
	}
	if countEvents(*env.events, EventDeviceRevoked) != 0 {
		t.Fatalf("purge 不应发 device_revoked: %+v", *env.events)
	}
	if countEvents(*env.events, EventStateChanged) != 1 {
		t.Fatalf("purge 应发一次 state_changed: %+v", *env.events)
	}
	for _, event := range *env.events {
		if event.Kind == EventStateChanged && (event.AccountID != "acc0000000001" || event.Rev != revAfter) {
			t.Fatalf("state_changed 事件内容异常: %+v", event)
		}
	}
}

// TestRevokeDeviceCascadesAttachments 覆盖吊销 harness 设备时级联 detach（05 §2.1/§4.5），
// 并验证随后 purge 仍能清理；其他 harness 的 attachments 不受影响。
func TestRevokeDeviceCascadesAttachments(t *testing.T) {
	env := newPurgeEnv(t)
	ctx := context.Background()
	fixture := seedPurgeFixtures(t, env, false) // d2 active
	app := appPrincipal("acc0000000001", "d1")
	beforeA1, err := store.LatestAgentAttachment(ctx, env.db, "a1")
	if err != nil || beforeA1 == nil || beforeA1.Status != "attached" {
		t.Fatalf("seed a1 attachment 应 attached: %+v err=%v", beforeA1, err)
	}
	revBefore, _ := store.GetRev(ctx, env.db)

	if authErr := env.svc.RevokeDevice(ctx, app, "d2"); authErr != nil {
		t.Fatalf("RevokeDevice(d2): %+v", authErr)
	}

	// d2 已吊销；tokens 保留但已 revoked；h1 行仍在（吊销是软删设备，purge 才硬删）。
	device, err := store.GetDevice(ctx, env.db, "acc0000000001", "d2")
	if err != nil || device.RevokedAt == nil {
		t.Fatalf("d2 应已置 revoked_at: %+v err=%v", device, err)
	}
	for _, digest := range []string{fixture.harnessTokenDigest, fixture.harnessAppDigest} {
		token, err := store.FindToken(ctx, env.db, digest)
		if err != nil || token.RevokedAt == nil {
			t.Fatalf("d2 token %s 应吊销: %+v err=%v", digest, token, err)
		}
	}
	if _, err := store.GetHarness(ctx, env.db, "h1"); err != nil {
		t.Fatalf("吊销设备不应删除 harness 行（purge 才删）: %v", err)
	}
	// a1/a2 的 attachment 置 detached（保留行、detached_at 非空）；a3（h2，d4）保持 attached。
	afterA1, err := store.LatestAgentAttachment(ctx, env.db, "a1")
	if err != nil || afterA1 == nil {
		t.Fatalf("a1 attachment 行应保留: %+v err=%v", afterA1, err)
	}
	if afterA1.ID != beforeA1.ID || afterA1.Status != "detached" || afterA1.DetachedAt == nil {
		t.Fatalf("a1 attachment 应级联 detach: before=%+v after=%+v", beforeA1, afterA1)
	}
	if afterA2, err := store.LatestAgentAttachment(ctx, env.db, "a2"); err != nil || afterA2 == nil || afterA2.Status != "detached" {
		t.Fatalf("a2 attachment 应级联 detach: %+v err=%v", afterA2, err)
	}
	if afterA3, err := store.LatestAgentAttachment(ctx, env.db, "a3"); err != nil || afterA3 == nil || afterA3.Status != "attached" {
		t.Fatalf("其他 harness 的 a3 attachment 不应受影响: %+v err=%v", afterA3, err)
	}
	// rev bump + 事件：device_revoked + state_changed（各一次）。
	revAfter, _ := store.GetRev(ctx, env.db)
	if revAfter != revBefore+1 {
		t.Fatalf("吊销应 bump rev 一次: before=%d after=%d", revBefore, revAfter)
	}
	if countEvents(*env.events, EventDeviceRevoked) != 1 || countEvents(*env.events, EventStateChanged) != 1 {
		t.Fatalf("吊销应发 device_revoked + state_changed: %+v", *env.events)
	}
	if event := (*env.events)[0]; event.Kind != EventDeviceRevoked || event.DeviceID != "d2" {
		t.Fatalf("首个事件应为 device_revoked(d2): %+v", event)
	}
	for _, event := range *env.events {
		if event.Kind == EventStateChanged && event.Rev != revAfter {
			t.Fatalf("state_changed 应带新 rev=%d: %+v", revAfter, event)
		}
	}

	// 重复吊销幂等：不重复 bump/发事件/改 detached_at。
	eventCount := len(*env.events)
	if authErr := env.svc.RevokeDevice(ctx, app, "d2"); authErr != nil {
		t.Fatalf("重复吊销应幂等: %+v", authErr)
	}
	if revAgain, _ := store.GetRev(ctx, env.db); revAgain != revAfter || len(*env.events) != eventCount {
		t.Fatalf("重复吊销不应 bump rev 或发事件: rev=%d events=%d", revAgain, len(*env.events))
	}

	// 随后 purge：设备/harness/attachment 行彻底清除，其余设备不受影响。
	if authErr := env.svc.PurgeDevice(ctx, app, "d2"); authErr != nil {
		t.Fatalf("PurgeDevice(d2): %+v", authErr)
	}
	if _, err := store.GetDevice(ctx, env.db, "acc0000000001", "d2"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("purge 后 d2 应不存在: %v", err)
	}
	if _, err := store.GetHarness(ctx, env.db, "h1"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("purge 后 h1 应不存在: %v", err)
	}
	for _, agentID := range []string{"a1", "a2"} {
		if attachment, err := store.LatestAgentAttachment(ctx, env.db, agentID); err != nil || attachment != nil {
			t.Fatalf("purge 后 %s attachment 行应清除: %+v err=%v", agentID, attachment, err)
		}
	}
	if attachment, err := store.LatestAgentAttachment(ctx, env.db, "a3"); err != nil || attachment == nil || attachment.Status != "attached" {
		t.Fatalf("purge d2 不应影响 h2 的 a3: %+v err=%v", attachment, err)
	}
	if _, err := store.GetHarness(ctx, env.db, "h2"); err != nil {
		t.Fatalf("purge d2 不应影响 h2: %v", err)
	}
}
