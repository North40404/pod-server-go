// 本文件覆盖 M4 契约 §3.2 / 05 §3.4 修订后的「删除联系人」语义（真实 SQLite + fake Runtime +
// 真实 domain.MessageService）：
//   - 一个 harness（h1）同时承载 a1/a2；删除 a1 只软删 agent；
//   - a1 的 attachment 行仍为 attached（不 detach、不改 agent_attachments）、h1 连接/在线/agents 不变；
//   - 不向 harness 发任何通知（无 HarnessAgentsChanged 调用、无 app+harness 的 StateChanged），
//     只通过 AppStateChanged 向 app 连接推 state/rev；
//   - a2 仍 attached/online，向 a2 的 DM 发消息成功并仍扇出到 h1；a1 的 DM 变为只读但历史保留；
//   - 重复删 404、跨账号/角色校验不变；随后吊销 h1 所在设备仍级联 detach（含已删 a1 的遗留行）。
package access_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"pod-server-go/internal/access"
	"pod-server-go/internal/auth"
	"pod-server-go/internal/domain"
	"pod-server-go/internal/store"
)

// TestDeleteAgentKeepsAttachmentAndOtherAgentsWork 覆盖删除一个 agent 后，同 harness 的另一 agent
// 与桥接不受影响（含消息投递验证），且不触发 harness agents_changed。
func TestDeleteAgentKeepsAttachmentAndOtherAgentsWork(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	env.runtime.onlineHarness["h1"] = true

	// 先确认「一 harness 多 agent」现状：h1 同时承载 a1/a2 且在线。
	if harness, err := env.service.GetHarness(ctx, appPrincipal, "h1"); err != nil {
		t.Fatalf("GetHarness(h1): %v", err)
	} else if !harness.Online || len(harness.Agents) != 2 {
		t.Fatalf("h1 应 online 且承载 a1/a2: %+v", harness)
	}

	// 为 a2 建 dm_agent 会话 c2（a2 是成员）；c1 是 seed 里为 a1 建的 dm_agent。
	repo := store.NewRepo(env.db)
	if _, _, _, err := repo.CreateConversation(ctx, domain.CreateConversationCommand{
		Type:      domain.ConversationDMAgent,
		Title:     "备用助手",
		DMKey:     "acc0000000001:a2",
		CreatedBy: "acc0000000001",
		Members: []domain.ConversationMember{
			{Kind: domain.KindAccount, ID: "acc0000000001", Role: domain.RoleMember, JoinedAt: env.now - 500},
			{Kind: domain.KindAgent, ID: "a2", Role: domain.RoleMember, JoinedAt: env.now - 500},
		},
		Now:             env.now - 500,
		ViewerAccountID: "acc0000000001",
		ViewerDeviceID:  "d2",
	}); err != nil {
		t.Fatalf("create c2: %v", err)
	}
	msgs := domain.NewMessageService(repo, repo, repo, repo,
		domain.WithMessageClock(func() time.Time { return time.UnixMilli(env.now) }))
	appIdentity := domain.Identity{AccountID: "acc0000000001", DeviceID: "d2", Role: domain.RoleApp}

	// 删除前：向 a1 的 DM 发一条历史消息（a1 attached，可发）。
	if sent, err := msgs.Send(ctx, appIdentity, "c1", domain.SendMessageInput{
		ClientMsgID: "m4-c1-before-delete", Text: "给小助的历史消息",
	}); err != nil {
		t.Fatalf("删除前向 a1 DM 发送应成功: %v", err)
	} else if sent.Duplicate || sent.Message.Seq != 1 {
		t.Fatalf("删除前消息结果异常: %+v", sent)
	}

	// 删除前校验权限边界不变：跨账号 app → forbidden_owner；harness → forbidden_role。
	requireCode(t, func() error { _, _, err := env.service.DeleteAgent(ctx, otherApp, "a2"); return err }(), domain.CodeForbiddenOwner)
	requireCode(t, func() error { _, _, err := env.service.DeleteAgent(ctx, harnessPrincipal, "a1"); return err }(), domain.CodeForbiddenRole)

	// 记录删除前状态。
	beforeA1, err := store.LatestAgentAttachment(ctx, env.db, "a1")
	if err != nil || beforeA1 == nil || beforeA1.Status != domain.AttachmentStatusAttached {
		t.Fatalf("seed a1 attachment 应 attached: %+v err=%v", beforeA1, err)
	}
	beforeA2, err := store.LatestAgentAttachment(ctx, env.db, "a2")
	if err != nil || beforeA2 == nil || beforeA2.Status != domain.AttachmentStatusAttached {
		t.Fatalf("seed a2 attachment 应 attached: %+v err=%v", beforeA2, err)
	}
	revBefore, err := store.GetRev(ctx, env.db)
	if err != nil {
		t.Fatalf("GetRev: %v", err)
	}

	// 执行删除 a1。
	deletedID, deletedAt, err := env.service.DeleteAgent(ctx, appPrincipal, "a1")
	if err != nil {
		t.Fatalf("DeleteAgent(a1): %v", err)
	}
	if deletedID != "a1" || deletedAt != env.now {
		t.Fatalf("DeleteAgent 返回异常: id=%q deletedAt=%d", deletedID, deletedAt)
	}

	// 只软删 agent：a1 行 deleted_at/updated_at 置位；a1 的 attachment 行仍是同一条 attached、未 detach。
	agentRow, err := store.GetAgentRecord(ctx, env.db, "a1")
	if err != nil || agentRow.DeletedAt == nil || *agentRow.DeletedAt != env.now || agentRow.UpdatedAt != env.now {
		t.Fatalf("a1 应软删（deleted_at/updated_at=now）: %+v err=%v", agentRow, err)
	}
	afterA1, err := store.LatestAgentAttachment(ctx, env.db, "a1")
	if err != nil || afterA1 == nil {
		t.Fatalf("a1 attachment 行应保留（不得 detach/删除）: %+v err=%v", afterA1, err)
	}
	if afterA1.ID != beforeA1.ID || afterA1.Status != domain.AttachmentStatusAttached || afterA1.DetachedAt != nil {
		t.Fatalf("a1 attachment 应原样保持 attached: before=%+v after=%+v", beforeA1, afterA1)
	}
	if afterA2, err := store.LatestAgentAttachment(ctx, env.db, "a2"); err != nil || afterA2 == nil ||
		afterA2.ID != beforeA2.ID || afterA2.Status != domain.AttachmentStatusAttached || afterA2.DetachedAt != nil {
		t.Fatalf("a2 attachment 不应受影响: %+v err=%v", afterA2, err)
	}

	// 不通知 harness：无 HarnessAgentsChanged / HarnessDeleted；只推 app state，且 rev bump 一次。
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
		t.Fatalf("删除 agent 应只向 app 推一次 state（新 rev）: %+v rev=%d", env.runtime.appStateRevs, revAfter)
	}

	// h1 仍在线且 agents 列表不因删除而改动（保持旧登记 a1+a2）；a2 仍 attached/online。
	harness, err := env.service.GetHarness(ctx, appPrincipal, "h1")
	if err != nil {
		t.Fatalf("删除后 GetHarness(h1): %v", err)
	}
	if !harness.Online {
		t.Fatalf("删除 a1 后 h1 应仍在线: %+v", harness)
	}
	harnessAgents := make(map[string]bool, len(harness.Agents))
	for _, ref := range harness.Agents {
		harnessAgents[ref.AgentID] = true
	}
	if len(harness.Agents) != 2 || !harnessAgents["a1"] || !harnessAgents["a2"] {
		t.Fatalf("ListHarnessAgents 不应因 agent 删除而改动（旧登记保留）: %+v", harness.Agents)
	}
	if agents, err := env.service.ListAgents(ctx, appPrincipal); err != nil {
		t.Fatalf("ListAgents: %v", err)
	} else if len(agents) != 1 || agents[0].AgentID != "a2" || !agents[0].Online {
		t.Fatalf("ListAgents 应只剩 online 的 a2: %+v", agents)
	}
	if a2, err := env.service.GetAgent(ctx, appPrincipal, "a2"); err != nil {
		t.Fatalf("删除 a1 后 GetAgent(a2): %v", err)
	} else if !a2.Online || a2.Attachment == nil || a2.Attachment.Status != domain.AttachmentStatusAttached {
		t.Fatalf("a2 应仍 online/attached: %+v", a2)
	}

	// a1 已删：owner GetAgent → 404 agent_not_found；重复删 → 404。
	requireCode(t, func() error { _, err := env.service.GetAgent(ctx, appPrincipal, "a1"); return err }(), domain.CodeAgentNotFound)
	requireCode(t, func() error { _, _, err := env.service.DeleteAgent(ctx, appPrincipal, "a1"); return err }(), domain.CodeAgentNotFound)

	// a2 可发：向 a2 的 DM 发送成功，且消息仍扇出到承载 h1（ListAgentBindings 含 a2→h1）。
	if sent, err := msgs.Send(ctx, appIdentity, "c2", domain.SendMessageInput{
		ClientMsgID: "m4-c2-after-delete", Text: "备用助手仍可收",
	}); err != nil {
		t.Fatalf("删除 a1 后向 a2 的 DM 发送应成功: %v", err)
	} else if sent.Duplicate || sent.Message.Seq != 1 {
		t.Fatalf("a2 消息结果异常: %+v", sent)
	}
	bindings, err := repo.ListAgentBindings(ctx, "c2")
	if err != nil || len(bindings) != 1 || bindings[0].AgentID != "a2" || bindings[0].HarnessID != "h1" {
		t.Fatalf("c2 的投递绑定应仍为 a2→h1: %+v err=%v", bindings, err)
	}

	// a1 的 DM 变只读（无法再作为发送目标），但历史消息仍可读且 sender 快照保留。
	requireCode(t, func() error {
		_, err := msgs.Send(ctx, appIdentity, "c1", domain.SendMessageInput{
			ClientMsgID: "m4-c1-after-delete", Text: "删后不能发",
		})
		return err
	}(), domain.CodeConversationReadOnly)
	history, err := msgs.List(ctx, appIdentity, "c1", domain.ListMessagesQuery{Limit: 20})
	if err != nil {
		t.Fatalf("删除后读取 a1 DM 历史: %v", err)
	}
	if len(history.Messages) != 1 || history.Messages[0].Text != "给小助的历史消息" {
		t.Fatalf("a1 的历史消息应保留: %+v", history.Messages)
	}
	if history.Messages[0].Sender.ID == nil || *history.Messages[0].Sender.ID != "acc0000000001" {
		t.Fatalf("历史消息 sender 快照应保留: %+v", history.Messages[0].Sender)
	}
	// ListAgentBindings 对 c1 不再包含已删 a1（投递不因保留的 attachment 行而命中已删 agent）。
	if c1Bindings, err := repo.ListAgentBindings(ctx, "c1"); err != nil || len(c1Bindings) != 0 {
		t.Fatalf("c1 不应再扇出到已删 a1: %+v err=%v", c1Bindings, err)
	}

	// 随后吊销 h1 所在设备 d1（其 harness 设备）：仍级联 detach 该 harness 的 attachments，
	// 包含「删除 agent 后遗留仍 attached」的 a1 行，以及 a2；随后不再 online。
	authService, err := auth.NewService(auth.ServiceOptions{
		Repo:   auth.NewRepository(env.db, store.AuthExtras{}),
		Now:    func() time.Time { return time.UnixMilli(env.now) },
		Logger: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatalf("auth.NewService: %v", err)
	}
	t.Cleanup(func() { _ = authService.Close() })
	revokePrincipal := &auth.Principal{AccountID: "acc0000000001", DeviceID: "d2", Role: auth.RoleApp}
	if authErr := authService.RevokeDevice(ctx, revokePrincipal, "d1"); authErr != nil {
		t.Fatalf("RevokeDevice(d1): %+v", authErr)
	}
	if revokedA1, err := store.LatestAgentAttachment(ctx, env.db, "a1"); err != nil || revokedA1 == nil ||
		revokedA1.Status != domain.AttachmentStatusDetached || revokedA1.DetachedAt == nil {
		t.Fatalf("吊销 harness 设备应级联 detach a1 的遗留 attachment: %+v err=%v", revokedA1, err)
	}
	if revokedA2, err := store.LatestAgentAttachment(ctx, env.db, "a2"); err != nil || revokedA2 == nil ||
		revokedA2.Status != domain.AttachmentStatusDetached || revokedA2.DetachedAt == nil {
		t.Fatalf("吊销 harness 设备应级联 detach a2: %+v err=%v", revokedA2, err)
	}
	// 其他 harness/agent 不在此 env 内；a1/a2 均已 detached。验证 agent_attachments 行仍保留（历史）。
	if a2, err := env.service.GetAgent(ctx, appPrincipal, "a2"); err != nil || a2.Online {
		t.Fatalf("吊销后 a2 应 detached/offline: %+v err=%v", a2, err)
	}
}

// TestDeleteAgentDoesNotTouchUnrelatedHarness 验证删除未 attach 的 agent 时同样不发任何 harness 通知。
func TestDeleteAgentDoesNotTouchUnrelatedHarness(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	env.runtime.onlineHarness["h1"] = true
	// 新建 a3（未 attach 到任何 harness），删除它不应产生 harness 通知。
	agent, err := env.service.CreateAgent(ctx, appPrincipal, access.CreateAgentInput{Name: "未接入助手"})
	if err != nil {
		t.Fatalf("CreateAgent: %v", err)
	}
	env.runtime.stateRevs = nil
	env.runtime.appStateRevs = nil
	env.runtime.agentsChanged = nil
	if _, _, err := env.service.DeleteAgent(ctx, appPrincipal, agent.AgentID); err != nil {
		t.Fatalf("DeleteAgent(a3): %v", err)
	}
	if len(env.runtime.agentsChanged) != 0 {
		t.Fatalf("未 attach 的 agent 删除也不应触发 harness agents_changed: %+v", env.runtime.agentsChanged)
	}
	if len(env.runtime.stateRevs) != 0 || len(env.runtime.appStateRevs) != 1 {
		t.Fatalf("删除未 attach 的 agent 仍应只推 app state: state=%+v appState=%+v",
			env.runtime.stateRevs, env.runtime.appStateRevs)
	}
}
