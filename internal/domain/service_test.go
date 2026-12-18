// Package domain_test 是会话/消息领域服务的集成测试：用真实 SQLite（store.Open + 迁移）
// 与真实 store.Repo 跑通 domain.ConversationService / domain.MessageService 的用例流程，
// 覆盖 P1-B2G3 的验收点：dm_agent 创建幂等、seq 连续/幂等重放/不同体 409、分页、未读
// （本人排除/自己 agent 计入）、回执单调、错误码映射、发送限流与事件契约。
package domain_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite" // 测试种子数据直连同一 SQLite 文件（驱动已在 store 依赖中）

	"pod-server-go/internal/domain"
	"pod-server-go/internal/store"
)

// testNow 是固定时钟（UTC 毫秒），让 at/expiresAt/限流窗口可断言。
var testNow = time.UnixMilli(1_700_000_000_000)

// fixture 是领域服务测试的临时库与种子。
type fixture struct {
	t             *testing.T
	db            *store.DB
	raw           *sql.DB
	repo          *store.Repo
	conversations *domain.ConversationService
	messages      *domain.MessageService
	events        []domain.Event
	now           time.Time
}

// newFixture 建临时库、种入 acc0000000001/acc0000000002 + d1..d4 + agent a1/a2 + harness h1，并装配领域服务。
func newFixture(t *testing.T) *fixture {
	t.Helper()
	ctx := context.Background()
	db, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	if err := db.Setup(ctx); err != nil {
		_ = db.Close()
		t.Fatalf("store.Setup: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("关闭临时库: %v", err)
		}
	})
	raw, err := sql.Open("sqlite", "file:"+filepath.ToSlash(db.Path())+
		"?_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("打开种子连接: %v", err)
	}
	t.Cleanup(func() { _ = raw.Close() })

	f := &fixture{t: t, db: db, raw: raw, repo: store.NewRepo(db), now: testNow}
	f.seed()
	f.conversations = domain.NewConversationService(f.repo, f.repo,
		domain.WithConversationClock(f.clock),
		domain.WithConversationEvents(f.record))
	f.messages = domain.NewMessageService(f.repo, f.repo, f.repo, f.repo,
		domain.WithMessageClock(f.clock),
		domain.WithMessageEvents(f.record))
	return f
}

// clock 返回固定时钟。
func (f *fixture) clock() time.Time { return f.now }

// record 收集领域事件（断言事件契约用）。
func (f *fixture) record(event domain.Event) { f.events = append(f.events, event) }

// seedInsert 执行种子 SQL。
func (f *fixture) seedInsert(query string, args ...any) {
	f.t.Helper()
	if _, err := f.raw.ExecContext(context.Background(), query, args...); err != nil {
		f.t.Fatalf("种子 SQL 失败: %v\n%s", err, query)
	}
}

// seed 种入账号/设备/agent/harness/attach（与 fixtures seed/base 对齐的最小集）。
func (f *fixture) seed() {
	now := f.now.UnixMilli()
	f.seedInsert(`INSERT INTO accounts (id, nickname, avatar, created_at, recovery_pubkey) VALUES
  ('acc0000000001', '阿岚', '', ?, ?), ('acc0000000002', '小满', '', ?, ?)`,
		now, strings.Repeat("A", 43), now, strings.Repeat("B", 43))
	f.seedInsert(`INSERT INTO devices (id, account_id, pubkey, name, created_at, fingerprint) VALUES
  ('d1', 'acc0000000001', ?, '桌面', ?, '0000000000000001'),
  ('d2', 'acc0000000001', ?, '手机', ?, '0000000000000002'),
  ('d3', 'acc0000000001', ?, '桥接', ?, '0000000000000003'),
  ('d4', 'acc0000000002', ?, '小满手机', ?, '0000000000000004')`,
		strings.Repeat("A", 43), now,
		strings.Repeat("B", 43), now,
		strings.Repeat("C", 43), now,
		strings.Repeat("D", 43), now)
	f.seedInsert(`INSERT INTO agents (id, owner_account_id, name, avatar, visibility, created_at, updated_at) VALUES
  ('a1', 'acc0000000001', '小助', '', 'private', ?, ?),
  ('a2', 'acc0000000001', '备用助手', '', 'private', ?, ?)`, now, now, now, now)
	f.seedInsert(`INSERT INTO harnesses (id, account_id, device_id, type, name, version, capabilities_json, created_at)
VALUES ('h1', 'acc0000000001', 'd3', 'dsh', '家里的 DSH', '0.4.2', '{}', ?)`, now)
	f.seedInsert(`INSERT INTO agent_attachments (agent_id, harness_id, status, attached_at) VALUES
  ('a1', 'h1', 'attached', ?), ('a2', 'h1', 'attached', ?)`, now, now)
}

// appIdentity 返回 app 身份（acc0000000001 的 d1/d2）。
func (f *fixture) appIdentity(deviceID string) domain.Identity {
	return domain.Identity{AccountID: "acc0000000001", DeviceID: deviceID, Role: domain.RoleApp}
}

// otherIdentity 返回非成员账号 acc0000000002 的 app 身份。
func (f *fixture) otherIdentity() domain.Identity {
	return domain.Identity{AccountID: "acc0000000002", DeviceID: "d4", Role: domain.RoleApp}
}

// harnessIdentity 返回 acc0000000001 的 h1 harness 身份。
func (f *fixture) harnessIdentity() domain.Identity {
	return domain.Identity{AccountID: "acc0000000001", DeviceID: "d3", HarnessID: "h1", Role: domain.RoleHarness}
}

// createDMAgent 通过领域服务创建 (acc0000000001,a1) 会话。
func (f *fixture) createDMAgent() domain.Conversation {
	f.t.Helper()
	conv, created, err := f.conversations.Create(context.Background(), f.appIdentity("d1"),
		domain.CreateConversationInput{Type: domain.ConversationDMAgent, AgentID: "a1"})
	if err != nil {
		f.t.Fatalf("创建 dm_agent: %v", err)
	}
	if !created {
		f.t.Fatal("首次创建应 created=true")
	}
	return conv
}

// send 以 acc0000000001/app 身份发送文本消息。
func (f *fixture) send(conversationID, clientMsgID, text string) domain.SendMessageResult {
	f.t.Helper()
	result, err := f.messages.Send(context.Background(), f.appIdentity("d1"), conversationID,
		domain.SendMessageInput{ClientMsgID: clientMsgID, Text: text})
	if err != nil {
		f.t.Fatalf("发送消息(%s): %v", clientMsgID, err)
	}
	return result
}

// messageCount 返回消息总行数（断言幂等/限流不落库）。
func (f *fixture) messageCount() int {
	f.t.Helper()
	var count int
	if err := f.raw.QueryRowContext(context.Background(), `SELECT count(*) FROM messages`).Scan(&count); err != nil {
		f.t.Fatalf("统计消息行数: %v", err)
	}
	return count
}

// requireCode 断言错误是 *domain.Error 且 code 匹配。
func requireCode(t *testing.T, err error, code string) *domain.Error {
	t.Helper()
	var domainErr *domain.Error
	if !errors.As(err, &domainErr) {
		t.Fatalf("期望 *domain.Error(code=%s)，得到 %v", code, err)
	}
	if domainErr.Code != code {
		t.Fatalf("code = %q，期望 %q（err=%v）", domainErr.Code, code, err)
	}
	return domainErr
}

// lastEvent 返回最近一个事件（无事件则失败）。
func (f *fixture) lastEvent() domain.Event {
	f.t.Helper()
	if len(f.events) == 0 {
		f.t.Fatal("期望至少一个领域事件")
	}
	return f.events[len(f.events)-1]
}

// TestCreateConversationDMAgent 覆盖创建幂等、错误码映射、可见性与 rev 回调。
func TestCreateConversationDMAgent(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	conv := f.createDMAgent()
	if conv.ConversationID != "c1" || conv.Title != "小助" || len(conv.Members) != 2 {
		t.Fatalf("新建会话不符: %+v", conv)
	}
	event := f.lastEvent()
	if event.Kind != domain.EventStateChanged || event.Rev != 1 || event.Reason != "rev_changed" {
		t.Fatalf("创建应回调 state{rev_changed, rev=1}: %+v", event)
	}
	if len(event.Targets.AccountIDs) != 1 || event.Targets.AccountIDs[0] != "acc0000000001" {
		t.Fatalf("state 目标账号不符: %+v", event.Targets.AccountIDs)
	}
	if len(event.Targets.Agents) != 1 || event.Targets.Agents[0].HarnessID != "h1" {
		t.Fatalf("state 目标 agent→harness 不符: %+v", event.Targets.Agents)
	}

	// 幂等：created=false，同一会话，不再回调事件（不 bump rev）。
	eventsBefore := len(f.events)
	existing, created, err := f.conversations.Create(ctx, f.appIdentity("d1"),
		domain.CreateConversationInput{Type: domain.ConversationDMAgent, AgentID: "a1"})
	if err != nil || created {
		t.Fatalf("重复创建应 created=false err=nil：created=%v err=%v", created, err)
	}
	if existing.ConversationID != conv.ConversationID {
		t.Fatalf("重复创建应返回既有会话: %+v", existing)
	}
	if len(f.events) != eventsBefore {
		t.Fatal("重复创建不应再回调 state 事件")
	}

	// 错误映射。
	_, _, err = f.conversations.Create(ctx, f.otherIdentity(),
		domain.CreateConversationInput{Type: domain.ConversationDMAgent, AgentID: "a1"})
	requireCode(t, err, domain.CodeAgentVisibilityDenied)

	_, _, err = f.conversations.Create(ctx, f.harnessIdentity(),
		domain.CreateConversationInput{Type: domain.ConversationDMAgent, AgentID: "a1"})
	requireCode(t, err, domain.CodeForbiddenRole)

	_, _, err = f.conversations.Create(ctx, f.appIdentity("d1"),
		domain.CreateConversationInput{Type: domain.ConversationDMAgent, AgentID: "a99"})
	requireCode(t, err, domain.CodeAgentNotFound)

	_, _, err = f.conversations.Create(ctx, f.appIdentity("d1"),
		domain.CreateConversationInput{Type: domain.ConversationDMAgent, AgentID: "bad"})
	requireCode(t, err, domain.CodeInvalidRequest)

	_, _, err = f.conversations.Create(ctx, f.appIdentity("d1"),
		domain.CreateConversationInput{Type: "dm_bot"})
	requireCode(t, err, domain.CodeInvalidType)

	_, _, err = f.conversations.Create(ctx, f.appIdentity("d1"),
		domain.CreateConversationInput{Type: domain.ConversationDMUser, PeerAccountID: "acc0000000001"})
	requireCode(t, err, domain.CodeInvalidPeer)

	_, _, err = f.conversations.Create(ctx, f.appIdentity("d1"),
		domain.CreateConversationInput{Type: domain.ConversationDMUser, PeerAccountID: "acc0000000002"})
	requireCode(t, err, domain.CodeDMNotAllowed)

	// 可见性：acc0000000002 读不到；harness 可读其承载 agent 所在会话；harness 不能列表。
	_, err = f.conversations.Get(ctx, f.otherIdentity(), conv.ConversationID)
	requireCode(t, err, domain.CodeConversationNotFound)
	if _, err := f.conversations.Get(ctx, f.harnessIdentity(), conv.ConversationID); err != nil {
		t.Fatalf("harness 读其承载 agent 的会话应成功: %v", err)
	}
	_, err = f.conversations.List(ctx, f.harnessIdentity(), domain.ListConversationsQuery{})
	requireCode(t, err, domain.CodeForbiddenRole)

	page, err := f.conversations.List(ctx, f.appIdentity("d1"), domain.ListConversationsQuery{})
	if err != nil || len(page.Conversations) != 1 || page.NextCursor != nil {
		t.Fatalf("会话列表不符: %+v err=%v", page, err)
	}
}

// TestSendMessageFlows 覆盖 app/harness 发送、幂等、参数校验、mentions/replyTo、事件契约。
func TestSendMessageFlows(t *testing.T) {
	f := newFixture(t)
	conv := f.createDMAgent()
	f.events = nil // 忽略创建事件

	first := f.send(conv.ConversationID, "cmid-0001", "你好")
	if first.Duplicate || first.Message.Seq != 1 || first.Message.MessageID != "m1" {
		t.Fatalf("首条消息不符: %+v", first)
	}
	if first.Message.Sender.Kind != domain.KindAccount || first.Message.Sender.ID == nil ||
		*first.Message.Sender.ID != "acc0000000001" || first.Message.Sender.Name == nil || *first.Message.Sender.Name != "阿岚" {
		t.Fatalf("app 发送者快照不符: %+v", first.Message.Sender)
	}
	event := f.lastEvent()
	if event.Kind != domain.EventMessageCommitted || event.Message == nil || event.Message.Seq != 1 {
		t.Fatalf("发送应回调 message 事件: %+v", event)
	}
	if event.Targets.SenderAccountID != "acc0000000001" || event.Targets.OriginDeviceID != "d1" ||
		event.Targets.SenderHarnessID != "" {
		t.Fatalf("app 发送事件目标不符: %+v", event.Targets)
	}
	if len(event.Targets.AccountIDs) != 1 || event.Targets.AccountIDs[0] != "acc0000000001" ||
		len(event.Targets.Agents) != 1 || event.Targets.Agents[0].AgentID != "a1" {
		t.Fatalf("message 事件扇出目标不符: %+v", event.Targets)
	}

	// 幂等重放：duplicate=true，不再回调事件、不新增消息。
	eventsBefore := len(f.events)
	replay, err := f.messages.Send(context.Background(), f.appIdentity("d1"), conv.ConversationID,
		domain.SendMessageInput{ClientMsgID: "cmid-0001", Text: "你好"})
	if err != nil || !replay.Duplicate || replay.Message.MessageID != "m1" {
		t.Fatalf("幂等重放不符: %+v err=%v", replay, err)
	}
	if len(f.events) != eventsBefore {
		t.Fatal("幂等命中不应再回调 message 事件")
	}

	// 同 clientMsgId 不同体 → 409。
	_, err = f.messages.Send(context.Background(), f.appIdentity("d1"), conv.ConversationID,
		domain.SendMessageInput{ClientMsgID: "cmid-0001", Text: "换一句"})
	requireCode(t, err, domain.CodeIdempotencyConflict)
	if count := f.messageCount(); count != 1 {
		t.Fatalf("冲突后消息行数 = %d，期望 1", count)
	}

	// harness 以 a1 身份回复：sender=agent，事件带 SenderHarnessID（SSE 去自身回显用）。
	reply, err := f.messages.Send(context.Background(), f.harnessIdentity(), conv.ConversationID,
		domain.SendMessageInput{ClientMsgID: "cmid-h-0001", Text: "收到，我来处理。", AsAgentID: "a1"})
	if err != nil {
		t.Fatalf("harness 发送: %v", err)
	}
	if reply.Message.Seq != 2 || reply.Message.Sender.Kind != domain.KindAgent ||
		reply.Message.Sender.ID == nil || *reply.Message.Sender.ID != "a1" {
		t.Fatalf("harness 发送者不符: %+v", reply.Message)
	}
	harnessEvent := f.lastEvent()
	if harnessEvent.Targets.SenderHarnessID != "h1" || harnessEvent.Targets.OriginDeviceID != "" {
		t.Fatalf("harness 发送事件目标不符: %+v", harnessEvent.Targets)
	}

	// harness 发送身份错误：缺 asAgentId / agent 非成员 / agent 未 attach。
	_, err = f.messages.Send(context.Background(), f.harnessIdentity(), conv.ConversationID,
		domain.SendMessageInput{ClientMsgID: "cmid-h-0002", Text: "没指定 agent"})
	requireCode(t, err, domain.CodeMissingAgent)

	_, err = f.messages.Send(context.Background(), f.harnessIdentity(), conv.ConversationID,
		domain.SendMessageInput{ClientMsgID: "cmid-h-0003", Text: "越权 agent", AsAgentID: "a2"})
	requireCode(t, err, domain.CodeNotMember)

	// app 带 asAgentId → 403 forbidden_role。
	_, err = f.messages.Send(context.Background(), f.appIdentity("d1"), conv.ConversationID,
		domain.SendMessageInput{ClientMsgID: "cmid-0002", Text: "冒充 agent", AsAgentID: "a1"})
	requireCode(t, err, domain.CodeForbiddenRole)

	// 参数校验（错误码优先级：权限 → 参数）。
	_, err = f.messages.Send(context.Background(), f.appIdentity("d1"), conv.ConversationID,
		domain.SendMessageInput{Text: "没有幂等键"})
	requireCode(t, err, domain.CodeMissingClientMsgID)

	_, err = f.messages.Send(context.Background(), f.appIdentity("d1"), conv.ConversationID,
		domain.SendMessageInput{ClientMsgID: "bad id!", Text: "格式非法"})
	requireCode(t, err, domain.CodeInvalidClientMsgID)

	_, err = f.messages.Send(context.Background(), f.appIdentity("d1"), conv.ConversationID,
		domain.SendMessageInput{ClientMsgID: "cmid-0003", Text: ""})
	requireCode(t, err, domain.CodeEmptyMessage)

	_, err = f.messages.Send(context.Background(), f.appIdentity("d1"), conv.ConversationID,
		domain.SendMessageInput{ClientMsgID: "cmid-0004", Text: strings.Repeat("字", domain.MaxTextRunes+1)})
	requireCode(t, err, domain.CodeTextTooLong)

	// 非成员 / 不存在会话 → 404（B13）。
	_, err = f.messages.Send(context.Background(), f.otherIdentity(), conv.ConversationID,
		domain.SendMessageInput{ClientMsgID: "cmid-0005", Text: "我不是成员"})
	requireCode(t, err, domain.CodeConversationNotFound)

	_, err = f.messages.Send(context.Background(), f.appIdentity("d1"), "c99",
		domain.SendMessageInput{ClientMsgID: "cmid-0006", Text: "不存在的会话"})
	requireCode(t, err, domain.CodeConversationNotFound)

	// mentions：dm_agent 允许成员 agent；非成员 → invalid_mentions；dm_user 规则不在本用例。
	forgedName := "客户端伪造昵称"
	mentioned, err := f.messages.Send(context.Background(), f.appIdentity("d1"), conv.ConversationID,
		domain.SendMessageInput{
			ClientMsgID: "cmid-0007",
			Text:        "唤醒一下",
			Mentions:    []domain.MemberRef{{Kind: domain.KindAgent, ID: "a1", Name: &forgedName}},
		})
	if err != nil || len(mentioned.Message.Mentions) != 1 {
		t.Fatalf("dm_agent mentions 应允许: %+v err=%v", mentioned.Message, err)
	}
	// mention name 快照（账号系统 v0.3 §5）：发送时写入成员当前显示名（agent a1 = 小助）。
	if mentioned.Message.Mentions[0].Name == nil || *mentioned.Message.Mentions[0].Name != "小助" {
		t.Fatalf("mention name 快照应为 小助: %+v", mentioned.Message.Mentions[0])
	}
	// 历史回读同样带发送时快照（sender name 快照语义保持不变）。
	mentionedPage, pageErr := f.repo.ListMessages(context.Background(), conv.ConversationID, nil, nil, 50)
	if pageErr != nil || len(mentionedPage.Messages) == 0 {
		t.Fatalf("回读消息: %+v err=%v", mentionedPage, pageErr)
	}
	lastStored := mentionedPage.Messages[len(mentionedPage.Messages)-1]
	if len(lastStored.Mentions) != 1 || lastStored.Mentions[0].Name == nil || *lastStored.Mentions[0].Name != "小助" {
		t.Fatalf("回读 mention name 快照应为 小助: %+v", lastStored.Mentions)
	}
	_, err = f.messages.Send(context.Background(), f.appIdentity("d1"), conv.ConversationID,
		domain.SendMessageInput{
			ClientMsgID: "cmid-0008",
			Text:        "提及非成员",
			Mentions:    []domain.MemberRef{{Kind: domain.KindAccount, ID: "acc0000000002"}},
		})
	requireCode(t, err, domain.CodeInvalidMentions)

	// replyTo：同会话存在才允许；messageId↔seq 不一致 → invalid_reply。
	replied, err := f.messages.Send(context.Background(), f.appIdentity("d1"), conv.ConversationID,
		domain.SendMessageInput{
			ClientMsgID: "cmid-0009",
			Text:        "补充一下",
			ReplyTo:     &domain.ReplyTo{MessageID: "m1", Seq: 1},
		})
	if err != nil || replied.Message.ReplyTo == nil || replied.Message.ReplyTo.MessageID != "m1" {
		t.Fatalf("replyTo 合法时应落库: %+v err=%v", replied.Message, err)
	}
	_, err = f.messages.Send(context.Background(), f.appIdentity("d1"), conv.ConversationID,
		domain.SendMessageInput{
			ClientMsgID: "cmid-0010",
			Text:        "引用错位",
			ReplyTo:     &domain.ReplyTo{MessageID: "m1", Seq: 2},
		})
	requireCode(t, err, domain.CodeInvalidReply)
}

// TestRateLimitSend 验证发送限流：超限 429、不写库、不分配 seq（草案 §4.7）。
func TestRateLimitSend(t *testing.T) {
	f := newFixture(t)
	conv := f.createDMAgent()
	limited := domain.NewMessageService(f.repo, f.repo, f.repo, f.repo,
		domain.WithMessageClock(f.clock),
		domain.WithRateLimiter(domain.NewRateLimiter(f.clock, domain.RateLimits{
			AccountSends: 2,
			DeviceSends:  2,
			Window:       10 * time.Second,
		})))

	ctx := context.Background()
	if _, err := limited.Send(ctx, f.appIdentity("d1"), conv.ConversationID,
		domain.SendMessageInput{ClientMsgID: "cmid-r-1", Text: "一"}); err != nil {
		t.Fatalf("第 1 条发送: %v", err)
	}
	if _, err := limited.Send(ctx, f.appIdentity("d1"), conv.ConversationID,
		domain.SendMessageInput{ClientMsgID: "cmid-r-2", Text: "二"}); err != nil {
		t.Fatalf("第 2 条发送: %v", err)
	}
	_, err := limited.Send(ctx, f.appIdentity("d1"), conv.ConversationID,
		domain.SendMessageInput{ClientMsgID: "cmid-r-3", Text: "三"})
	domainErr := requireCode(t, err, domain.CodeRateLimited)
	if domainErr.RetryAfterMs == nil || *domainErr.RetryAfterMs <= 0 {
		t.Fatalf("429 应带 retryAfterMs: %+v", domainErr)
	}
	if count := f.messageCount(); count != 2 {
		t.Fatalf("超限后消息行数 = %d，期望 2（不写库、不分配 seq）", count)
	}
}

// TestMessageListPagination 验证服务层的分页与游标错误。
func TestMessageListPagination(t *testing.T) {
	f := newFixture(t)
	conv := f.createDMAgent()
	ctx := context.Background()
	f.send(conv.ConversationID, "cmid-1", "第一条")
	f.send(conv.ConversationID, "cmid-2", "第二条")
	f.send(conv.ConversationID, "cmid-3", "第三条")

	latest, err := f.messages.List(ctx, f.appIdentity("d1"), conv.ConversationID,
		domain.ListMessagesQuery{Limit: 2})
	if err != nil {
		t.Fatalf("最新一页: %v", err)
	}
	if len(latest.Messages) != 2 || latest.Messages[0].Seq != 2 || latest.Messages[1].Seq != 3 ||
		!latest.HasMore || latest.LastSeq != 3 {
		t.Fatalf("最新一页不符: %+v", latest)
	}

	beforeCursor := domain.MessageCursor{Direction: domain.CursorDirectionBefore, Seq: 3}.Encode()
	beforePage, err := f.messages.List(ctx, f.appIdentity("d1"), conv.ConversationID,
		domain.ListMessagesQuery{Cursor: beforeCursor, Limit: 2})
	if err != nil {
		t.Fatalf("before 游标: %v", err)
	}
	if len(beforePage.Messages) != 2 || beforePage.Messages[0].Seq != 1 || beforePage.Messages[1].Seq != 2 {
		t.Fatalf("before 游标分页不符: %+v", beforePage.Messages)
	}

	afterSeq := int64(1)
	afterPage, err := f.messages.List(ctx, f.appIdentity("d1"), conv.ConversationID,
		domain.ListMessagesQuery{AfterSeq: &afterSeq, Limit: 10})
	if err != nil || len(afterPage.Messages) != 2 || afterPage.Messages[0].Seq != 2 || afterPage.HasMore {
		t.Fatalf("afterSeq 分页不符: %+v err=%v", afterPage, err)
	}

	// 非法游标 / cursor 与锚互斥 / limit 越界。
	_, err = f.messages.List(ctx, f.appIdentity("d1"), conv.ConversationID,
		domain.ListMessagesQuery{Cursor: "abc"})
	requireCode(t, err, domain.CodeInvalidCursor)
	_, err = f.messages.List(ctx, f.appIdentity("d1"), conv.ConversationID,
		domain.ListMessagesQuery{Cursor: beforeCursor, BeforeSeq: &afterSeq})
	requireCode(t, err, domain.CodeInvalidCursor)
	_, err = f.messages.List(ctx, f.appIdentity("d1"), conv.ConversationID,
		domain.ListMessagesQuery{Limit: domain.MaxPageLimit + 1})
	requireCode(t, err, domain.CodeInvalidLimit)
	_, err = f.messages.List(ctx, f.otherIdentity(), conv.ConversationID, domain.ListMessagesQuery{})
	requireCode(t, err, domain.CodeConversationNotFound)
}

// TestReadAndUnread 验证已读回执单调、未读精确计数、每设备独立与 read 事件契约。
func TestReadAndUnread(t *testing.T) {
	f := newFixture(t)
	conv := f.createDMAgent()
	ctx := context.Background()
	f.send(conv.ConversationID, "cmid-1", "我的消息")
	// 自己 agent 的消息（harness 身份发送）计入未读。
	if _, err := f.messages.Send(ctx, f.harnessIdentity(), conv.ConversationID,
		domain.SendMessageInput{ClientMsgID: "cmid-h-1", Text: "agent 回复", AsAgentID: "a1"}); err != nil {
		t.Fatalf("agent 发送: %v", err)
	}
	f.send(conv.ConversationID, "cmid-2", "我的第二条")
	f.events = nil

	// 未读：本人 2 条排除、自己 agent 1 条计入 → 1（不是 lastSeq-readSeq=3）。
	detail, err := f.conversations.Get(ctx, f.appIdentity("d1"), conv.ConversationID)
	if err != nil {
		t.Fatalf("会话详情: %v", err)
	}
	if detail.Unread != 1 || detail.LastSeq != 3 || detail.ReadSeq != 0 {
		t.Fatalf("未读字段不符: unread=%d lastSeq=%d readSeq=%d", detail.Unread, detail.LastSeq, detail.ReadSeq)
	}

	state, err := f.messages.Read(ctx, f.appIdentity("d1"), conv.ConversationID, domain.ReadInput{Seq: 1})
	if err != nil {
		t.Fatalf("回执: %v", err)
	}
	if state.ReadSeq != 1 || state.LastSeq != 3 || state.Unread != 1 {
		t.Fatalf("回执(seq=1)不符: %+v", state)
	}
	readEvent := f.lastEvent()
	if readEvent.Kind != domain.EventReadReceipt || readEvent.Read == nil ||
		readEvent.Read.ReadSeq != 1 || readEvent.Read.DeviceID != "d1" {
		t.Fatalf("read 事件契约不符: %+v", readEvent)
	}
	if len(readEvent.Targets.AccountIDs) != 1 || readEvent.Targets.AccountIDs[0] != "acc0000000001" ||
		readEvent.Targets.OriginDeviceID != "d1" {
		t.Fatalf("read 事件扇出目标不符: %+v", readEvent.Targets)
	}

	// 重复上报同值：不前进、不广播。
	eventsBefore := len(f.events)
	state, err = f.messages.Read(ctx, f.appIdentity("d1"), conv.ConversationID, domain.ReadInput{Seq: 1})
	if err != nil || state.ReadSeq != 1 {
		t.Fatalf("重复回执: %+v err=%v", state, err)
	}
	if len(f.events) != eventsBefore {
		t.Fatal("游标未前进时不应广播 read 事件")
	}

	// 越界夹取到 lastSeq；不回退。
	state, err = f.messages.Read(ctx, f.appIdentity("d1"), conv.ConversationID, domain.ReadInput{Seq: 999})
	if err != nil || state.ReadSeq != 3 || state.Unread != 0 {
		t.Fatalf("越界夹取不符: %+v err=%v", state, err)
	}
	state, err = f.messages.Read(ctx, f.appIdentity("d1"), conv.ConversationID, domain.ReadInput{Seq: 1})
	if err != nil || state.ReadSeq != 3 {
		t.Fatalf("游标不应回退: %+v err=%v", state, err)
	}

	// 每设备独立：d2 未读仍为 1。
	otherDevice, err := f.conversations.Get(ctx, f.appIdentity("d2"), conv.ConversationID)
	if err != nil {
		t.Fatalf("d2 会话详情: %v", err)
	}
	if otherDevice.ReadSeq != 0 || otherDevice.Unread != 1 {
		t.Fatalf("每设备未读应独立: readSeq=%d unread=%d", otherDevice.ReadSeq, otherDevice.Unread)
	}

	// 角色/成员/参数错误。
	_, err = f.messages.Read(ctx, f.harnessIdentity(), conv.ConversationID, domain.ReadInput{Seq: 1})
	requireCode(t, err, domain.CodeForbiddenRole)
	_, err = f.messages.Read(ctx, f.otherIdentity(), conv.ConversationID, domain.ReadInput{Seq: 1})
	requireCode(t, err, domain.CodeConversationNotFound)
	_, err = f.messages.Read(ctx, f.appIdentity("d1"), conv.ConversationID, domain.ReadInput{Seq: -1})
	requireCode(t, err, domain.CodeInvalidSeq)
}

// TestTyping 验证 typing 短状态：到期时间、限流、成员身份与事件契约。
func TestTyping(t *testing.T) {
	f := newFixture(t)
	conv := f.createDMAgent()
	ctx := context.Background()
	f.events = nil

	result, err := f.messages.Typing(ctx, f.appIdentity("d1"), conv.ConversationID,
		domain.TypingInput{State: domain.TypingStart})
	if err != nil {
		t.Fatalf("typing start: %v", err)
	}
	if result.ExpiresAt != f.now.UnixMilli()+5000 {
		t.Fatalf("typing TTL 不符: %d", result.ExpiresAt)
	}
	event := f.lastEvent()
	if event.Kind != domain.EventTyping || event.Typing == nil ||
		event.Typing.State != domain.TypingStart || event.Typing.Member.ID != "acc0000000001" ||
		event.Typing.Member.Kind != domain.KindAccount {
		t.Fatalf("typing 事件契约不符: %+v", event)
	}

	// 同设备同会话 ≥2s 限流。
	_, err = f.messages.Typing(ctx, f.appIdentity("d1"), conv.ConversationID,
		domain.TypingInput{State: domain.TypingStart})
	requireCode(t, err, domain.CodeRateLimited)

	// 非法 state / 非成员。
	_, err = f.messages.Typing(ctx, f.appIdentity("d1"), conv.ConversationID,
		domain.TypingInput{State: "pause"})
	requireCode(t, err, domain.CodeInvalidRequest)
	_, err = f.messages.Typing(ctx, f.otherIdentity(), conv.ConversationID,
		domain.TypingInput{State: domain.TypingStart})
	requireCode(t, err, domain.CodeConversationNotFound)

	// harness typing：成员身份解析为其承载 agent。
	harnessResult, err := f.messages.Typing(ctx, f.harnessIdentity(), conv.ConversationID,
		domain.TypingInput{State: domain.TypingStart})
	if err != nil {
		t.Fatalf("harness typing: %v", err)
	}
	if harnessResult.ExpiresAt <= 0 {
		t.Fatalf("harness typing 到期时间非法: %d", harnessResult.ExpiresAt)
	}
	harnessEvent := f.lastEvent()
	if harnessEvent.Kind != domain.EventTyping || harnessEvent.Typing == nil ||
		harnessEvent.Typing.Member.Kind != domain.KindAgent || harnessEvent.Typing.Member.ID != "a1" {
		t.Fatalf("harness typing 成员不符: %+v", harnessEvent)
	}
}
