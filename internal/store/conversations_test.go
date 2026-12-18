package store

import (
	"context"
	"errors"
	"strings"
	"testing"

	"pod-server-go/internal/domain"
)

// 本文件覆盖 P1-B2 会话/消息纵切的存储语义（S2 §6.1/§6.2/§6.3）：
//   - dm_agent 创建幂等（dm_key 唯一 + created=false 不 bump rev）；
//   - 消息 seq 连续、幂等重放返回同一 message、不同体 409；
//   - beforeSeq/afterSeq/latest 三种分页与 hasMore/headSeq/tailSeq/lastSeq；
//   - 未读精确 COUNT（本人消息排除、自己 agent 计入）、已读游标单调不回退/越界夹取；
//   - message_attachments 引用行 + chat 附件 pending→permanent 绑定与重复绑定冲突。

const (
	testConvNow  = int64(1_700_000_000_000)
	testChatFile = "0123456789abcdef0123456789abcdef"
)

// conversationFixture 是会话/消息测试的临时库与种子数据。
type conversationFixture struct {
	t    *testing.T
	db   *DB
	repo *Repo
	now  int64
}

// newConversationFixture 建临时库并种入 acc0000000001/acc0000000002、d1..d3、agent a1（attached 到 h1）。
func newConversationFixture(t *testing.T) *conversationFixture {
	t.Helper()
	db := newTestDB(t) // 复用 store_test.go 的 Open+Setup 助手
	fixture := &conversationFixture{t: t, db: db, repo: NewRepo(db), now: testConvNow}
	// schema v4：活动账号必须有 recovery_pubkey；devices 必须有 16 位小写 hex fingerprint。
	fixture.mustExec(`
INSERT INTO accounts (id, nickname, avatar, recovery_pubkey, created_at) VALUES
  ('acc0000000001', '阿岚', '', ?, ?),
  ('acc0000000002', '小满', '', ?, ?)`,
		testRecoveryPubkey1, fixture.now,
		testRecoveryPubkey2, fixture.now)
	fixture.mustExec(`
INSERT INTO devices (id, account_id, pubkey, fingerprint, name, created_at) VALUES
  ('d1', 'acc0000000001', ?, ?, '桌面', ?),
  ('d2', 'acc0000000002', ?, ?, '手机', ?),
  ('d3', 'acc0000000001', ?, ?, '桥接', ?)`,
		strings.Repeat("A", 43), testFingerprint1, fixture.now,
		strings.Repeat("B", 43), testFingerprint2, fixture.now,
		strings.Repeat("C", 43), "1111111111111111", fixture.now)
	fixture.mustExec(`
INSERT INTO agents (id, owner_account_id, name, avatar, visibility, created_at, updated_at)
VALUES ('a1', 'acc0000000001', '小助', '', 'private', ?, ?)`, fixture.now, fixture.now)
	fixture.mustExec(`
INSERT INTO harnesses (id, account_id, device_id, type, name, version, capabilities_json, created_at)
VALUES ('h1', 'acc0000000001', 'd3', 'dsh', '家里的 DSH', '0.4.2', '{}', ?)`, fixture.now)
	fixture.mustExec(`
INSERT INTO agent_attachments (agent_id, harness_id, status, attached_at)
VALUES ('a1', 'h1', 'attached', ?)`, fixture.now)
	return fixture
}

// mustExec 直连执行种子 SQL（失败即终止用例）。
func (f *conversationFixture) mustExec(query string, args ...any) {
	f.t.Helper()
	if _, err := f.db.sql.ExecContext(context.Background(), query, args...); err != nil {
		f.t.Fatalf("种子 SQL 执行失败: %v\n%s", err, query)
	}
}

// dmAgentCommand 返回 (acc0000000001,a1) dm_agent 创建命令（viewer=acc0000000001/d1）。
func (f *conversationFixture) dmAgentCommand() domain.CreateConversationCommand {
	return domain.CreateConversationCommand{
		Type:      domain.ConversationDMAgent,
		Title:     "小助",
		DMKey:     "acc0000000001:a1",
		CreatedBy: "acc0000000001",
		Members: []domain.ConversationMember{
			{Kind: domain.KindAccount, ID: "acc0000000001", Role: domain.RoleMember, JoinedAt: f.now},
			{Kind: domain.KindAgent, ID: "a1", Role: domain.RoleMember, JoinedAt: f.now},
		},
		Now:             f.now,
		ViewerAccountID: "acc0000000001",
		ViewerDeviceID:  "d1",
	}
}

// createDMAgent 创建 (acc0000000001,a1) 会话并断言成功。
func (f *conversationFixture) createDMAgent() domain.Conversation {
	f.t.Helper()
	conv, created, rev, err := f.repo.CreateConversation(context.Background(), f.dmAgentCommand())
	if err != nil {
		f.t.Fatalf("CreateConversation: %v", err)
	}
	if !created || rev != 1 {
		f.t.Fatalf("首次创建应 created=true rev=1，得到 created=%v rev=%d", created, rev)
	}
	return conv
}

// appendMessage 追加一条消息并断言成功。
func (f *conversationFixture) appendMessage(conversationID, clientMsgID, senderKind, senderID, senderName, text string, now int64) domain.AppendMessageResult {
	f.t.Helper()
	principalKind, principalID := domain.KindAccount, senderID
	if senderKind == domain.KindAgent {
		principalKind, principalID = domain.RoleHarness, "h1"
	}
	result, err := f.repo.AppendMessage(context.Background(), domain.AppendMessageCommand{
		ConversationID: conversationID,
		ClientMsgID:    clientMsgID,
		PrincipalKind:  principalKind,
		PrincipalID:    principalID,
		AccountID:      "acc0000000001",
		SenderKind:     senderKind,
		SenderID:       senderID,
		SenderName:     senderName,
		Text:           text,
		BodyHash:       domain.BodyHash(text, nil, nil, nil),
		Now:            now,
		ExpiresAt:      now + 600_000,
	})
	if err != nil {
		f.t.Fatalf("AppendMessage(%s): %v", clientMsgID, err)
	}
	return result
}

// TestRepoCreateConversationIdempotent 验证 dm_agent 创建、成员快照与 dm_key 幂等。
func TestRepoCreateConversationIdempotent(t *testing.T) {
	fixture := newConversationFixture(t)
	ctx := context.Background()

	conv := fixture.createDMAgent()
	if conv.ConversationID != "c1" || conv.Type != domain.ConversationDMAgent || conv.Title != "小助" {
		t.Fatalf("新建会话字段不符: %+v", conv)
	}
	if conv.LastSeq != 0 || conv.LastMessage != nil || conv.Unread != 0 || conv.ReadSeq != 0 {
		t.Fatalf("空会话摘要应为 0/null: %+v", conv)
	}
	if conv.UpdatedAt != conv.CreatedAt {
		t.Fatalf("空会话 updatedAt 应等于 createdAt: %+v", conv)
	}
	if len(conv.Members) != 2 {
		t.Fatalf("dm_agent 应有 2 个成员，得到 %d", len(conv.Members))
	}
	if conv.Members[0].Kind != domain.KindAccount || conv.Members[0].ID != "acc0000000001" || conv.Members[0].DisplayName != "阿岚" {
		t.Fatalf("account 成员快照不符: %+v", conv.Members[0])
	}
	if conv.Members[1].Kind != domain.KindAgent || conv.Members[1].ID != "a1" || conv.Members[1].DisplayName != "小助" {
		t.Fatalf("agent 成员快照不符: %+v", conv.Members[1])
	}

	// 重复创建：返回既有会话，created=false，不新增行、不 bump rev。
	existing, created, rev, err := fixture.repo.CreateConversation(ctx, fixture.dmAgentCommand())
	if err != nil {
		t.Fatalf("重复 CreateConversation: %v", err)
	}
	if created || rev != 0 {
		t.Fatalf("重复创建应 created=false rev=0，得到 created=%v rev=%d", created, rev)
	}
	if existing.ConversationID != "c1" {
		t.Fatalf("重复创建应返回 c1，得到 %q", existing.ConversationID)
	}
	if got := queryInt(t, fixture.db, `SELECT count(*) FROM conversations`); got != 1 {
		t.Fatalf("会话行数 = %d，期望 1", got)
	}
	if got, err := GetRev(ctx, fixture.db); err != nil || got != 1 {
		t.Fatalf("rev = %d, %v；期望 1", got, err)
	}
}

// TestRepoAppendMessageSeqAndIdempotency 验证 seq 连续、幂等重放与不同体 409。
func TestRepoAppendMessageSeqAndIdempotency(t *testing.T) {
	fixture := newConversationFixture(t)
	conv := fixture.createDMAgent()
	ctx := context.Background()

	firstCommand := domain.AppendMessageCommand{
		ConversationID: conv.ConversationID,
		ClientMsgID:    "cmid-0001",
		PrincipalKind:  domain.KindAccount,
		PrincipalID:    "acc0000000001",
		AccountID:      "acc0000000001",
		SenderKind:     domain.KindAccount,
		SenderID:       "acc0000000001",
		SenderName:     "阿岚",
		Text:           "你好",
		BodyHash:       domain.BodyHash("你好", nil, nil, nil),
		Now:            fixture.now,
		ExpiresAt:      fixture.now + 600_000,
	}
	first, err := fixture.repo.AppendMessage(ctx, firstCommand)
	if err != nil {
		t.Fatalf("首条消息: %v", err)
	}
	if first.Duplicate || first.Message.Seq != 1 || first.Message.MessageID != "m1" {
		t.Fatalf("首条消息应为 seq=1/m1/duplicate=false，得到 %+v", first)
	}
	if first.Message.Sender.Kind != domain.KindAccount || first.Message.Sender.ID == nil ||
		*first.Message.Sender.ID != "acc0000000001" || first.Message.Sender.Name == nil || *first.Message.Sender.Name != "阿岚" {
		t.Fatalf("发送者快照不符: %+v", first.Message.Sender)
	}
	if first.Message.Attachments == nil || first.Message.Mentions == nil {
		t.Fatal("空附件/提及应序列化为空数组而不是 nil")
	}

	second := fixture.appendMessage(conv.ConversationID, "cmid-0002", domain.KindAgent, "a1", "小助", "收到", fixture.now+1)
	if second.Message.Seq != 2 || second.Message.MessageID != "m2" {
		t.Fatalf("第二条消息应为 seq=2/m2，得到 %+v", second.Message)
	}
	if got := queryInt(t, fixture.db, `SELECT last_seq FROM conversations WHERE id = 'c1'`); got != 2 {
		t.Fatalf("conversations.last_seq = %d，期望 2", got)
	}
	if got := queryInt(t, fixture.db, `SELECT last_message_at FROM conversations WHERE id = 'c1'`); got != fixture.now+1 {
		t.Fatalf("last_message_at = %d，期望单调推进到 %d", got, fixture.now+1)
	}

	// 幂等重放：返回首次写入的同一 message，不分配新 seq、不新增行。
	replay, err := fixture.repo.AppendMessage(ctx, firstCommand)
	if err != nil {
		t.Fatalf("幂等重放: %v", err)
	}
	if !replay.Duplicate || replay.Message.MessageID != "m1" || replay.Message.Seq != 1 {
		t.Fatalf("重放应 duplicate=true 且返回 m1/seq=1，得到 %+v", replay)
	}
	if got := queryInt(t, fixture.db, `SELECT count(*) FROM messages`); got != 2 {
		t.Fatalf("重放后消息行数 = %d，期望 2", got)
	}
	if got := queryInt(t, fixture.db, `SELECT count(*) FROM idempotency_keys`); got != 2 {
		t.Fatalf("幂等键行数 = %d，期望 2", got)
	}

	// 同 clientMsgId 不同体 → 409 idempotency_conflict。
	conflictCommand := firstCommand
	conflictCommand.Text = "换一句话"
	conflictCommand.BodyHash = domain.BodyHash("换一句话", nil, nil, nil)
	if _, err := fixture.repo.AppendMessage(ctx, conflictCommand); !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Fatalf("不同体应返回 ErrIdempotencyConflict，得到 %v", err)
	}

	// LookupIdempotency：一致命中、不一致冲突、未知未命中。
	hit, found, err := fixture.repo.LookupIdempotency(ctx, domain.KindAccount, "acc0000000001", "cmid-0001",
		"c1", domain.BodyHash("你好", nil, nil, nil), fixture.now+1000)
	if err != nil || !found || !hit.Duplicate || hit.Message.MessageID != "m1" {
		t.Fatalf("幂等命中不符: hit=%+v found=%v err=%v", hit, found, err)
	}
	if _, _, err := fixture.repo.LookupIdempotency(ctx, domain.KindAccount, "acc0000000001", "cmid-0001",
		"c1", domain.BodyHash("不一致", nil, nil, nil), fixture.now+1000); !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Fatalf("LookupIdempotency 不同体应冲突，得到 %v", err)
	}
	if _, found, err := fixture.repo.LookupIdempotency(ctx, domain.KindAccount, "acc0000000001", "cmid-9", "c1", "x", fixture.now); err != nil || found {
		t.Fatalf("未知幂等键应未命中: found=%v err=%v", found, err)
	}
}

// TestRepoListMessagesPagination 覆盖三种分页与 hasMore/headSeq/tailSeq/lastSeq 语义（N2 #4）。
func TestRepoListMessagesPagination(t *testing.T) {
	fixture := newConversationFixture(t)
	conv := fixture.createDMAgent()
	ctx := context.Background()
	fixture.appendMessage(conv.ConversationID, "cmid-1", domain.KindAccount, "acc0000000001", "阿岚", "第一条", fixture.now)
	fixture.appendMessage(conv.ConversationID, "cmid-2", domain.KindAccount, "acc0000000001", "阿岚", "第二条", fixture.now+1)
	fixture.appendMessage(conv.ConversationID, "cmid-3", domain.KindAccount, "acc0000000001", "阿岚", "第三条", fixture.now+2)

	latest, err := fixture.repo.ListMessages(ctx, conv.ConversationID, nil, nil, 2)
	if err != nil {
		t.Fatalf("最新一页: %v", err)
	}
	if len(latest.Messages) != 2 || latest.Messages[0].Seq != 2 || latest.Messages[1].Seq != 3 {
		t.Fatalf("最新一页应按 seq 升序返回 [2,3]，得到 %+v", latest.Messages)
	}
	if !latest.HasMore || latest.LastSeq != 3 || latest.HeadSeq == nil || *latest.HeadSeq != 2 ||
		latest.TailSeq == nil || *latest.TailSeq != 3 {
		t.Fatalf("最新一页分页元信息不符: %+v", latest)
	}

	beforeSeq := int64(3)
	beforePage, err := fixture.repo.ListMessages(ctx, conv.ConversationID, &beforeSeq, nil, 2)
	if err != nil {
		t.Fatalf("beforeSeq: %v", err)
	}
	if len(beforePage.Messages) != 2 || beforePage.Messages[0].Seq != 1 || beforePage.Messages[1].Seq != 2 ||
		beforePage.HasMore {
		t.Fatalf("beforeSeq=3 应返回 [1,2] 且 hasMore=false，得到 %+v", beforePage)
	}

	afterSeq := int64(0)
	afterPage, err := fixture.repo.ListMessages(ctx, conv.ConversationID, nil, &afterSeq, 1)
	if err != nil {
		t.Fatalf("afterSeq: %v", err)
	}
	if len(afterPage.Messages) != 1 || afterPage.Messages[0].Seq != 1 || !afterPage.HasMore ||
		afterPage.TailSeq == nil || *afterPage.TailSeq != 1 || afterPage.LastSeq != 3 {
		t.Fatalf("afterSeq=0&limit=1 应返回 [1] 且 hasMore=true，得到 %+v", afterPage)
	}

	afterTail := int64(2)
	tailPage, err := fixture.repo.ListMessages(ctx, conv.ConversationID, nil, &afterTail, 10)
	if err != nil {
		t.Fatalf("afterSeq=2: %v", err)
	}
	if len(tailPage.Messages) != 1 || tailPage.Messages[0].Seq != 3 || tailPage.HasMore {
		t.Fatalf("afterSeq=2 应返回 [3] 且 hasMore=false，得到 %+v", tailPage)
	}

	afterLast := int64(3)
	emptyPage, err := fixture.repo.ListMessages(ctx, conv.ConversationID, nil, &afterLast, 10)
	if err != nil {
		t.Fatalf("afterSeq=3: %v", err)
	}
	if len(emptyPage.Messages) != 0 || emptyPage.HasMore || emptyPage.HeadSeq != nil ||
		emptyPage.TailSeq != nil || emptyPage.LastSeq != 3 {
		t.Fatalf("空页元信息不符: %+v", emptyPage)
	}
}

// TestRepoUnreadAndReadCursor 验证未读精确计数与已读游标单调性（B7/草案 §4.6）。
func TestRepoUnreadAndReadCursor(t *testing.T) {
	fixture := newConversationFixture(t)
	conv := fixture.createDMAgent()
	ctx := context.Background()
	fixture.appendMessage(conv.ConversationID, "cmid-1", domain.KindAccount, "acc0000000001", "阿岚", "我的消息", fixture.now)
	fixture.appendMessage(conv.ConversationID, "cmid-2", domain.KindAgent, "a1", "小助", "agent 回复", fixture.now+1)
	fixture.appendMessage(conv.ConversationID, "cmid-3", domain.KindAccount, "acc0000000001", "阿岚", "我的第二条", fixture.now+2)

	// 本人 2 条排除、自己 agent 1 条计入 → unread=1（不是 lastSeq-readSeq=3）。
	unread, err := fixture.repo.UnreadCount(ctx, conv.ConversationID, "acc0000000001", "d1")
	if err != nil || unread != 1 {
		t.Fatalf("UnreadCount = %d, %v；期望 1", unread, err)
	}

	state, advanced, err := fixture.repo.SetReadCursor(ctx, domain.SetReadCursorCommand{
		AccountID: "acc0000000001", DeviceID: "d1", ConversationID: conv.ConversationID, Seq: 1, Now: fixture.now + 10,
	})
	if err != nil {
		t.Fatalf("SetReadCursor(1): %v", err)
	}
	if !advanced || state.ReadSeq != 1 || state.LastSeq != 3 || state.Unread != 1 {
		t.Fatalf("回执(seq=1)不符: state=%+v advanced=%v", state, advanced)
	}

	// 重复上报同值：不前进。
	state, advanced, err = fixture.repo.SetReadCursor(ctx, domain.SetReadCursorCommand{
		AccountID: "acc0000000001", DeviceID: "d1", ConversationID: conv.ConversationID, Seq: 1, Now: fixture.now + 20,
	})
	if err != nil || advanced || state.ReadSeq != 1 {
		t.Fatalf("重复上报不应前进: state=%+v advanced=%v err=%v", state, advanced, err)
	}

	// 越界夹取到 lastSeq，不回退。
	state, advanced, err = fixture.repo.SetReadCursor(ctx, domain.SetReadCursorCommand{
		AccountID: "acc0000000001", DeviceID: "d1", ConversationID: conv.ConversationID, Seq: 999, Now: fixture.now + 30,
	})
	if err != nil || !advanced || state.ReadSeq != 3 || state.Unread != 0 {
		t.Fatalf("越界夹取不符: state=%+v advanced=%v err=%v", state, advanced, err)
	}
	state, advanced, err = fixture.repo.SetReadCursor(ctx, domain.SetReadCursorCommand{
		AccountID: "acc0000000001", DeviceID: "d1", ConversationID: conv.ConversationID, Seq: 1, Now: fixture.now + 40,
	})
	if err != nil || advanced || state.ReadSeq != 3 {
		t.Fatalf("游标不应回退: state=%+v advanced=%v err=%v", state, advanced, err)
	}

	// 会话详情：当前设备 readSeq/unread + lastMessage 摘要。
	detail, err := fixture.repo.GetConversation(ctx, conv.ConversationID, "acc0000000001", "d1")
	if err != nil {
		t.Fatalf("GetConversation: %v", err)
	}
	if detail.ReadSeq != 3 || detail.Unread != 0 || detail.LastSeq != 3 {
		t.Fatalf("会话详情未读字段不符: %+v", detail)
	}
	if detail.LastMessage == nil || detail.LastMessage.MessageID != "m3" || detail.LastMessage.Preview != "我的第二条" {
		t.Fatalf("lastMessage 摘要不符: %+v", detail.LastMessage)
	}

	// 同账号新设备 d3 视角：无游标（readSeq=0）时本人消息仍排除、自己 agent 消息计入 → unread=1。
	fresh, err := fixture.repo.GetConversation(ctx, conv.ConversationID, "acc0000000001", "d3")
	if err != nil {
		t.Fatalf("GetConversation(acc0000000001/d3): %v", err)
	}
	if fresh.ReadSeq != 0 || fresh.Unread != 1 {
		t.Fatalf("新设备视角 readSeq=%d unread=%d；期望 0/1", fresh.ReadSeq, fresh.Unread)
	}
}

// TestRepoAppendMessageAttachments 验证附件引用行与 chat 附件 pending→permanent 绑定。
func TestRepoAppendMessageAttachments(t *testing.T) {
	fixture := newConversationFixture(t)
	conv := fixture.createDMAgent()
	ctx := context.Background()
	fixture.mustExec(`
INSERT INTO files (id, owner_account_id, name, size, mime, storage_area, created_at, expires_at)
VALUES (?, 'acc0000000001', 'photo.png', 1024, 'image/png', 'buffer', ?, ?)`,
		testChatFile, fixture.now, fixture.now+3_600_000)

	refs := []domain.AttachmentRef{{Kind: domain.AttachmentKindChat, ID: testChatFile}}
	command := domain.AppendMessageCommand{
		ConversationID: conv.ConversationID,
		ClientMsgID:    "cmid-att-1",
		PrincipalKind:  domain.KindAccount,
		PrincipalID:    "acc0000000001",
		AccountID:      "acc0000000001",
		SenderKind:     domain.KindAccount,
		SenderID:       "acc0000000001",
		SenderName:     "阿岚",
		Text:           "看图",
		Attachments: []domain.MessageAttachment{{
			Kind: domain.AttachmentKindChat, ID: testChatFile, Name: "photo.png", Size: 1024, Mime: "image/png",
		}},
		BodyHash:  domain.BodyHash("看图", refs, nil, nil),
		Now:       fixture.now,
		ExpiresAt: fixture.now + 600_000,
	}
	result, err := fixture.repo.AppendMessage(ctx, command)
	if err != nil {
		t.Fatalf("带附件发送: %v", err)
	}
	if len(result.Message.Attachments) != 1 || result.Message.Attachments[0].ID != testChatFile {
		t.Fatalf("消息附件快照不符: %+v", result.Message.Attachments)
	}
	if got := queryInt(t, fixture.db, `SELECT count(*) FROM message_attachments`); got != 1 {
		t.Fatalf("message_attachments 行数 = %d，期望 1", got)
	}
	if got := queryString(t, fixture.db, `SELECT storage_area FROM files WHERE id = ?`, testChatFile); got != "permanent" {
		t.Fatalf("绑定后 storage_area = %q，期望 permanent", got)
	}
	if got := queryInt(t, fixture.db, `SELECT ref_count FROM files WHERE id = ?`, testChatFile); got != 1 {
		t.Fatalf("绑定后 ref_count = %d，期望 1", got)
	}

	// 幂等重放：命中先于附件绑定，不因附件已 permanent 而冲突。
	replay, err := fixture.repo.AppendMessage(ctx, command)
	if err != nil || !replay.Duplicate {
		t.Fatalf("带附件幂等重放应命中: duplicate=%v err=%v", replay.Duplicate, err)
	}
	if got := queryInt(t, fixture.db, `SELECT count(*) FROM message_attachments`); got != 1 {
		t.Fatalf("重放后引用行数 = %d，期望 1", got)
	}

	// 另一条消息复用同一附件 → 409 冲突（pending→permanent 只能一次）。
	second := command
	second.ClientMsgID = "cmid-att-2"
	second.Text = "再用一次"
	second.BodyHash = domain.BodyHash("再用一次", refs, nil, nil)
	second.Now = fixture.now + 1
	second.ExpiresAt = fixture.now + 600_001
	if _, err := fixture.repo.AppendMessage(ctx, second); !errors.Is(err, domain.ErrAttachmentConflict) {
		t.Fatalf("重复绑定应返回 ErrAttachmentConflict，得到 %v", err)
	}
}

// TestRepoListConversationsOrderAndCursor 验证列表排序、游标分页与每设备未读。
func TestRepoListConversationsOrderAndCursor(t *testing.T) {
	fixture := newConversationFixture(t)
	ctx := context.Background()
	agentConv := fixture.createDMAgent()

	userConv, created, _, err := fixture.repo.CreateConversation(ctx, domain.CreateConversationCommand{
		Type:      domain.ConversationDMUser,
		Title:     "小满",
		DMKey:     "acc0000000001:acc0000000002",
		CreatedBy: "acc0000000001",
		Members: []domain.ConversationMember{
			{Kind: domain.KindAccount, ID: "acc0000000001", Role: domain.RoleMember, JoinedAt: fixture.now},
			{Kind: domain.KindAccount, ID: "acc0000000002", Role: domain.RoleMember, JoinedAt: fixture.now},
		},
		Now:             fixture.now,
		ViewerAccountID: "acc0000000001",
		ViewerDeviceID:  "d1",
	})
	if err != nil || !created || userConv.ConversationID != "c2" {
		t.Fatalf("创建 dm_user: created=%v err=%v conv=%+v", created, err, userConv)
	}

	// c2 先有新消息、c1 后到 → 列表按 updatedAt 降序：c1 在前。
	fixture.appendMessage(userConv.ConversationID, "cmid-u-1", domain.KindAccount, "acc0000000001", "阿岚", "给小满", fixture.now+1000)
	fixture.appendMessage(agentConv.ConversationID, "cmid-a-1", domain.KindAgent, "a1", "小助", "给 agent", fixture.now+2000)

	page, hasMore, err := fixture.repo.ListConversations(ctx, "acc0000000001", "d1", nil, 1)
	if err != nil || !hasMore || len(page) != 1 {
		t.Fatalf("第一页: len=%d hasMore=%v err=%v", len(page), hasMore, err)
	}
	if page[0].ConversationID != agentConv.ConversationID {
		t.Fatalf("第一页应为 c1（updatedAt 更新），得到 %q", page[0].ConversationID)
	}
	if page[0].LastMessage == nil || page[0].LastMessage.MessageID == "" {
		t.Fatalf("列表项应有 lastMessage 摘要: %+v", page[0])
	}

	cursor := domain.ConversationCursor{UpdatedAt: page[0].UpdatedAt, ID: page[0].ConversationID}
	secondPage, hasMore, err := fixture.repo.ListConversations(ctx, "acc0000000001", "d1", &cursor, 1)
	if err != nil || hasMore || len(secondPage) != 1 || secondPage[0].ConversationID != userConv.ConversationID {
		t.Fatalf("第二页: page=%+v hasMore=%v err=%v", secondPage, hasMore, err)
	}

	// acc0000000002 视角：只有 c2，且 acc0000000001 发送的消息计入 unread=1。
	u2Page, hasMore, err := fixture.repo.ListConversations(ctx, "acc0000000002", "d2", nil, 10)
	if err != nil || hasMore || len(u2Page) != 1 {
		t.Fatalf("acc0000000002 列表: len=%d hasMore=%v err=%v", len(u2Page), hasMore, err)
	}
	if u2Page[0].ConversationID != userConv.ConversationID || u2Page[0].Unread != 1 {
		t.Fatalf("acc0000000002 列表项不符: %+v", u2Page[0])
	}
}
