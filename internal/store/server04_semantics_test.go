package store

// SERVER-04 性能优化的语义回归：
//   - ListConversations 的批量未读必须仍与权威精确口径一致（system/自己账号排除、at/seq 边界、分页）；
//   - /sync 专用的 ListConversationsForSync 必须与 ListConversations 有相同的结构字段与排序/截断语义，
//     但不查未读/游标/lastMessage。

import (
	"context"
	"reflect"
	"testing"

	"pod-server-go/internal/domain"
)

func TestListConversationsUnreadBatchExactSemantics(t *testing.T) {
	f := newConversationFixture(t)
	ctx := context.Background()
	c1 := f.createDMAgent()

	c2, created, _, err := f.repo.CreateConversation(ctx, domain.CreateConversationCommand{
		Type:      domain.ConversationDMUser,
		Title:     "小满",
		DMKey:     "acc0000000001:acc0000000002",
		CreatedBy: "acc0000000001",
		Members: []domain.ConversationMember{
			{Kind: domain.KindAccount, ID: "acc0000000001", Role: domain.RoleMember, JoinedAt: f.now},
			{Kind: domain.KindAccount, ID: "acc0000000002", Role: domain.RoleMember, JoinedAt: f.now},
		},
		Now:             f.now,
		ViewerAccountID: "acc0000000001",
		ViewerDeviceID:  "d1",
	})
	if err != nil || !created {
		t.Fatalf("创建 dm_user: created=%v err=%v", created, err)
	}

	// c1（dm_agent）：seq1 自己账号、seq2 agent、seq3 system（直插）、seq4 agent、seq5 自己、seq6 agent。
	f.appendMessage(c1.ConversationID, "cmid-s4-1", domain.KindAccount, "acc0000000001", "阿岚", "self-1", f.now+1)
	f.appendMessage(c1.ConversationID, "cmid-s4-2", domain.KindAgent, "a1", "小助", "agent-1", f.now+2)
	f.mustExec(`INSERT INTO messages (conversation_id, seq, message_id, sender_kind, sender_id, sender_name, text, at, attachments_json, mentions_json)
VALUES (?, 3, 'm900001', 'system', '', '', 'system-1', ?, '[]', '[]')`, c1.ConversationID, f.now+3)
	f.mustExec(`UPDATE conversations SET last_seq = 3, last_message_at = ? WHERE id = ?`, f.now+3, c1.ConversationID)
	f.appendMessage(c1.ConversationID, "cmid-s4-4", domain.KindAgent, "a1", "小助", "agent-2", f.now+4)
	f.appendMessage(c1.ConversationID, "cmid-s4-5", domain.KindAccount, "acc0000000001", "阿岚", "self-2", f.now+5)
	f.appendMessage(c1.ConversationID, "cmid-s4-6", domain.KindAgent, "a1", "小助", "agent-3", f.now+6)

	// c2（dm_user）：seq1 对方账号（计未读）、seq2 自己账号（不计）、seq3 对方账号（计）。
	appendOther := func(convID, clientMsgID, senderID, text string, at int64) {
		t.Helper()
		if _, err := f.repo.AppendMessage(ctx, domain.AppendMessageCommand{
			ConversationID: convID,
			ClientMsgID:    clientMsgID,
			PrincipalKind:  domain.KindAccount,
			PrincipalID:    senderID,
			AccountID:      senderID,
			SenderKind:     domain.KindAccount,
			SenderID:       senderID,
			SenderName:     "小满",
			Text:           text,
			BodyHash:       domain.BodyHash(text, nil, nil, nil),
			Now:            at,
			ExpiresAt:      at + 600_000,
		}); err != nil {
			t.Fatalf("AppendMessage(%s): %v", clientMsgID, err)
		}
	}
	appendOther(c2.ConversationID, "cmid-s4-u1", "acc0000000002", "from-xiaoman-1", f.now+11)
	appendOther(c2.ConversationID, "cmid-s4-u2", "acc0000000001", "from-me-1", f.now+12)
	appendOther(c2.ConversationID, "cmid-s4-u3", "acc0000000002", "from-xiaoman-2", f.now+13)

	// d1 已读：c1 到 seq2（未读=seq4,6 两条 agent）；c2 到 seq1（未读=seq3 对方账号一条）。
	for _, cmd := range []domain.SetReadCursorCommand{
		{AccountID: "acc0000000001", DeviceID: "d1", ConversationID: c1.ConversationID, Seq: 2, Now: f.now + 20},
		{AccountID: "acc0000000001", DeviceID: "d1", ConversationID: c2.ConversationID, Seq: 1, Now: f.now + 20},
	} {
		if _, _, err := f.repo.SetReadCursor(ctx, cmd); err != nil {
			t.Fatalf("SetReadCursor: %v", err)
		}
	}

	page, hasMore, err := f.repo.ListConversations(ctx, "acc0000000001", "d1", nil, 10)
	if err != nil || hasMore || len(page) != 2 {
		t.Fatalf("ListConversations: len=%d hasMore=%v err=%v", len(page), hasMore, err)
	}
	want := map[string]int64{c1.ConversationID: 2, c2.ConversationID: 1}
	for _, conv := range page {
		if conv.Unread != want[conv.ConversationID] {
			t.Fatalf("%s unread = %d, want %d（必须是精确 COUNT，不含 system/自己账号）", conv.ConversationID, conv.Unread, want[conv.ConversationID])
		}
	}

	// 每页 1 条走游标：未读必须在分页切片上仍正确（批量聚合以页内会话为范围，不能只算首页/全量）。
	got := map[string]int64{}
	var after *domain.ConversationCursor
	for guard := 0; guard < 5; guard++ {
		one, more, err := f.repo.ListConversations(ctx, "acc0000000001", "d1", after, 1)
		if err != nil || len(one) != 1 {
			t.Fatalf("分页 limit=1: len=%d err=%v", len(one), err)
		}
		got[one[0].ConversationID] = one[0].Unread
		if !more {
			break
		}
		after = &domain.ConversationCursor{UpdatedAt: one[0].UpdatedAt, ID: one[0].ConversationID}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("分页后未读映射 = %v，want %v", got, want)
	}

	// c1 追平到 seq6 后：未读归 0；c2 仍为 1。
	if _, _, err := f.repo.SetReadCursor(ctx, domain.SetReadCursorCommand{
		AccountID: "acc0000000001", DeviceID: "d1", ConversationID: c1.ConversationID, Seq: 6, Now: f.now + 30,
	}); err != nil {
		t.Fatalf("SetReadCursor c1 seq6: %v", err)
	}
	page, _, err = f.repo.ListConversations(ctx, "acc0000000001", "d1", nil, 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, conv := range page {
		if conv.Unread != want[conv.ConversationID] && conv.ConversationID == c2.ConversationID {
			t.Fatalf("c2 unread 不应受 c1 游标影响: %+v", conv)
		}
		if conv.ConversationID == c1.ConversationID && conv.Unread != 0 {
			t.Fatalf("c1 追平后 unread 应为 0，实际 %d", conv.Unread)
		}
	}
}

func TestListConversationsForSyncStructureMatchesList(t *testing.T) {
	f := newConversationFixture(t)
	ctx := context.Background()
	c1 := f.createDMAgent()
	c2, created, _, err := f.repo.CreateConversation(ctx, domain.CreateConversationCommand{
		Type:      domain.ConversationDMUser,
		Title:     "小满",
		DMKey:     "acc0000000001:acc0000000002",
		CreatedBy: "acc0000000001",
		Members: []domain.ConversationMember{
			{Kind: domain.KindAccount, ID: "acc0000000001", Role: domain.RoleMember, JoinedAt: f.now},
			{Kind: domain.KindAccount, ID: "acc0000000002", Role: domain.RoleMember, JoinedAt: f.now},
		},
		Now:             f.now,
		ViewerAccountID: "acc0000000001",
		ViewerDeviceID:  "d1",
	})
	if err != nil || !created {
		t.Fatalf("创建 dm_user: created=%v err=%v", created, err)
	}
	f.appendMessage(c1.ConversationID, "cmid-s4-sync-1", domain.KindAgent, "a1", "小助", "hi", f.now+100)
	f.appendMessage(c2.ConversationID, "cmid-s4-sync-2", domain.KindAgent, "a1", "小助", "hello", f.now+200)

	full, _, err := f.repo.ListConversations(ctx, "acc0000000001", "d1", nil, 10)
	if err != nil || len(full) != 2 {
		t.Fatalf("ListConversations: len=%d err=%v", len(full), err)
	}
	syncRows, hasMore, err := f.repo.ListConversationsForSync(ctx, "acc0000000001", 10)
	if err != nil || hasMore || len(syncRows) != len(full) {
		t.Fatalf("ListConversationsForSync: len=%d hasMore=%v err=%v", len(syncRows), hasMore, err)
	}
	for i := range full {
		a, b := full[i], syncRows[i]
		if a.ConversationID != b.ConversationID || a.Type != b.Type || a.Title != b.Title ||
			a.Avatar != b.Avatar || a.CreatedAt != b.CreatedAt || a.UpdatedAt != b.UpdatedAt ||
			a.LastSeq != b.LastSeq {
			t.Fatalf("sync 结构字段与 list 不一致[%d]: list=%+v sync=%+v", i, a, b)
		}
		if !reflect.DeepEqual(a.Members, b.Members) {
			t.Fatalf("sync members 与 list 不一致[%d]: list=%+v sync=%+v", i, a.Members, b.Members)
		}
		if b.Unread != 0 || b.ReadSeq != 0 || b.LastMessage != nil {
			t.Fatalf("sync 结构查询不得携带未读/游标/lastMessage: %+v", b)
		}
	}

	// 别的账号只能看到自己的会话（EXISTS 成员过滤与旧 JOIN 一致）。
	otherRows, _, err := f.repo.ListConversationsForSync(ctx, "acc0000000002", 10)
	if err != nil || len(otherRows) != 1 || otherRows[0].ConversationID != c2.ConversationID {
		t.Fatalf("acc0000000002 sync 会话 = %+v err=%v，期望仅 c2", otherRows, err)
	}
	// 截断/顺序与 ListConversations 相同：limit=1 → 取 full[0] 且 hasMore=true。
	limitRows, limitMore, err := f.repo.ListConversationsForSync(ctx, "acc0000000001", 1)
	if err != nil || !limitMore || len(limitRows) != 1 || limitRows[0].ConversationID != full[0].ConversationID {
		t.Fatalf("sync limit=1 截断不符: rows=%+v hasMore=%v err=%v", limitRows, limitMore, err)
	}
}
