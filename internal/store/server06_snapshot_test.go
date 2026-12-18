package store

// SERVER-06 回归：ListConversations 的多个读（主查询/未读/成员/lastMessage）必须来自同一读快照。
// 这里用并发追加消息制造旧实现下「主查询 lastSeq 旧、后续 lastMessage 新」的自相矛盾，
// 修复（只读事务快照）后应不可能出现 lastMessage.seq > lastSeq。

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"pod-server-go/internal/domain"
)

func TestListConversationsConsistentSnapshotUnderConcurrentAppend(t *testing.T) {
	f := newConversationFixture(t)
	ctx := context.Background()
	conv := f.createDMAgent()

	// 预置 20000 条未读消息，把「主查询之后」的未读批量 COUNT 窗口拉宽；writer 在其间追加。
	const bulk = 20000
	f.mustExec(`WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n < ?)
INSERT INTO messages (conversation_id, seq, message_id, sender_kind, sender_id, sender_name, text, at, attachments_json, mentions_json)
SELECT ?, n, 'm' || (900000000 + n), 'agent', 'a1', '小助', 'bulk', ? + n, '[]', '[]' FROM seq`, bulk, conv.ConversationID, f.now)
	f.mustExec(`UPDATE conversations SET last_seq = ?, last_message_at = ? WHERE id = ?`, bulk, f.now+bulk, conv.ConversationID)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	writerErr := make(chan error, 1)
	nextSeq := bulk
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			nextSeq++
			text := fmt.Sprintf("concurrent-%d", nextSeq)
			_, err := f.repo.AppendMessage(ctx, domain.AppendMessageCommand{
				ConversationID: conv.ConversationID,
				ClientMsgID:    fmt.Sprintf("server06-w-%d", nextSeq),
				PrincipalKind:  domain.KindAccount,
				PrincipalID:    "acc0000000001",
				AccountID:      "acc0000000001",
				SenderKind:     domain.KindAgent,
				SenderID:       "a1",
				SenderName:     "小助",
				Text:           text,
				BodyHash:       domain.BodyHash(text, nil, nil, nil),
				Now:            f.now + int64(nextSeq),
				ExpiresAt:      f.now + int64(nextSeq) + 600_000,
			})
			if err != nil {
				select {
				case writerErr <- err:
				default:
				}
				return
			}
		}
	}()

	var violation string
	deadline := time.Now().Add(3 * time.Second)
	reads := 0
	for time.Now().Before(deadline) && violation == "" {
		page, _, err := f.repo.ListConversations(ctx, "acc0000000001", "d1", nil, 10)
		if err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("ListConversations: %v", err)
		}
		reads++
		for _, c := range page {
			if c.LastMessage != nil && c.LastMessage.Seq > c.LastSeq {
				violation = fmt.Sprintf("status inconsistent: lastSeq=%d lastMessage.seq=%d", c.LastSeq, c.LastMessage.Seq)
				break
			}
		}
	}
	close(stop)
	wg.Wait()
	select {
	case err := <-writerErr:
		t.Fatalf("concurrent AppendMessage: %v", err)
	default:
	}
	if violation != "" {
		t.Fatalf("ListConversations 跨两次查询拼出不一致摘要（%s）after %d reads：缺少统一读快照", violation, reads)
	}
	t.Logf("snapshot consistent over %d reads", reads)
}

// TestReadSnapshotStableListView：同一 ReadSnapshot 内的多次列表读必须钉在同一快照；期间另一个连接
// 提交新消息，快照内仍看旧 lastSeq；退出快照后的 ListConversations 才看到新 lastSeq。
func TestReadSnapshotStableListView(t *testing.T) {
	f := newConversationFixture(t)
	ctx := context.Background()
	conv := f.createDMAgent()
	f.appendMessage(conv.ConversationID, "cmid-s6-before", domain.KindAgent, "a1", "小助", "before", f.now+1)

	var inSnapshotLastSeq int64
	err := f.db.ReadSnapshot(ctx, func(q Querier) error {
		page, _, readErr := f.repo.listConversationsSnapshot(ctx, q, "acc0000000001", "d1", nil, 10)
		if readErr != nil {
			return readErr
		}
		if len(page) != 1 || page[0].LastSeq != 1 {
			t.Fatalf("快照开始：lastSeq=%d，期望 1", page[0].LastSeq)
		}
		// 另一连接提交新消息（WAL 下不应被读快照阻塞）。
		f.appendMessage(conv.ConversationID, "cmid-s6-after", domain.KindAgent, "a1", "小助", "after", f.now+2)
		page, _, readErr = f.repo.listConversationsSnapshot(ctx, q, "acc0000000001", "d1", nil, 10)
		if readErr != nil {
			return readErr
		}
		inSnapshotLastSeq = page[0].LastSeq
		return nil
	})
	if err != nil {
		t.Fatalf("ReadSnapshot: %v", err)
	}
	if inSnapshotLastSeq != 1 {
		t.Fatalf("同一快照第二次读 lastSeq=%d，期望仍为 1（不能读到期间的提交）", inSnapshotLastSeq)
	}
	after, _, err := f.repo.ListConversations(ctx, "acc0000000001", "d1", nil, 10)
	if err != nil || len(after) != 1 || after[0].LastSeq != 2 {
		t.Fatalf("退出快照后 ListConversations 应看到 lastSeq=2，实际 %+v err=%v", after, err)
	}
}
