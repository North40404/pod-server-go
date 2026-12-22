package store

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"testing"

	"pod-server-go/internal/domain"
)

const retentionDayMS int64 = 24 * 60 * 60 * 1000

func retentionMessageID(seq int64) string { return fmt.Sprintf("m%d", 100000+seq) }

// insertRetentionMessages 直接给已存在的会话插入 seq=1..len(ats) 的消息，并同步 last_seq。
func insertRetentionMessages(t *testing.T, f *conversationFixture, convID string, ats []int64) {
	t.Helper()
	err := f.db.WithinTx(context.Background(), func(tx *Tx) error {
		for i, at := range ats {
			seq := int64(i + 1)
			if _, err := tx.execContext(context.Background(), `
INSERT INTO messages (conversation_id, seq, message_id, sender_kind, sender_id, sender_name, text, at, attachments_json)
VALUES (?, ?, ?, 'account', 'acc0000000001', '阿岚', ?, ?, '[]')`,
				convID, seq, retentionMessageID(seq), fmt.Sprintf("消息%d", seq), at); err != nil {
				return err
			}
		}
		_, err := tx.execContext(context.Background(), `UPDATE conversations SET last_seq = ?, last_message_at = ? WHERE id = ?`,
			len(ats), ats[len(ats)-1], convID)
		return err
	})
	if err != nil {
		t.Fatalf("seed retention messages: %v", err)
	}
}

func retentionPolicy(maxMessages, maxAgeDays, batch int) RetentionPolicy {
	return RetentionPolicy{MaxMessagesPerConversation: maxMessages, MaxAgeDays: maxAgeDays, BatchSize: batch}
}

func retentionCounts(t *testing.T, f *conversationFixture, convID string) (count, minSeq, maxSeq, floor int64) {
	t.Helper()
	count = queryInt(t, f.db, `SELECT COUNT(*) FROM messages WHERE conversation_id = ?`, convID)
	minSeq = queryInt(t, f.db, `SELECT COALESCE(MIN(seq),0) FROM messages WHERE conversation_id = ?`, convID)
	maxSeq = queryInt(t, f.db, `SELECT COALESCE(MAX(seq),0) FROM messages WHERE conversation_id = ?`, convID)
	floor = queryInt(t, f.db, `SELECT messages_floor_seq FROM conversations WHERE id = ?`, convID)
	return
}

func TestRetentionTrimCountBoundaryAndIdempotent(t *testing.T) {
	f := newConversationFixture(t)
	conv := f.createDMAgent()
	ats := make([]int64, 1200)
	for i := range ats {
		ats[i] = f.now + int64(i)
	}
	insertRetentionMessages(t, f, conv.ConversationID, ats)

	res, err := f.repo.TrimConversationForRetention(context.Background(), conv.ConversationID, retentionPolicy(1000, 0, 500), f.now+2000)
	if err != nil {
		t.Fatalf("Trim: %v", err)
	}
	if res.DeletedMessages != 200 || res.FloorAfter != 200 || res.ReplyRefsCleared != 0 || res.ChatFilesMarkedDeleted != 0 {
		t.Fatalf("首轮结果不符: %+v", res)
	}
	count, minSeq, maxSeq, floor := retentionCounts(t, f, conv.ConversationID)
	if count != 1000 || minSeq != 201 || maxSeq != 1200 || floor != 200 {
		t.Fatalf("count=%d min=%d max=%d floor=%d，期望 1000/201/1200/200", count, minSeq, maxSeq, floor)
	}
	if got := queryInt(t, f.db, `SELECT last_seq FROM conversations WHERE id = ?`, conv.ConversationID); got != 1200 {
		t.Fatalf("last_seq 不应回退: %d", got)
	}
	// 重复清理必须幂等：没有新的可删前缀。
	res2, err := f.repo.TrimConversationForRetention(context.Background(), conv.ConversationID, retentionPolicy(1000, 0, 500), f.now+2000)
	if err != nil || res2.DeletedMessages != 0 || res2.FloorAfter != 200 {
		t.Fatalf("重复 Trim 不幂等: %+v err=%v", res2, err)
	}
}

func TestRetentionTrimBatchSplitsAt500(t *testing.T) {
	f := newConversationFixture(t)
	conv := f.createDMAgent()
	// 全部 old（at < now-30d），age-only 边界 = L = 1300，会跨 3 个 ≤500 事务。
	ats := make([]int64, 1300)
	for i := range ats {
		ats[i] = f.now - 40*retentionDayMS + int64(i)
	}
	insertRetentionMessages(t, f, conv.ConversationID, ats)
	wantFloors := []int64{500, 1000, 1300}
	for i, want := range wantFloors {
		res, err := f.repo.TrimConversationForRetention(context.Background(), conv.ConversationID, retentionPolicy(0, 30, 500), f.now)
		if err != nil {
			t.Fatalf("batch %d: %v", i, err)
		}
		if res.DeletedMessages != 500 && i < 2 {
			t.Fatalf("batch %d deleted=%d，期望500", i, res.DeletedMessages)
		}
		if i == 2 && res.DeletedMessages != 300 {
			t.Fatalf("最后一批 deleted=%d，期望300", res.DeletedMessages)
		}
		if res.FloorAfter != want {
			t.Fatalf("batch %d floor=%d，期望%d", i, res.FloorAfter, want)
		}
	}
	res, err := f.repo.TrimConversationForRetention(context.Background(), conv.ConversationID, retentionPolicy(0, 30, 500), f.now)
	if err != nil || res.DeletedMessages != 0 || res.FloorAfter != 1300 {
		t.Fatalf("清空后重复 Trim: %+v err=%v", res, err)
	}
	count, minSeq, maxSeq, floor := retentionCounts(t, f, conv.ConversationID)
	if count != 0 || minSeq != 0 || maxSeq != 0 || floor != 1300 {
		t.Fatalf("清空后 count/min/max/floor=%d/%d/%d/%d", count, minSeq, maxSeq, floor)
	}
	if got := queryInt(t, f.db, `SELECT last_seq FROM conversations WHERE id = ?`, conv.ConversationID); got != 1300 {
		t.Fatalf("清空后 last_seq=%d，应保持1300", got)
	}
	// 清空到 floor=lastSeq 后：retainedFromSeq=lastSeq+1，所有模式空页、hasMore=false、不报错。
	emptyPage, err := f.repo.ListMessages(context.Background(), conv.ConversationID, nil, nil, 50)
	if err != nil || len(emptyPage.Messages) != 0 || emptyPage.HasMore || emptyPage.LastSeq != 1300 ||
		emptyPage.RetainedFromSeq != 1301 || emptyPage.HeadSeq != nil || emptyPage.TailSeq != nil {
		t.Fatalf("清空后 latest 页不符: err=%v page=%+v", err, emptyPage)
	}
	zero := int64(0)
	emptyAfter, err := f.repo.ListMessages(context.Background(), conv.ConversationID, nil, &zero, 50)
	if err != nil || len(emptyAfter.Messages) != 0 || emptyAfter.HasMore || emptyAfter.RetainedFromSeq != 1301 {
		t.Fatalf("清空后 afterSeq=0 页不符: err=%v page=%+v", err, emptyAfter)
	}
}

func TestRetentionAgeOnlyDeletesContinuousOldPrefix(t *testing.T) {
	f := newConversationFixture(t)
	conv := f.createDMAgent()
	now := f.now + 100*retentionDayMS
	ats := []int64{
		now - 40*retentionDayMS,
		now - 31*retentionDayMS,
		now - 1*retentionDayMS,
		now - 40*retentionDayMS, // at 很旧，但排在第一条 fresh 之后：不能造洞
		now - 2*retentionDayMS,
		now - 30*retentionDayMS, // 恰好 cutoff：at>=cutoff 视为 fresh
	}
	insertRetentionMessages(t, f, conv.ConversationID, ats)
	res, err := f.repo.TrimConversationForRetention(context.Background(), conv.ConversationID, retentionPolicy(0, 30, 500), now)
	if err != nil {
		t.Fatalf("age-only Trim: %v", err)
	}
	if res.DeletedMessages != 2 || res.FloorAfter != 2 {
		t.Fatalf("age-only 应只删 old 连续前缀1..2: %+v", res)
	}
	count, minSeq, maxSeq, floor := retentionCounts(t, f, conv.ConversationID)
	if count != 4 || minSeq != 3 || maxSeq != 6 || floor != 2 {
		t.Fatalf("age-only count/min/max/floor=%d/%d/%d/%d", count, minSeq, maxSeq, floor)
	}
	// seq4 的 at 仍很旧但被连续性保护：仍存在。
	if got := queryInt(t, f.db, `SELECT COUNT(*) FROM messages WHERE conversation_id=? AND seq=4`, conv.ConversationID); got != 1 {
		t.Fatalf("fresh 之后的旧 at 消息应保留（不能造中间洞），count=%d", got)
	}
}

func TestListMessagesRetainedFloorAndHasMore(t *testing.T) {
	f := newConversationFixture(t)
	conv := f.createDMAgent()
	ats := make([]int64, 1200)
	for i := range ats {
		ats[i] = f.now + int64(i)
	}
	insertRetentionMessages(t, f, conv.ConversationID, ats)
	if _, err := f.repo.TrimConversationForRetention(context.Background(), conv.ConversationID, retentionPolicy(1000, 0, 500), f.now+2000); err != nil {
		t.Fatalf("Trim: %v", err)
	}
	ctx := context.Background()
	latest, err := f.repo.ListMessages(ctx, conv.ConversationID, nil, nil, 50)
	if err != nil {
		t.Fatalf("latest: %v", err)
	}
	if latest.RetainedFromSeq != 201 || latest.LastSeq != 1200 || !latest.HasMore || len(latest.Messages) != 50 ||
		latest.HeadSeq == nil || latest.TailSeq == nil || *latest.HeadSeq != 1151 || *latest.TailSeq != 1200 {
		t.Fatalf("latest page 不符: retained=%d last=%d hasMore=%v len=%d head=%v tail=%v",
			latest.RetainedFromSeq, latest.LastSeq, latest.HasMore, len(latest.Messages), latest.HeadSeq, latest.TailSeq)
	}
	before := int64(251)
	bp, err := f.repo.ListMessages(ctx, conv.ConversationID, &before, nil, 50)
	if err != nil || bp.RetainedFromSeq != 201 || bp.HasMore || len(bp.Messages) != 50 || bp.Messages[0].Seq != 201 || bp.Messages[49].Seq != 250 {
		t.Fatalf("before=251 页不符: err=%v page=%+v", err, bp)
	}
	floorBefore := int64(201)
	empty, err := f.repo.ListMessages(ctx, conv.ConversationID, &floorBefore, nil, 50)
	if err != nil || empty.HasMore || len(empty.Messages) != 0 || empty.LastSeq != 1200 || empty.RetainedFromSeq != 201 || empty.HeadSeq != nil || empty.TailSeq != nil {
		t.Fatalf("before=floor 应空页 hasMore=false: err=%v page=%+v", err, empty)
	}
	zero := int64(0)
	after, err := f.repo.ListMessages(ctx, conv.ConversationID, nil, &zero, 50)
	if err != nil || after.RetainedFromSeq != 201 || !after.HasMore || len(after.Messages) != 50 || after.Messages[0].Seq != 201 || after.Messages[49].Seq != 250 {
		t.Fatalf("after=0 应自 retainedFromSeq 起返回: err=%v page=%+v", err, after)
	}
	afterTail := int64(1200)
	at, err := f.repo.ListMessages(ctx, conv.ConversationID, nil, &afterTail, 50)
	if err != nil || at.RetainedFromSeq != 201 || at.HasMore || len(at.Messages) != 0 || at.LastSeq != 1200 {
		t.Fatalf("after=lastSeq 应空页: err=%v page=%+v", err, at)
	}
	after1151 := int64(1151)
	ap, err := f.repo.ListMessages(ctx, conv.ConversationID, nil, &after1151, 50)
	if err != nil || len(ap.Messages) != 49 || ap.Messages[0].Seq != 1152 || ap.HasMore {
		t.Fatalf("after=1151 应到 lastSeq 且 hasMore=false: err=%v page=%+v", err, ap)
	}
}

func TestListMessagesNoCleanupRetainedFromSeqStartsAtOne(t *testing.T) {
	f := newConversationFixture(t)
	conv := f.createDMAgent()
	insertRetentionMessages(t, f, conv.ConversationID, []int64{f.now, f.now + 1, f.now + 2})
	page, err := f.repo.ListMessages(context.Background(), conv.ConversationID, nil, nil, 2)
	if err != nil {
		t.Fatal(err)
	}
	if page.RetainedFromSeq != 1 || !page.HasMore || len(page.Messages) != 2 || page.Messages[0].Seq != 2 || page.Messages[1].Seq != 3 {
		t.Fatalf("无清理时 retainedFromSeq 应=1 且 hasMore 行为不变: %+v", page)
	}
}

func TestRetentionReplyAttachmentDriveCascade(t *testing.T) {
	f := newConversationFixture(t)
	conv := f.createDMAgent()
	ctx := context.Background()
	insertRetentionMessages(t, f, conv.ConversationID, []int64{f.now, f.now + 1, f.now + 2})
	f.mustExec(`UPDATE messages SET reply_to_message_id=?, reply_to_seq=? WHERE conversation_id=? AND seq=2`,
		retentionMessageID(1), int64(1), conv.ConversationID)
	f.mustExec(`UPDATE messages SET reply_to_message_id=?, reply_to_seq=? WHERE conversation_id=? AND seq=3`,
		retentionMessageID(2), int64(2), conv.ConversationID)

	f1 := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	f2 := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	f3 := "cccccccccccccccccccccccccccccccc"
	driveID := "dddddddddddddddddddddddddddddddd"
	for _, row := range []struct {
		id  string
		ref int
	}{{f1, 1}, {f2, 1}, {f3, 2}} {
		f.mustExec(`INSERT INTO files (id, owner_account_id, name, size, mime, storage_area, ref_count, created_at)
			VALUES (?, 'acc0000000001', 'a.txt', 10, 'text/plain', 'permanent', ?, ?)`, row.id, row.ref, f.now)
	}
	f.mustExec(`INSERT INTO drive_files (id, account_id, folder_id, name, mime, size, uploader, uploader_role, created_at, updated_at)
		VALUES (?, 'acc0000000001', NULL, 'd.txt', 'text/plain', 5, 'acc0000000001', 'app', ?, ?)`, driveID, f.now, f.now)
	for _, row := range []struct {
		kind, file, msg string
		pos             int
	}{
		{"chat", f1, retentionMessageID(1), 0},
		{"chat", f3, retentionMessageID(1), 1},
		{"chat", f3, retentionMessageID(3), 0},
		{"chat", f2, retentionMessageID(2), 0},
		{"drive", driveID, retentionMessageID(1), 2},
	} {
		f.mustExec(`INSERT INTO message_attachments (kind, file_id, message_id, conversation_id, position) VALUES (?, ?, ?, ?, ?)`,
			row.kind, row.file, row.msg, conv.ConversationID, row.pos)
	}

	res, err := f.repo.TrimConversationForRetention(ctx, conv.ConversationID, retentionPolicy(2, 0, 500), f.now+1000)
	if err != nil {
		t.Fatalf("Trim: %v", err)
	}
	if res.DeletedMessages != 1 || res.ReplyRefsCleared != 1 || res.ChatFilesMarkedDeleted != 1 || len(res.ChatFileIDs) != 1 || res.ChatFileIDs[0] != f1 {
		t.Fatalf("trim stats 不符: %+v", res)
	}
	// 存活 seq2 的 reply 指向被删 seq1 → 两列 NULL；seq3→seq2 不变。
	var replyID sql.NullString
	var replySeq sql.NullInt64
	if err := f.db.sql.QueryRowContext(ctx, `SELECT reply_to_message_id, reply_to_seq FROM messages WHERE conversation_id=? AND seq=2`, conv.ConversationID).Scan(&replyID, &replySeq); err != nil {
		t.Fatal(err)
	}
	if replyID.Valid || replySeq.Valid {
		t.Fatalf("seq2 的 reply 应被置 NULL: %v/%v", replyID, replySeq)
	}
	if err := f.db.sql.QueryRowContext(ctx, `SELECT reply_to_message_id, reply_to_seq FROM messages WHERE conversation_id=? AND seq=3`, conv.ConversationID).Scan(&replyID, &replySeq); err != nil {
		t.Fatal(err)
	}
	if !replyID.Valid || replyID.String != retentionMessageID(2) || !replySeq.Valid || replySeq.Int64 != 2 {
		t.Fatalf("seq3 的 reply 到保留区应不变: %v/%v", replyID, replySeq)
	}
	// m1 的两个 chat 引用 + drive 引用级联消失；m3→f3 与 m2→f2 保留。
	if got := queryInt(t, f.db, `SELECT COUNT(*) FROM message_attachments WHERE message_id=?`, retentionMessageID(1)); got != 0 {
		t.Fatalf("被删消息的 message_attachments 应全级联: %d", got)
	}
	if got := queryInt(t, f.db, `SELECT COUNT(*) FROM message_attachments WHERE file_id=? AND kind='chat'`, f3); got != 1 {
		t.Fatalf("f3 的剩余引用应为1: %d", got)
	}
	// f1 无剩余引用 → deleted_at 置位、ref_count=0；f3 还有1个引用 → ref_count=1 且不删；f2 不动。
	var deleted1 sql.NullInt64
	_ = f.db.sql.QueryRowContext(ctx, `SELECT deleted_at FROM files WHERE id=?`, f1).Scan(&deleted1)
	if !deleted1.Valid || queryInt(t, f.db, `SELECT ref_count FROM files WHERE id=?`, f1) != 0 {
		t.Fatalf("f1 应标记删除且 ref_count=0: deleted=%v", deleted1)
	}
	if queryInt(t, f.db, `SELECT COUNT(*) FROM files WHERE id=? AND deleted_at IS NULL AND ref_count=1`, f3) != 1 {
		t.Fatalf("f3 仍有引用，不应标记删除且 ref_count 应=1")
	}
	if queryInt(t, f.db, `SELECT COUNT(*) FROM files WHERE id=? AND deleted_at IS NULL AND ref_count=1`, f2) != 1 {
		t.Fatalf("f2 不应受影响")
	}
	if got := queryInt(t, f.db, `SELECT COUNT(*) FROM drive_files WHERE id=?`, driveID); got != 1 {
		t.Fatalf("drive 文件本体应保留")
	}
	if got := queryInt(t, f.db, `SELECT COUNT(*) FROM message_attachments WHERE file_id=? AND kind='drive'`, driveID); got != 0 {
		t.Fatalf("drive 分享引用应随消息 cascade 消失")
	}
	if got := queryInt(t, f.db, `SELECT COUNT(*) FROM message_attachments WHERE conversation_id=?`, conv.ConversationID); got != 2 {
		t.Fatalf("剩余 message_attachments 应2条（f3→m3、f2→m2），实际 %d", got)
	}
}

func TestRetentionIdempotencyGuardAndCascade(t *testing.T) {
	f := newConversationFixture(t)
	conv := f.createDMAgent()
	ctx := context.Background()
	f.appendMessage(conv.ConversationID, "ret-idem-1", domain.KindAccount, "acc0000000001", "阿岚", "第一条", f.now)
	f.appendMessage(conv.ConversationID, "ret-idem-2", domain.KindAccount, "acc0000000001", "阿岚", "第二条", f.now+1)

	// 现在仍在幂等窗口内（expires_at=now+10min）：条数阈值1虽触发，也不能越过未过期 key 删消息。
	res, err := f.repo.TrimConversationForRetention(ctx, conv.ConversationID, retentionPolicy(1, 0, 500), f.now+1000)
	if err != nil {
		t.Fatalf("Trim within idempotency window: %v", err)
	}
	if res.DeletedMessages != 0 || res.FloorAfter != 0 {
		t.Fatalf("未过期 idempotency key 所在消息不得删除: %+v", res)
	}
	// 幂等窗口过期后可以删；对应过期 idempotency row 随 FK CASCADE。
	res, err = f.repo.TrimConversationForRetention(ctx, conv.ConversationID, retentionPolicy(1, 0, 500), f.now+1_000_000)
	if err != nil || res.DeletedMessages != 1 || res.FloorAfter != 1 {
		t.Fatalf("过期后 Trim: %+v err=%v", res, err)
	}
	if got := queryInt(t, f.db, `SELECT COUNT(*) FROM messages WHERE conversation_id=? AND seq=1`, conv.ConversationID); got != 0 {
		t.Fatalf("seq1 应被删")
	}
	if got := queryInt(t, f.db, `SELECT COUNT(*) FROM idempotency_keys WHERE conversation_id=? AND seq=1`, conv.ConversationID); got != 0 {
		t.Fatalf("seq1 的 idempotency key 应 cascade")
	}
	if got := queryInt(t, f.db, `SELECT COUNT(*) FROM idempotency_keys WHERE conversation_id=? AND seq=2`, conv.ConversationID); got != 1 {
		t.Fatalf("seq2 的 idempotency key 应保留")
	}
}

func TestRetentionConcurrentAppendAndTrim(t *testing.T) {
	f := newConversationFixture(t)
	conv := f.createDMAgent()
	ctx := context.Background()
	// 初始 20 条，全部用直接 INSERT（没有 idempotency 行），at 用 f.now 附近。
	ats := make([]int64, 20)
	for i := range ats {
		ats[i] = f.now + int64(i)
	}
	insertRetentionMessages(t, f, conv.ConversationID, ats)

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	start := make(chan struct{})
	// 8 个 goroutine 各 append 10 条。各自 clientMsgId 唯一。
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			<-start
			for i := 0; i < 10; i++ {
				_, err := f.repo.AppendMessage(ctx, domain.AppendMessageCommand{
					ConversationID: conv.ConversationID,
					ClientMsgID:    fmt.Sprintf("ret-conc-%d-%d", g, i),
					PrincipalKind:  domain.KindAccount,
					PrincipalID:    "acc0000000001",
					AccountID:      "acc0000000001",
					SenderKind:     domain.KindAccount,
					SenderID:       "acc0000000001",
					SenderName:     "阿岚",
					Text:           fmt.Sprintf("concurrent %d/%d", g, i),
					BodyHash:       domain.BodyHash(fmt.Sprintf("concurrent %d/%d", g, i), nil, nil, nil),
					Now:            f.now + 5000 + int64(g*10+i),
					ExpiresAt:      f.now + 5000 + int64(g*10+i) + 600_000,
				})
				if err != nil {
					errCh <- err
					return
				}
			}
		}(g)
	}
	// 同时进行 Trim（阈值30，最终应留最新30条；trim 时间晚于所有幂等窗口，避免 key 挡住）。
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 80; i++ {
			_, err := f.repo.TrimConversationForRetention(ctx, conv.ConversationID, retentionPolicy(30, 0, 500), f.now+10_000_000)
			if err != nil {
				errCh <- err
				return
			}
		}
	}()
	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("并发 append/trim error: %v", err)
	}
	// 并发结束后再 Trim 一次到最终边界（所有 key 已过期）。
	if _, err := f.repo.TrimConversationForRetention(ctx, conv.ConversationID, retentionPolicy(30, 0, 500), f.now+10_000_000); err != nil {
		t.Fatal(err)
	}
	count, minSeq, maxSeq, floor := retentionCounts(t, f, conv.ConversationID)
	lastSeq := queryInt(t, f.db, `SELECT last_seq FROM conversations WHERE id=?`, conv.ConversationID)
	if lastSeq != 100 || floor != 70 || count != 30 || minSeq != 71 || maxSeq != 100 {
		t.Fatalf("并发后应为连续尾部 71..100，得 last=%d floor=%d count=%d min=%d max=%d", lastSeq, floor, count, minSeq, maxSeq)
	}
	if queryInt(t, f.db, `SELECT COUNT(*) FROM messages WHERE conversation_id=? AND seq BETWEEN 1 AND 70`, conv.ConversationID) != 0 {
		t.Fatalf("旧前缀 1..70 应删完")
	}
}

func TestRetentionMigrationFromV6(t *testing.T) {
	f := newConversationFixture(t)
	conv := f.createDMAgent()
	ctx := context.Background()
	if got := queryInt(t, f.db, `SELECT COUNT(*) FROM pragma_table_info('conversations') WHERE name='messages_floor_seq'`); got != 1 {
		t.Fatalf("新库应有 messages_floor_seq 列，count=%d", got)
	}
	if _, err := f.db.sql.ExecContext(ctx, `ALTER TABLE conversations DROP COLUMN messages_floor_seq`); err != nil {
		t.Fatalf("模拟 v6（DROP COLUMN）: %v", err)
	}
	if _, err := f.db.sql.ExecContext(ctx, `ALTER TABLE group_settings DROP COLUMN agent_invite_enabled`); err != nil {
		t.Fatalf("模拟 v6（DROP group settings v8 column）: %v", err)
	}
	if _, err := f.db.sql.ExecContext(ctx, `DROP INDEX ux_files_owner_upload_id`); err != nil {
		t.Fatalf("模拟 v6（DROP upload_id index）: %v", err)
	}
	if _, err := f.db.sql.ExecContext(ctx, `ALTER TABLE files DROP COLUMN upload_fingerprint`); err != nil {
		t.Fatalf("模拟 v6（DROP upload_fingerprint）: %v", err)
	}
	if _, err := f.db.sql.ExecContext(ctx, `ALTER TABLE files DROP COLUMN upload_id`); err != nil {
		t.Fatalf("模拟 v6（DROP upload_id）: %v", err)
	}
	if _, err := f.db.sql.ExecContext(ctx, `DELETE FROM schema_migrations WHERE version IN (7, 8, 9)`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.sql.ExecContext(ctx, `PRAGMA user_version=6`); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Setup(ctx); err != nil {
		t.Fatalf("v6→v7 Setup: %v", err)
	}
	if got := queryInt(t, f.db, `SELECT COUNT(*) FROM pragma_table_info('conversations') WHERE name='messages_floor_seq'`); got != 1 {
		t.Fatalf("迁移后应有 messages_floor_seq 列")
	}
	if got := queryInt(t, f.db, `SELECT messages_floor_seq FROM conversations WHERE id=?`, conv.ConversationID); got != 0 {
		t.Fatalf("已有会话 messages_floor_seq 默认应为0: %d", got)
	}
	ver, err := f.db.SchemaVersion(ctx)
	if err != nil || ver != SchemaVersion {
		t.Fatalf("migration version=%d err=%v", ver, err)
	}
}
