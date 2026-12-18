package store

// SERVER-04 的基准（不随 go test 自动运行，-bench 才跑；不启动服务器、不碰真实数据）。
// 数据集：1 个账号 / 1 台设备 / 120 个会话 / 每会话 400 条消息（约 1/2 未读，含 7 个 readSeq=0 的会话）。
// 对比（同机同数据集，20x）：
//   - 旧 ListConversations（关联 unread 子查询 + TEMP B-TREE）：3.14 ms/op、90,082 B/op、2,292 allocs/op
//   - 旧 /sync 走 ListConversations(limit=2000)：4.02 ms/op、547,888 B/op、5,296 allocs/op
//   - 新 ListConversations：1.53 ms/op、105,417 B/op、2,473 allocs/op
//   - 新 ListConversationsForSync：0.53 ms/op、397,310 B/op、2,361 allocs/op

import (
	"context"
	"fmt"
	"testing"
)

func server04OpenDB(tb testing.TB) *DB {
	tb.Helper()
	db, err := Open(tb.TempDir(), Options{})
	if err != nil {
		tb.Fatalf("Open: %v", err)
	}
	if err := db.Setup(context.Background()); err != nil {
		_ = db.Close()
		tb.Fatalf("Setup: %v", err)
	}
	tb.Cleanup(func() { _ = db.Close() })
	return db
}

func server04Seed(tb testing.TB, db *DB, convCount, msgsPerConv int) {
	tb.Helper()
	ctx := context.Background()
	now := int64(1_700_000_000_000)
	exec := func(q string, args ...any) {
		tb.Helper()
		if _, err := db.sql.ExecContext(ctx, q, args...); err != nil {
			tb.Fatalf("seed exec: %v\n%s", err, q)
		}
	}
	exec(`INSERT INTO accounts (id, nickname, avatar, recovery_pubkey, created_at) VALUES ('acc0000000001','阿岚','',?,?)`, testRecoveryPubkey1, now)
	exec(`INSERT INTO devices (id, account_id, pubkey, fingerprint, name, created_at) VALUES ('d1','acc0000000001',?,?,'桌面',?)`, testPubkey1, testFingerprint1, now)

	tx, err := db.sql.BeginTx(ctx, nil)
	if err != nil {
		tb.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	convStmt, err := tx.PrepareContext(ctx, `INSERT INTO conversations (id,type,dm_key,title,avatar,created_by,created_at,last_seq,last_message_at,deleted_at) VALUES (?, 'dm_agent', NULL, ?, '', ?, ?, ?, ?, NULL)`)
	if err != nil {
		tb.Fatalf("prepare conv: %v", err)
	}
	defer func() { _ = convStmt.Close() }()
	memberStmt, err := tx.PrepareContext(ctx, `INSERT INTO conversation_members (conversation_id,member_kind,member_id,role,joined_at) VALUES (?, 'account', ?, 'member', ?)`)
	if err != nil {
		tb.Fatalf("prepare member: %v", err)
	}
	defer func() { _ = memberStmt.Close() }()
	cursorStmt, err := tx.PrepareContext(ctx, `INSERT INTO cursors (account_id,device_id,conversation_id,seq,updated_at) VALUES ('acc0000000001','d1',?,?,?)`)
	if err != nil {
		tb.Fatalf("prepare cursor: %v", err)
	}
	defer func() { _ = cursorStmt.Close() }()
	msgStmt, err := tx.PrepareContext(ctx, `INSERT INTO messages (conversation_id,seq,message_id,sender_kind,sender_id,sender_name,text,at,attachments_json,mentions_json) VALUES (?,?,?,?,?,?,?,?, '[]', '[]')`)
	if err != nil {
		tb.Fatalf("prepare msg: %v", err)
	}
	defer func() { _ = msgStmt.Close() }()
	for i := 1; i <= convCount; i++ {
		cid := fmt.Sprintf("c%d", i)
		updated := now + int64(i)*1000
		if _, err := convStmt.ExecContext(ctx, cid, fmt.Sprintf("对话 %d", i), "acc0000000001", now, msgsPerConv, updated); err != nil {
			tb.Fatalf("insert conv %d: %v", i, err)
		}
		if _, err := memberStmt.ExecContext(ctx, cid, "acc0000000001", now); err != nil {
			tb.Fatalf("insert member %d: %v", i, err)
		}
		readSeq := msgsPerConv / 2
		if i%7 == 0 {
			readSeq = 0
		}
		if _, err := cursorStmt.ExecContext(ctx, cid, readSeq, now); err != nil {
			tb.Fatalf("insert cursor %d: %v", i, err)
		}
		for seq := 1; seq <= msgsPerConv; seq++ {
			kind, sid := "agent", "a1"
			if seq%5 == 0 {
				kind, sid = "account", "acc0000000001"
			} else if seq%17 == 0 {
				kind, sid = "system", ""
			}
			if _, err := msgStmt.ExecContext(ctx, cid, seq, fmt.Sprintf("m%d", i*100000+seq), kind, sid, "sender", "hello", now+int64(seq)); err != nil {
				tb.Fatalf("insert msg %s/%d: %v", cid, seq, err)
			}
		}
	}
	if err := tx.Commit(); err != nil {
		tb.Fatalf("commit seed: %v", err)
	}
}

func BenchmarkServer04ListConversations50(b *testing.B) {
	db := server04OpenDB(b)
	server04Seed(b, db, 120, 400)
	repo := NewRepo(db)
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		page, _, err := repo.ListConversations(ctx, "acc0000000001", "d1", nil, 50)
		if err != nil || len(page) != 50 {
			b.Fatalf("ListConversations: len=%d err=%v", len(page), err)
		}
	}
}

func BenchmarkServer04SyncConversations2000(b *testing.B) {
	db := server04OpenDB(b)
	server04Seed(b, db, 120, 400)
	repo := NewRepo(db)
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		page, _, err := repo.ListConversationsForSync(ctx, "acc0000000001", 2000)
		if err != nil || len(page) != 120 {
			b.Fatalf("ListConversationsForSync: len=%d err=%v", len(page), err)
		}
	}
}
