package api

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// 本文件是 task-60「附件清理 preview/cleanup」HTTP+真实 SQLite 测试的共享夹具；不写生产代码。
// 说明：100 条消息共享一个 file_id 是既有数据库可出现的形态（message_attachments 无 file 唯一约束），
// 但正常发送 API 禁止再次绑定已 attached 文件；为覆盖清理不碰引用表，测试用独立 sqlite 连接直接
// 种 99 条消息/引用（并同步把 ref_count 设 100 以保持「仍等于引用数」），然后走真实 HTTP cleanup。

// cleanupCreateConversation 用 app token 建 dm_agent 会话并返回 conversationId。
func cleanupCreateConversation(t *testing.T, env *uploadAPITestEnv, token string) string {
	t.Helper()
	rec := env.doJSON(t, http.MethodPost, "/conversations", map[string]any{"type": "dm_agent", "agentId": env.a1}, bearer(token))
	if rec.Code != http.StatusOK {
		t.Fatalf("清理测试建 dm_agent 失败: %d %s", rec.Code, rec.Body.String())
	}
	conv, _ := decodeMap(t, rec)["conversation"].(map[string]any)
	id, _ := conv["conversationId"].(string)
	if id == "" {
		t.Fatalf("清理测试 conversationId 缺失: %s", rec.Body.String())
	}
	return id
}

// cleanupUploadFile 上传一个附件并返回 fileId。
func cleanupUploadFile(t *testing.T, env *uploadAPITestEnv, token, name string, body []byte) string {
	t.Helper()
	rec := env.uploadTestAttachment(t, token, name, "", body)
	file, _ := uploadTestFile(t, rec)
	id, _ := file["id"].(string)
	if id == "" {
		t.Fatalf("清理测试上传未返回 file id: %s", rec.Body.String())
	}
	return id
}

// cleanupBindFile 以空 text + chat 引用发送一条消息（真实 domain/store 绑定 pending→attached）。
func cleanupBindFile(t *testing.T, env *uploadAPITestEnv, token, convID, clientMsgID, fileID string) map[string]any {
	t.Helper()
	rec := env.doJSON(t, http.MethodPost, "/conversations/"+convID+"/messages", map[string]any{
		"clientMsgId": clientMsgID, "text": "",
		"attachments": []any{map[string]any{"kind": "chat", "id": fileID}},
	}, bearer(token))
	if rec.Code != http.StatusOK {
		t.Fatalf("清理测试绑定消息失败: %d %s", rec.Code, rec.Body.String())
	}
	message, _ := decodeMap(t, rec)["message"].(map[string]any)
	return message
}

func cleanupUploadAndBind(t *testing.T, env *uploadAPITestEnv, token, convID, name, clientMsgID string, body []byte) string {
	t.Helper()
	id := cleanupUploadFile(t, env, token, name, body)
	cleanupBindFile(t, env, token, convID, clientMsgID, id)
	return id
}

// cleanupOpenRaw 在测试内开一条独立 sqlite 连接（同 WAL 库），仅用于 seed 共享引用与快照断言。
func cleanupOpenRaw(t *testing.T, env *uploadAPITestEnv) *sql.DB {
	t.Helper()
	dsn := "file:" + filepath.ToSlash(env.db.Path()) +
		"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"
	raw, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatalf("cleanup raw sql.Open: %v", err)
	}
	raw.SetMaxOpenConns(2)
	if err := raw.PingContext(context.Background()); err != nil {
		_ = raw.Close()
		t.Fatalf("cleanup raw sql ping: %v", err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	return raw
}

func cleanupExec(t *testing.T, raw *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := raw.ExecContext(context.Background(), query, args...); err != nil {
		t.Fatalf("cleanup raw exec 失败: %v query=%s", err, query)
	}
}

func cleanupScalarInt(t *testing.T, raw *sql.DB, query string, args ...any) int64 {
	t.Helper()
	var value int64
	if err := raw.QueryRowContext(context.Background(), query, args...).Scan(&value); err != nil {
		t.Fatalf("cleanup raw scalar 失败: %v query=%s", err, query)
	}
	return value
}

func cleanupSetCreatedAt(t *testing.T, raw *sql.DB, fileID string, createdAt int64) {
	t.Helper()
	cleanupExec(t, raw, `UPDATE files SET created_at = ? WHERE id = ?`, createdAt, fileID)
}

// cleanupPreviewHTTP 调 GET /attachments/cleanup-preview 并返回 200 的 JSON map。
func cleanupPreviewHTTP(t *testing.T, env *uploadAPITestEnv, token string) map[string]any {
	t.Helper()
	rec := env.doJSON(t, http.MethodGet, "/attachments/cleanup-preview", nil, bearer(token))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /attachments/cleanup-preview 应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	return decodeMap(t, rec)
}

// cleanupBucketValue 按 scope 从 preview payload 中取 fileCount/bytes，并校验 buckets 固定顺序。
func cleanupBucketValue(t *testing.T, payload map[string]any, scope string) (int64, int64) {
	t.Helper()
	buckets, _ := payload["buckets"].([]any)
	if len(buckets) != 3 {
		t.Fatalf("preview buckets 应固定 3 个，实际 %d: %v", len(buckets), payload["buckets"])
	}
	wantOrder := []string{"older_than_7d", "within_7d", "all"}
	for i, item := range buckets {
		bucket, _ := item.(map[string]any)
		if bucket["scope"] != wantOrder[i] {
			t.Fatalf("buckets[%d].scope=%v want %s", i, bucket["scope"], wantOrder[i])
		}
		if bucket["scope"] == scope {
			return int64(bucket["fileCount"].(float64)), int64(bucket["bytes"].(float64))
		}
	}
	t.Fatalf("preview 缺 scope=%s: %v", scope, payload["buckets"])
	return 0, 0
}

// cleanupDumpRows 把查询结果的每一行用 \x1f 拼成字符串（用于 messages/message_attachments 完整不变断言）。
func cleanupDumpRows(t *testing.T, raw *sql.DB, query string, args ...any) []string {
	t.Helper()
	rows, err := raw.QueryContext(context.Background(), query, args...)
	if err != nil {
		t.Fatalf("cleanup raw dump query: %v", err)
	}
	defer func() { _ = rows.Close() }()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatalf("cleanup raw dump columns: %v", err)
	}
	out := make([]string, 0, 8)
	for rows.Next() {
		values := make([]sql.RawBytes, len(columns))
		dest := make([]any, len(columns))
		for i := range values {
			dest[i] = &values[i]
		}
		if err := rows.Scan(dest...); err != nil {
			t.Fatalf("cleanup raw dump scan: %v", err)
		}
		parts := make([]string, len(columns))
		for i := range values {
			parts[i] = string(values[i])
		}
		out = append(out, strings.Join(parts, "\x1f"))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("cleanup raw dump rows: %v", err)
	}
	return out
}

// cleanupFileState 返回 files 行除 deleted_at 外的全部列（用于断言 cleanup 只改 deleted_at）。
func cleanupFileState(t *testing.T, raw *sql.DB, fileID string) string {
	t.Helper()
	rows := cleanupDumpRows(t, raw, `SELECT id, owner_account_id, name, size, mime, COALESCE(duration_ms,''), storage_area, ref_count, created_at, COALESCE(expires_at,''), COALESCE(upload_id,''), COALESCE(upload_fingerprint,'') FROM files WHERE id = ?`, fileID)
	if len(rows) != 1 {
		t.Fatalf("cleanup file state rows=%d want1 for %s", len(rows), fileID)
	}
	return rows[0]
}

func cleanupDeletedAtSet(t *testing.T, raw *sql.DB, fileID string) bool {
	t.Helper()
	return cleanupScalarInt(t, raw, `SELECT CASE WHEN deleted_at IS NULL THEN 0 ELSE 1 END FROM files WHERE id = ?`, fileID) == 1
}

// cleanupDownload 以给定 token 请求 GET /attachments/{id}。
func cleanupDownload(t *testing.T, env *uploadAPITestEnv, token, fileID string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodGet, "/attachments/"+fileID, nil)
	request.Header.Set("Authorization", "Bearer "+token)
	recorder := httptest.NewRecorder()
	env.handler.ServeHTTP(recorder, request)
	return recorder
}

// cleanupSeedExtraReferences 给一个已经通过真实发送绑定到消息的 file 追加 extra (99) 条共享引用：
// 追加 messages 行、message_attachments 行，并把 conversations.last_seq 与 files.ref_count 同步到 100。
func cleanupSeedExtraReferences(t *testing.T, raw *sql.DB, convID, fileID, firstMessageID string, firstSeq int64, extra int) {
	t.Helper()
	ctx := context.Background()
	var attachmentsJSON string
	if err := raw.QueryRowContext(ctx, `SELECT attachments_json FROM messages WHERE conversation_id = ? AND message_id = ?`, convID, firstMessageID).Scan(&attachmentsJSON); err != nil {
		t.Fatalf("cleanup seed 读首条 attachments_json: %v", err)
	}
	tx, err := raw.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("cleanup seed BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	at := time.Now().UnixMilli()
	for i := 1; i <= extra; i++ {
		seq := firstSeq + int64(i)
		messageID := fmt.Sprintf("m%d", 900000000000000000+int64(i))
		if _, err := tx.ExecContext(ctx, `INSERT INTO messages
(conversation_id, seq, message_id, sender_kind, sender_id, sender_name, text, at, attachments_json, mentions_json)
VALUES (?, ?, ?, 'agent', 'a1', '助手', '', ?, ?, '[]')`, convID, seq, messageID, at, attachmentsJSON); err != nil {
			t.Fatalf("cleanup seed 插入 message %d: %v", i, err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO message_attachments (kind, file_id, message_id, conversation_id, position)
VALUES ('chat', ?, ?, ?, 0)`, fileID, messageID, convID); err != nil {
			t.Fatalf("cleanup seed 插入 message_attachment %d: %v", i, err)
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE conversations SET last_seq = ?, last_message_at = ? WHERE id = ?`, firstSeq+int64(extra), at, convID); err != nil {
		t.Fatalf("cleanup seed 更新 conversation last_seq: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE files SET ref_count = ? WHERE id = ?`, int64(1+extra), fileID); err != nil {
		t.Fatalf("cleanup seed 更新 ref_count: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("cleanup seed Commit: %v", err)
	}
}

// cleanupMessagesDump / cleanupLinksDump 是 messages / message_attachments 完整行内容快照 SQL。
func cleanupMessagesDump(t *testing.T, raw *sql.DB) []string {
	t.Helper()
	return cleanupDumpRows(t, raw, `SELECT conversation_id, seq, message_id, sender_kind, sender_id, sender_name, text, at, attachments_json, COALESCE(mentions_json,''), COALESCE(reply_to_message_id,''), COALESCE(reply_to_seq,0) FROM messages ORDER BY conversation_id, seq`)
}

func cleanupLinksDump(t *testing.T, raw *sql.DB) []string {
	t.Helper()
	return cleanupDumpRows(t, raw, `SELECT kind, file_id, message_id, conversation_id, position FROM message_attachments ORDER BY conversation_id, message_id, position`)
}
