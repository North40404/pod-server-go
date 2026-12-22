package store

// SERVER-04：schema v5 只新增 idx_conversations_updated 表达式索引；旧 v4 库可增量迁移，新库直接到 v5。

import (
	"context"
	"strings"
	"testing"
)

func TestConversationActivityIndexMigrationFromV4(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	const indexName = "idx_conversations_updated"
	if got := queryInt(t, db, `SELECT count(*) FROM sqlite_master WHERE type='index' AND name='`+indexName+`'`); got != 1 {
		t.Fatalf("新库应有 %s 索引，实际 count=%d", indexName, got)
	}
	if got := queryInt(t, db, `SELECT count(*) FROM schema_migrations WHERE version=5`); got != 1 {
		t.Fatalf("新库应有 schema_migrations(version=5) 一行，实际 %d", got)
	}

	// 模拟旧 v4 库：没有 v5/v6 的索引、v7 的列与迁移记录，user_version=4。Setup 应依次补 0002、0003、0004 升到当前版本。
	for _, stmt := range []string{
		"DROP INDEX " + indexName,
		"DROP INDEX ux_harnesses_device_active",
		"ALTER TABLE conversations DROP COLUMN messages_floor_seq",
		"ALTER TABLE group_settings DROP COLUMN agent_invite_enabled",
		"DROP INDEX ux_files_owner_upload_id",
		"ALTER TABLE files DROP COLUMN upload_fingerprint",
		"ALTER TABLE files DROP COLUMN upload_id",
		"DELETE FROM schema_migrations WHERE version IN (5, 6, 7, 8, 9)",
		"PRAGMA user_version = 4",
	} {
		if _, err := db.sql.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	if err := db.Setup(ctx); err != nil {
		t.Fatalf("v4 → v5 Setup: %v", err)
	}
	version, err := db.SchemaVersion(ctx)
	if err != nil || version != SchemaVersion {
		t.Fatalf("迁移后 user_version=%d err=%v，期望 %d", version, err, SchemaVersion)
	}
	if got := queryInt(t, db, `SELECT count(*) FROM sqlite_master WHERE type='index' AND name='`+indexName+`'`); got != 1 {
		t.Fatalf("v4 → v5 后应补上 %s，实际 count=%d", indexName, got)
	}
	if got := queryInt(t, db, `SELECT count(*) FROM schema_migrations WHERE version=5`); got != 1 {
		t.Fatalf("v4 → v5 后应有 schema_migrations(version=5) 一行，实际 %d", got)
	}
	if got := queryInt(t, db, `SELECT count(*) FROM sqlite_master WHERE type='index' AND name='ux_harnesses_device_active'`); got != 1 {
		t.Fatalf("v4 → v6 迁移后应补上 ux_harnesses_device_active，实际 count=%d", got)
	}
	// 再次 Setup 幂等。
	if err := db.Setup(ctx); err != nil {
		t.Fatalf("迁移后重复 Setup: %v", err)
	}

	// 索引必须能被 ORDER BY 使用（无 TEMP B-TREE）。
	rows, err := db.sql.QueryContext(ctx,
		`EXPLAIN QUERY PLAN SELECT id FROM conversations WHERE deleted_at IS NULL ORDER BY CASE WHEN last_message_at IS NULL OR last_message_at < created_at THEN created_at ELSE last_message_at END DESC, id ASC LIMIT 50`)
	if err != nil {
		t.Fatalf("EXPLAIN: %v", err)
	}
	defer rows.Close()
	var plan strings.Builder
	for rows.Next() {
		var id, parent, notused int
		var detail string
		if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
			t.Fatal(err)
		}
		plan.WriteString(detail + "\n")
	}
	if !strings.Contains(plan.String(), indexName) {
		t.Fatalf("ORDER BY 表达式未使用 %s:\n%s", indexName, plan.String())
	}
	if strings.Contains(plan.String(), "TEMP B-TREE") {
		t.Fatalf("ORDER BY 仍走 TEMP B-TREE:\n%s", plan.String())
	}
}
