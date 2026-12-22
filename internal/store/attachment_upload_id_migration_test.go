package store

import (
	"context"
	"strings"
	"testing"
)

// TestAttachmentUploadIDMigrationFromV8 覆盖 0006：files 增 upload_id/upload_fingerprint + 唯一索引，
// 旧文件行保留且两列 NULL（无 X-Upload-Id 的旧客户端行为不变）。
func TestAttachmentUploadIDMigrationFromV8(t *testing.T) {
	f := newConversationFixture(t)
	ctx := context.Background()
	fileID := strings.Repeat("a", 32)
	f.mustExec(`INSERT INTO files (id, owner_account_id, name, size, mime, storage_area, ref_count, created_at, expires_at)
VALUES (?, 'acc0000000001', 'legacy.txt', 5, 'text/plain', 'buffer', 0, ?, ?)`, fileID, f.now, f.now+60_000)
	for _, stmt := range []string{
		"DROP INDEX ux_files_owner_upload_id",
		"ALTER TABLE files DROP COLUMN upload_fingerprint",
		"ALTER TABLE files DROP COLUMN upload_id",
		"DELETE FROM schema_migrations WHERE version = 9",
		"PRAGMA user_version = 8",
	} {
		f.mustExec(stmt)
	}
	if err := f.db.Setup(ctx); err != nil {
		t.Fatalf("v8→v9 Setup: %v", err)
	}
	ver, err := f.db.SchemaVersion(ctx)
	if SchemaVersion != 9 {
		t.Fatalf("SchemaVersion=%d want9", SchemaVersion)
	}
	if err != nil || ver != SchemaVersion {
		t.Fatalf("migration version=%d schema=%d err=%v want9", ver, SchemaVersion, err)
	}
	if got := queryInt(t, f.db, "SELECT COUNT(*) FROM pragma_table_info('files') WHERE name='upload_id'"); got != 1 {
		t.Fatalf("迁移后缺 files.upload_id")
	}
	if got := queryInt(t, f.db, "SELECT COUNT(*) FROM pragma_table_info('files') WHERE name='upload_fingerprint'"); got != 1 {
		t.Fatalf("迁移后缺 files.upload_fingerprint")
	}
	if got := queryInt(t, f.db, "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='ux_files_owner_upload_id'"); got != 1 {
		t.Fatalf("迁移后缺 ux_files_owner_upload_id")
	}
	if got := queryInt(t, f.db, "SELECT COUNT(*) FROM files WHERE id=? AND upload_id IS NULL AND upload_fingerprint IS NULL", fileID); got != 1 {
		t.Fatalf("旧文件行应保留且 upload 列 NULL，实际 %d", got)
	}
}
