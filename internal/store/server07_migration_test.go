package store

// SERVER-07：schema v6 的 ux_harnesses_device_active 部分唯一索引；v5 旧库（可能已有重复 active
// harness）升级时先保留每组最早一条、其余置 revoked_at（不硬删），再建唯一索引。

import (
	"context"
	"testing"
)

func TestHarnessActiveUniqueIndexMigrationFromV5(t *testing.T) {
	f := newConversationFixture(t)
	ctx := context.Background()
	const indexName = "ux_harnesses_device_active"

	// 当前新库应为 v6 且有索引。
	if got := queryInt(t, f.db, `SELECT count(*) FROM sqlite_master WHERE type='index' AND name='`+indexName+`'`); got != 1 {
		t.Fatalf("新库应有 %s，实际 %d", indexName, got)
	}
	if got := queryInt(t, f.db, `SELECT count(*) FROM schema_migrations WHERE version=6`); got != 1 {
		t.Fatalf("新库应有 schema_migrations(6)，实际 %d", got)
	}

	// 回到 v5：删 v6 索引/迁移记录与 v7 列，并把 h1 同设备的另外两条 active harness（旧 bug 遗留）写入。
	for _, stmt := range []string{
		"DROP INDEX " + indexName,
		"ALTER TABLE conversations DROP COLUMN messages_floor_seq",
		"ALTER TABLE group_settings DROP COLUMN agent_invite_enabled",
		"DROP INDEX ux_files_owner_upload_id",
		"ALTER TABLE files DROP COLUMN upload_fingerprint",
		"ALTER TABLE files DROP COLUMN upload_id",
		"DELETE FROM schema_migrations WHERE version IN (6, 7, 8, 9)",
		"PRAGMA user_version = 5",
	} {
		if _, err := f.db.sql.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	for i, id := range []string{"h9001", "h9002"} {
		if err := CreateHarness(ctx, f.db, &Harness{
			ID: id, AccountID: "acc0000000001", DeviceID: "d3", Type: "dsh",
			Name: "旧重复 harness", Version: "0.5.0", Capabilities: "{}", CreatedAt: f.now + int64(i+1),
		}); err != nil {
			t.Fatalf("seed duplicate harness %s: %v", id, err)
		}
	}
	if got := queryInt(t, f.db, `SELECT count(*) FROM harnesses WHERE account_id='acc0000000001' AND device_id='d3' AND revoked_at IS NULL`); got != 3 {
		t.Fatalf("前置：v5 应有 3 条同设备 active harness，实际 %d", got)
	}

	if err := f.db.Setup(ctx); err != nil {
		t.Fatalf("v5 → v6 Setup: %v", err)
	}
	version, err := f.db.SchemaVersion(ctx)
	if err != nil || version != SchemaVersion {
		t.Fatalf("迁移后 user_version=%d err=%v，期望 %d", version, err, SchemaVersion)
	}
	if got := queryInt(t, f.db, `SELECT count(*) FROM harnesses WHERE account_id='acc0000000001' AND device_id='d3' AND revoked_at IS NULL`); got != 1 {
		t.Fatalf("v5 重复 active harness 迁移后应只保留 1 条 active，实际 %d", got)
	}
	// 保留的是 created_at 最早（h1，seed 时 created_at = f.now）；其余 revoked（未硬删）。
	if got := queryInt(t, f.db, `SELECT count(*) FROM harnesses WHERE id='h1' AND revoked_at IS NULL`); got != 1 {
		t.Fatalf("应保留最早的 h1 为 active")
	}
	if got := queryInt(t, f.db, `SELECT count(*) FROM harnesses WHERE id IN ('h9001','h9002') AND revoked_at IS NOT NULL`); got != 2 {
		t.Fatalf("重复行应被置 revoked_at 保留（不硬删），实际 %d", got)
	}
	if got := queryInt(t, f.db, `SELECT count(*) FROM sqlite_master WHERE type='index' AND name='`+indexName+`'`); got != 1 {
		t.Fatalf("迁移后应补回 %s，实际 %d", indexName, got)
	}
	// 唯一索引生效：同设备再插一条 active 必须失败。
	dup := &Harness{ID: "h9003", AccountID: "acc0000000001", DeviceID: "d3", Type: "dsh",
		Name: "再插一条", Version: "0.5.0", Capabilities: "{}", CreatedAt: f.now + 10}
	if err := CreateHarness(ctx, f.db, dup); err == nil || !IsUniqueViolation(err) {
		t.Fatalf("v6 唯一索引应拒绝同设备第二条 active harness，err=%v", err)
	}
}
