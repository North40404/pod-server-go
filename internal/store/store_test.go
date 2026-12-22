// store 集成测试：临时目录建新库 → 迁移 → 断言 schema（27 表 / 51 索引）、种子、完整性；
// 再覆盖 accounts / devices / tokens / revs / id_sequences 基础读写、事务回滚与备份。
//
// 口径来源：登录系统 v0.4（schema v4）：accounts.recovery_pubkey、devices.fingerprint、
// device_roles、device_requests，删除 pairing_codes；27 张业务表 + 51 个显式索引，
// user_version=4；id_sequences 9 行（新增 device_request → dr{n}），
// revs('global') 与 schema_migrations(4,'schema-v4') 各 1 行。

package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const (
	// initMigrationStmtCount = 27 张 CREATE TABLE + 51 条 CREATE [UNIQUE] INDEX +
	// 3 条种子 INSERT + 1 条 PRAGMA user_version = 82（v4 新基线：
	// +device_roles/+device_requests，-pairing_codes）。
	initMigrationStmtCount = 82
	// schemaTableCount 是 schema v4 的口径（登录系统 v0.4 §9.2）；schemaIndexCount 含 v5 新增索引。
	schemaTableCount = 27
	schemaIndexCount = 54 // v5: idx_conversations_updated；v6: ux_harnesses_device_active；v9: ux_files_owner_upload_id
)

var (
	testPubkey1 = strings.Repeat("A", 43) // 合法 Ed25519 公钥长度/字符集（base64url）
	testPubkey2 = strings.Repeat("B", 43)
	// testRecoveryPubkey 是活动账号必填的恢复公钥（base64url 43；RFC 8032 公开向量）。
	testRecoveryPubkey1 = "11qYAYKxCrfVS_7TyWQHOg7hcvPapiMlrwIaaPcHURo"
	testRecoveryPubkey2 = "PUAXw-hDiVqStwqnTRt-vJyYLM8uxJaMwM1V8Sr0Zgw"
	testDigest1         = strings.Repeat("a", 64) // sha256 摘要：64 位小写 hex
	testDigest2         = strings.Repeat("b", 64)
	// testFingerprint 是 devices.fingerprint（SHA-256(raw32)[0:8] 的 16 位小写 hex）。
	testFingerprint1 = "0123456789abcdef"
	testFingerprint2 = "fedcba9876543210"
)

// strPtr 返回字符串指针（可空列/恢复公钥等赋值用）。
func strPtr(value string) *string { return &value }

// newTestDB 在 t.TempDir() 建库并完成迁移，测试结束关闭。
func newTestDB(t *testing.T) *DB {
	t.Helper()
	return openTestDB(t, t.TempDir())
}

// openTestDB 在指定目录建库/复用库并执行迁移。
func openTestDB(t *testing.T, dir string) *DB {
	t.Helper()
	ctx := context.Background()
	db, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Open(%q): %v", dir, err)
	}
	if err := db.Setup(ctx); err != nil {
		_ = db.Close()
		t.Fatalf("Setup(%q): %v", dir, err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return db
}

func queryInt(t *testing.T, db *DB, query string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := db.sql.QueryRowContext(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("查询 %q 失败: %v", query, err)
	}
	return n
}

func queryString(t *testing.T, db *DB, query string, args ...any) string {
	t.Helper()
	var s string
	if err := db.sql.QueryRowContext(context.Background(), query, args...).Scan(&s); err != nil {
		t.Fatalf("查询 %q 失败: %v", query, err)
	}
	return s
}

func countForeignKeys(t *testing.T, db *DB) int {
	t.Helper()
	rows, err := db.sql.QueryContext(context.Background(), "PRAGMA foreign_key_check")
	if err != nil {
		t.Fatalf("PRAGMA foreign_key_check: %v", err)
	}
	defer func() { _ = rows.Close() }()
	n := 0
	for rows.Next() {
		n++
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("PRAGMA foreign_key_check 遍历: %v", err)
	}
	return n
}

// TestSetupSchema 断言空库迁移到 schema v2：版本、表/索引数量、种子、完整性与外键。
func TestSetupSchema(t *testing.T) {
	ctx := context.Background()
	db := newTestDB(t)

	version, err := db.SchemaVersion(ctx)
	if err != nil {
		t.Fatalf("SchemaVersion: %v", err)
	}
	if version != SchemaVersion {
		t.Fatalf("user_version = %d，期望 %d", version, SchemaVersion)
	}
	if filepath.Base(db.Path()) != dbFileName {
		t.Fatalf("Path() = %q，期望文件名为 %q", db.Path(), dbFileName)
	}

	if got := queryInt(t, db, "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"); got != schemaTableCount {
		t.Errorf("业务表数量 = %d，期望 %d", got, schemaTableCount)
	}
	if got := queryInt(t, db, "SELECT count(*) FROM sqlite_master WHERE type = 'index' AND sql IS NOT NULL"); got != schemaIndexCount {
		t.Errorf("显式索引数量 = %d，期望 %d", got, schemaIndexCount)
	}

	// 种子数据（schema v4：号段 9 个、revs 全局单行、schema_migrations 一行；accountId 不发号）。
	if got := queryInt(t, db, "SELECT count(*) FROM id_sequences"); got != 9 {
		t.Errorf("id_sequences 行数 = %d，期望 9", got)
	}
	if got := queryInt(t, db, "SELECT count(*) FROM id_sequences WHERE name = 'account'"); got != 0 {
		t.Errorf("id_sequences 不应包含 account 号段，实际 %d 行", got)
	}
	if got := queryInt(t, db, "SELECT next_value FROM id_sequences WHERE name = 'group'"); got != 20000001 {
		t.Errorf("group 号段起点 = %d，期望 20000001", got)
	}
	if got := queryInt(t, db, "SELECT next_value FROM id_sequences WHERE name = 'device_request'"); got != 1 {
		t.Errorf("device_request 号段起点 = %d，期望 1", got)
	}
	if got := queryInt(t, db, "SELECT count(*) FROM revs WHERE name = 'global' AND value = 0"); got != 1 {
		t.Errorf("revs(global,0) 行数 = %d，期望 1", got)
	}
	if name := queryString(t, db, "SELECT name FROM schema_migrations WHERE version = 4"); name != "schema-v4" {
		t.Errorf("schema_migrations(version=4).name = %q，期望 schema-v4", name)
	}

	// v4 表集合：新增 device_roles/device_requests，删除 pairing_codes（登录系统 v0.4 §9.2）。
	if got := queryInt(t, db, "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'device_roles'"); got != 1 {
		t.Errorf("device_roles 表应为 v4 基线的一部分")
	}
	if got := queryInt(t, db, "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'device_requests'"); got != 1 {
		t.Errorf("device_requests 表应为 v4 基线的一部分")
	}
	if got := queryInt(t, db, "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'pairing_codes'"); got != 0 {
		t.Errorf("pairing_codes 表应已删除")
	}
	// accounts 不再有 recovery_hash/recovery_created_at 列（v4 换 recovery_pubkey）。
	if got := queryInt(t, db, "SELECT count(*) FROM pragma_table_info('accounts') WHERE name IN ('recovery_hash','recovery_created_at')"); got != 0 {
		t.Errorf("accounts 不应再有 recovery_hash/recovery_created_at 列")
	}
	if got := queryInt(t, db, "SELECT count(*) FROM pragma_table_info('accounts') WHERE name = 'recovery_pubkey'"); got != 1 {
		t.Errorf("accounts 必须有 recovery_pubkey 列")
	}
	if got := queryInt(t, db, "SELECT count(*) FROM pragma_table_info('devices') WHERE name = 'fingerprint'"); got != 1 {
		t.Errorf("devices 必须有 fingerprint 列")
	}
	// device_requests 不含 code 列（设备入网只凭设备指纹 + 批准签名）。
	if got := queryInt(t, db, "SELECT count(*) FROM pragma_table_info('device_requests') WHERE name = 'code'"); got != 0 {
		t.Errorf("device_requests 不应再有 code 列")
	}

	// 完整性 / 外键检查为空（S2 §13）。
	if got := queryString(t, db, "PRAGMA integrity_check"); got != "ok" {
		t.Errorf("integrity_check = %q，期望 ok", got)
	}
	if got := countForeignKeys(t, db); got != 0 {
		t.Errorf("foreign_key_check 违规行数 = %d，期望 0", got)
	}

	// Setup 幂等：重复调用不报错、不重复建表。
	if err := db.Setup(ctx); err != nil {
		t.Fatalf("第二次 Setup: %v", err)
	}
	if got := queryInt(t, db, "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"); got != schemaTableCount {
		t.Errorf("重复 Setup 后业务表数量 = %d，期望 %d", got, schemaTableCount)
	}
}

// TestSplitStatements 校验迁移切分器与内嵌脚本的语句数（防止纯注释分片被当语句执行）。
func TestSplitStatements(t *testing.T) {
	raw, err := migrationFS.ReadFile(initMigration.file)
	if err != nil {
		t.Fatalf("读取内嵌迁移 %s: %v", initMigration.file, err)
	}
	stmts := splitStatements(string(raw))
	if len(stmts) != initMigrationStmtCount {
		t.Fatalf("迁移语句数 = %d，期望 %d", len(stmts), initMigrationStmtCount)
	}
	for i, stmt := range stmts {
		if strings.TrimSpace(stmt) == "" {
			t.Fatalf("第 %d 条语句为空", i+1)
		}
	}
	if !strings.Contains(stmts[0], "CREATE TABLE id_sequences") {
		t.Errorf("首条语句不是 id_sequences 建表：%q", stmts[0][:min(len(stmts[0]), 80)])
	}
	if got := strings.TrimSpace(stmts[len(stmts)-1]); got != "PRAGMA user_version = 4" {
		t.Errorf("末条语句 = %q，期望 PRAGMA user_version = 4", got)
	}
}

// TestSetupVersionGuards 校验版本守卫：过新拒绝启动、v1/v2/v3 旧基线提示清库重建（S2 §8.1/§8.3）。
func TestSetupVersionGuards(t *testing.T) {
	ctx := context.Background()
	db := newTestDB(t)

	mustExec := func(query string) {
		t.Helper()
		if _, err := db.sql.ExecContext(ctx, query); err != nil {
			t.Fatalf("执行 %q: %v", query, err)
		}
	}

	mustExec(fmt.Sprintf("PRAGMA user_version = %d", SchemaVersion+1))
	if err := db.Setup(ctx); !errors.Is(err, ErrSchemaTooNew) {
		t.Errorf("user_version 过新时应返回 ErrSchemaTooNew，得到 %v", err)
	}

	for _, legacy := range []int{1, 2, 3} {
		mustExec(fmt.Sprintf("PRAGMA user_version = %d", legacy))
		if err := db.Setup(ctx); !errors.Is(err, ErrLegacySchema) {
			t.Errorf("user_version=%d 时应返回 ErrLegacySchema，得到 %v", legacy, err)
		}
	}

	mustExec(fmt.Sprintf("PRAGMA user_version = %d", SchemaVersion))
	if err := db.Setup(ctx); err != nil {
		t.Errorf("恢复当前版本后 Setup 应成功，得到 %v", err)
	}
}

// TestAccountsDevicesTokens 覆盖账号/设备/token 基础读写与库级约束（含外键与部分唯一索引）。
func TestAccountsDevicesTokens(t *testing.T) {
	ctx := context.Background()
	db := newTestDB(t)
	now := time.Now().UnixMilli()

	// 事务内创建账号 / 设备 / token（一个用例 = 一个事务；accountId 由 auth 层随机生成，store 不发号）。
	const accountID = "acc0000000001"
	if err := db.WithinTx(ctx, func(tx *Tx) error {
		if err := CreateAccount(ctx, tx, &Account{
			ID: accountID, Nickname: "Alice", RecoveryPubkey: strPtr(testRecoveryPubkey1), CreatedAt: now,
		}); err != nil {
			return err
		}
		did, err := NextID(ctx, tx, SeqDevice, now)
		if err != nil {
			return err
		}
		if err := CreateDevice(ctx, tx, &Device{
			ID: did, AccountID: accountID, Pubkey: testPubkey1, Fingerprint: testFingerprint1,
			Name: "desktop", CreatedAt: now,
		}); err != nil {
			return err
		}
		if err := AddDeviceRole(ctx, tx, did, TokenRoleApp, now); err != nil {
			return err
		}
		return InsertToken(ctx, tx, &Token{
			AccountID: accountID, DeviceID: did, Role: TokenRoleApp, Digest: testDigest1, CreatedAt: now,
		})
	}); err != nil {
		t.Fatalf("WithinTx 建账号/设备/token: %v", err)
	}

	acc, err := GetAccountByID(ctx, db, accountID)
	if err != nil {
		t.Fatalf("GetAccountByID: %v", err)
	}
	if acc.ID != accountID || acc.Nickname != "Alice" || acc.DeletedAt != nil || acc.PasswordHash != nil {
		t.Fatalf("账号字段不符：%+v", acc)
	}
	if acc.RecoveryPubkey == nil || *acc.RecoveryPubkey != testRecoveryPubkey1 {
		t.Fatalf("账号恢复公钥不符：%+v", acc)
	}

	dev, err := GetDevice(ctx, db, "acc0000000001", "d1")
	if err != nil {
		t.Fatalf("GetDevice: %v", err)
	}
	if dev.Pubkey != testPubkey1 || dev.Fingerprint != testFingerprint1 || dev.RevokedAt != nil {
		t.Fatalf("设备字段不符：%+v", dev)
	}
	if roles, err := ListDeviceRoles(ctx, db, "d1"); err != nil || len(roles) != 1 || roles[0] != TokenRoleApp {
		t.Fatalf("ListDeviceRoles = %v, %v；期望 [app]", roles, err)
	}
	if n, err := CountActiveDevices(ctx, db, "acc0000000001"); err != nil || n != 1 {
		t.Fatalf("CountActiveDevices = %d, %v；期望 1", n, err)
	}
	if err := TouchDeviceLastSeen(ctx, db, "acc0000000001", "d1", now+1000); err != nil {
		t.Fatalf("TouchDeviceLastSeen: %v", err)
	}
	if dev, err = GetDevice(ctx, db, "acc0000000001", "d1"); err != nil || dev.LastSeenAt == nil || *dev.LastSeenAt != now+1000 {
		t.Fatalf("last_seen_at 未更新：%+v, %v", dev, err)
	}

	tok, err := FindToken(ctx, db, testDigest1)
	if err != nil {
		t.Fatalf("FindToken: %v", err)
	}
	if tok.ID == 0 || tok.Role != TokenRoleApp || tok.RevokedAt != nil || tok.SupersededAt != nil {
		t.Fatalf("token 字段不符：%+v", tok)
	}

	// 同设备同 role 的第二条活动 token 被 ux_tokens_active 拒绝。
	if err := InsertToken(ctx, db, &Token{
		AccountID: "acc0000000001", DeviceID: "d1", Role: TokenRoleApp, Digest: testDigest2, CreatedAt: now,
	}); err == nil {
		t.Fatal("同设备同 role 第二条活动 token 应被唯一索引拒绝")
	}

	// 隐式轮换：先 supersede 旧 token，再插入新 token。
	if err := db.WithinTx(ctx, func(tx *Tx) error {
		if err := SupersedeActiveTokens(ctx, tx, "d1", TokenRoleApp, now+1); err != nil {
			return err
		}
		return InsertToken(ctx, tx, &Token{
			AccountID: "acc0000000001", DeviceID: "d1", Role: TokenRoleApp, Digest: testDigest2, CreatedAt: now + 1,
		})
	}); err != nil {
		t.Fatalf("轮换 token: %v", err)
	}
	if old, err := FindToken(ctx, db, testDigest1); err != nil || old.SupersededAt == nil {
		t.Fatalf("旧 token 应标记 superseded：%+v, %v", old, err)
	}

	// 吊销（幂等）与新 token 状态。
	if err := RevokeToken(ctx, db, testDigest2, now+2); err != nil {
		t.Fatalf("RevokeToken: %v", err)
	}
	if err := RevokeToken(ctx, db, testDigest2, now+3); err != nil {
		t.Fatalf("重复 RevokeToken 应幂等：%v", err)
	}
	if revoked, err := FindToken(ctx, db, testDigest2); err != nil || revoked.RevokedAt == nil {
		t.Fatalf("token 应已吊销：%+v, %v", revoked, err)
	}

	// 库级约束（schema v4 §9.2）：重复 accountId → ErrAccountConflict；非法格式（长度/字符集）被 CHECK 拒绝；
	// 活动账号必须有恢复公钥（v4 新增 CHECK）；设备必须有 16 位小写 hex 指纹。
	if err := CreateAccount(ctx, db, &Account{
		ID: accountID, Nickname: "重复 ID", RecoveryPubkey: strPtr(testRecoveryPubkey1), CreatedAt: now,
	}); !errors.Is(err, ErrAccountConflict) {
		t.Fatalf("重复 accountId 应返回 ErrAccountConflict，得到 %v", err)
	}
	for _, invalidID := range []string{"u1", "short", "ACC0000000001", "acc000000000i", "acc0000000000a"} {
		if err := CreateAccount(ctx, db, &Account{
			ID: invalidID, Nickname: "非法 ID", RecoveryPubkey: strPtr(testRecoveryPubkey2), CreatedAt: now,
		}); err == nil {
			t.Errorf("非法 accountId %q 应被 CHECK 拒绝", invalidID)
		}
	}
	if err := CreateAccount(ctx, db, &Account{ID: "acc0000000301", Nickname: "无恢复公钥", CreatedAt: now}); err == nil {
		t.Fatal("活动账号缺 recovery_pubkey 应被 CHECK 拒绝")
	}
	if err := CreateDevice(ctx, db, &Device{
		ID: "d8", AccountID: accountID, Pubkey: testPubkey2, Fingerprint: "NOT-A-FINGERPRINT",
		Name: "坏指纹", CreatedAt: now,
	}); err == nil {
		t.Fatal("非法 fingerprint 应被 CHECK 拒绝")
	}

	// 外键生效（证明 PRAGMA foreign_keys=ON）：给不存在的账号建设备应失败。
	if err := CreateDevice(ctx, db, &Device{
		ID: "d9", AccountID: "acc0000000404", Pubkey: testPubkey2, Fingerprint: testFingerprint2,
		Name: "ghost", CreatedAt: now,
	}); err == nil {
		t.Fatal("悬空 account_id 应被外键拒绝")
	}

	// 未知记录 → ErrNotFound。
	if _, err := GetAccountByID(ctx, db, "acc0000000099"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("未知账号应返回 ErrNotFound，得到 %v", err)
	}
	if _, err := FindToken(ctx, db, strings.Repeat("f", 64)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("未知 token 应返回 ErrNotFound，得到 %v", err)
	}
}

// TestWithinTxRollback 校验闭包返回错误时整体回滚、且错误原样透出。
func TestWithinTxRollback(t *testing.T) {
	ctx := context.Background()
	db := newTestDB(t)
	now := time.Now().UnixMilli()

	sentinel := errors.New("业务校验失败")
	const accountID = "acc0000000001"
	err := db.WithinTx(ctx, func(tx *Tx) error {
		if err := CreateAccount(ctx, tx, &Account{
			ID: accountID, Nickname: "Bob", RecoveryPubkey: strPtr(testRecoveryPubkey1), CreatedAt: now,
		}); err != nil {
			return err
		}
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("期望透出闭包错误，得到 %v", err)
	}
	if _, err := GetAccountByID(ctx, db, accountID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("回滚后账号不应存在，得到 %v", err)
	}
	// 设备号段回滚后仍从 1 开始（seq 不前进）。
	if err := db.WithinTx(ctx, func(tx *Tx) error {
		deviceID, err := NextID(ctx, tx, SeqDevice, now)
		if err != nil {
			return err
		}
		if deviceID != "d1" {
			return fmt.Errorf("回滚后首个设备 ID = %q，期望 d1", deviceID)
		}
		return nil
	}); err != nil {
		t.Fatalf("回滚后重新发号: %v", err)
	}
	if err := db.WithinTx(ctx, nil); err == nil {
		t.Fatal("nil 闭包应返回错误")
	}
}

// TestNextSeqAndRev 覆盖号段自增、ID 格式化与全局 rev bump/get。
func TestNextSeqAndRev(t *testing.T) {
	ctx := context.Background()
	db := newTestDB(t)
	now := time.Now().UnixMilli()

	var got []string
	err := db.WithinTx(ctx, func(tx *Tx) error {
		for i := 0; i < 2; i++ {
			id, err := NextID(ctx, tx, SeqDevice, now)
			if err != nil {
				return err
			}
			got = append(got, id)
		}
		requestID, err := NextID(ctx, tx, SeqDeviceRequest, now)
		if err != nil {
			return err
		}
		msgID, err := NextID(ctx, tx, SeqMessage, now)
		if err != nil {
			return err
		}
		groupID, err := NextID(ctx, tx, SeqGroup, now)
		if err != nil {
			return err
		}
		rev1, err := BumpRev(ctx, tx, now)
		if err != nil {
			return err
		}
		rev2, err := BumpRev(ctx, tx, now)
		if err != nil {
			return err
		}
		got = append(got, requestID, msgID, groupID, fmt.Sprint(rev1), fmt.Sprint(rev2))
		return nil
	})
	if err != nil {
		t.Fatalf("WithinTx: %v", err)
	}
	want := []string{"d1", "d2", "dr1", "m1", "g20000001", "1", "2"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("发号/rev 结果 = %v，期望 %v", got, want)
	}
	if rev, err := GetRev(ctx, db); err != nil || rev != 2 {
		t.Fatalf("GetRev = %d, %v；期望 2", rev, err)
	}

	// 未知号段：ErrNotFound；FormatID 未知号段返回空串。
	err = db.WithinTx(ctx, func(tx *Tx) error {
		_, err := NextSeq(ctx, tx, SeqKind("nope"), now)
		return err
	})
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("未知号段应返回 ErrNotFound，得到 %v", err)
	}
	if id := FormatID(SeqKind("nope"), 1); id != "" {
		t.Fatalf("未知号段 FormatID = %q，期望空串", id)
	}
}

// TestReopenKeepsData 校验关库后重开：迁移幂等、数据持久、WAL 正常。
func TestReopenKeepsData(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	now := time.Now().UnixMilli()

	db, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := db.Setup(ctx); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	if err := CreateAccount(ctx, db, &Account{
		ID: "acc0000000001", Nickname: "Carol", RecoveryPubkey: strPtr(testRecoveryPubkey1), CreatedAt: now,
	}); err != nil {
		t.Fatalf("CreateAccount: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	db2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("重开 Open: %v", err)
	}
	defer func() {
		if err := db2.Close(); err != nil {
			t.Errorf("第二次 Close: %v", err)
		}
	}()
	if err := db2.Setup(ctx); err != nil {
		t.Fatalf("重开 Setup（应幂等）: %v", err)
	}
	if _, err := GetAccountByID(ctx, db2, "acc0000000001"); err != nil {
		t.Fatalf("重开后账号丢失: %v", err)
	}
	if n := countForeignKeys(t, db2); n != 0 {
		t.Fatalf("重开后 foreign_key_check 违规 %d 行", n)
	}
}

// TestBackupTo 校验 VACUUM INTO 备份：文件存在且是可读的独立库；目标已存在时拒绝覆盖。
func TestBackupTo(t *testing.T) {
	if testing.Short() {
		t.Skip("testing.Short: 跳过 VACUUM INTO 备份用例（S2 §9）")
	}
	ctx := context.Background()
	db := newTestDB(t)
	now := time.Now().UnixMilli()
	if err := CreateAccount(ctx, db, &Account{
		ID: "acc0000000001", Nickname: "Dave", RecoveryPubkey: strPtr(testRecoveryPubkey1), CreatedAt: now,
	}); err != nil {
		t.Fatalf("CreateAccount: %v", err)
	}

	dst := filepath.Join(t.TempDir(), "backup", "pod-20261213T031500.sqlite")
	if err := db.BackupTo(ctx, dst); err != nil {
		t.Fatalf("BackupTo: %v", err)
	}
	fi, err := os.Stat(dst)
	if err != nil {
		t.Fatalf("备份文件不存在: %v", err)
	}
	if fi.Size() == 0 {
		t.Fatal("备份文件大小为 0")
	}
	if _, err := os.Stat(dst + ".tmp"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("临时备份文件应已清理，stat 结果 %v", err)
	}
	if err := db.BackupTo(ctx, dst); err == nil {
		t.Fatal("备份目标已存在时应拒绝覆盖")
	}

	// 备份是独立的完整库：能打开、integrity_check 通过、种子数据在。
	backup, err := sql.Open(driverName, "file:"+filepath.ToSlash(dst))
	if err != nil {
		t.Fatalf("打开备份: %v", err)
	}
	defer func() { _ = backup.Close() }()
	var check string
	if err := backup.QueryRowContext(ctx, "PRAGMA integrity_check").Scan(&check); err != nil {
		t.Fatalf("备份 integrity_check: %v", err)
	}
	if check != "ok" {
		t.Fatalf("备份 integrity_check = %q", check)
	}
	var version int
	if err := backup.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		t.Fatalf("备份 user_version: %v", err)
	}
	if version != SchemaVersion {
		t.Fatalf("备份 user_version = %d，期望 %d", version, SchemaVersion)
	}
	var accounts int
	if err := backup.QueryRowContext(ctx, "SELECT count(*) FROM accounts").Scan(&accounts); err != nil {
		t.Fatalf("备份查询账号: %v", err)
	}
	if accounts != 1 {
		t.Fatalf("备份账号数 = %d，期望 1", accounts)
	}
}

// TestDeviceRolesAndRequests 覆盖 v4 新增表：device_roles 多角色、device_requests pending 状态机
// 与 requestToken 摘要查询/轮换（登录系统 v0.4 §6/§9.2）。
func TestDeviceRolesAndRequests(t *testing.T) {
	ctx := context.Background()
	db := newTestDB(t)
	now := time.Now().UnixMilli()
	const accountID = "acc0000000001"
	recovery := testRecoveryPubkey1

	if err := db.WithinTx(ctx, func(tx *Tx) error {
		if err := CreateAccount(ctx, tx, &Account{
			ID: accountID, Nickname: "Eve", RecoveryPubkey: &recovery, CreatedAt: now,
		}); err != nil {
			return err
		}
		if err := CreateDevice(ctx, tx, &Device{
			ID: "d1", AccountID: accountID, Pubkey: testPubkey1, Fingerprint: testFingerprint1,
			Name: "desktop", CreatedAt: now,
		}); err != nil {
			return err
		}
		// 同一设备可同时拥有 app + harness 角色；重复授予幂等。
		for _, role := range []string{TokenRoleApp, TokenRoleHarness, TokenRoleApp} {
			if err := AddDeviceRole(ctx, tx, "d1", role, now); err != nil {
				return err
			}
		}
		requestID, err := NextID(ctx, tx, SeqDeviceRequest, now)
		if err != nil {
			return err
		}
		return CreateDeviceRequest(ctx, tx, &DeviceRequest{
			ID: requestID, AccountID: accountID, DeviceID: "d2",
			Pubkey: testPubkey2, Fingerprint: testFingerprint2, RolesJSON: `["app"]`,
			Name: "phone", State: "pending",
			RequestTokenHash: strings.Repeat("c", 64),
			CreatedAt:        now, ExpiresAt: now + 600_000,
		})
	}); err != nil {
		t.Fatalf("种子 device_roles/device_requests: %v", err)
	}

	roles, err := ListDeviceRoles(ctx, db, "d1")
	if err != nil || len(roles) != 2 || roles[0] != TokenRoleApp || roles[1] != TokenRoleHarness {
		t.Fatalf("ListDeviceRoles = %v, %v；期望 [app harness]", roles, err)
	}

	request, err := GetDeviceRequest(ctx, db, accountID, "dr1")
	if err != nil {
		t.Fatalf("GetDeviceRequest: %v", err)
	}
	if request.DeviceID != "d2" || request.State != "pending" || request.Fingerprint != testFingerprint2 ||
		request.RolesJSON != `["app"]` || request.ApprovedBy != nil || request.ResolvedAt != nil {
		t.Fatalf("pending 行字段不符：%+v", request)
	}
	if _, err := GetDeviceRequest(ctx, db, "acc0000000002", "dr1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("跨账号查 request 应 ErrNotFound，得到 %v", err)
	}
	if found, err := GetDeviceRequestByTokenHash(ctx, db, strings.Repeat("c", 64)); err != nil || found.ID != "dr1" {
		t.Fatalf("按 requestToken 摘要查询失败：%+v, %v", found, err)
	}
	if pending, err := ListPendingDeviceRequests(ctx, db, accountID); err != nil || len(pending) != 1 {
		t.Fatalf("ListPendingDeviceRequests = %d, %v；期望 1", len(pending), err)
	}
	if count, err := CountPendingDeviceRequests(ctx, db, accountID); err != nil || count != 1 {
		t.Fatalf("CountPendingDeviceRequests = %d, %v；期望 1", count, err)
	}

	// 幂等重取：轮换 requestToken 摘要（旧摘要立即失效）。
	if err := UpdateDeviceRequestToken(ctx, db, "dr1", strings.Repeat("d", 64)); err != nil {
		t.Fatalf("UpdateDeviceRequestToken: %v", err)
	}
	if _, err := GetDeviceRequestByTokenHash(ctx, db, strings.Repeat("c", 64)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("旧 requestToken 摘要应失效，得到 %v", err)
	}

	// 终态：approved 带 approved_by/resolved_at；终态不可再变（条件 UPDATE 返回 false）。
	approver := "d1"
	updated, err := ResolveDeviceRequest(ctx, db, "dr1", "approved", &approver, now+1)
	if err != nil || !updated {
		t.Fatalf("ResolveDeviceRequest(approved) = %v, %v", updated, err)
	}
	if again, err := ResolveDeviceRequest(ctx, db, "dr1", "rejected", &approver, now+2); err != nil || again {
		t.Fatalf("终态再处理应返回 false，得到 %v, %v", again, err)
	}
	resolved, err := GetDeviceRequest(ctx, db, accountID, "dr1")
	if err != nil || resolved.State != "approved" || resolved.ApprovedBy == nil || *resolved.ApprovedBy != "d1" ||
		resolved.ResolvedAt == nil || *resolved.ResolvedAt != now+1 {
		t.Fatalf("终态字段不符：%+v, %v", resolved, err)
	}
	if pending, err := ListPendingDeviceRequests(ctx, db, accountID); err != nil || len(pending) != 0 {
		t.Fatalf("终态后不再出现在 pending 列表：%d, %v", len(pending), err)
	}

	// 过期清扫只影响 pending 行。
	expiredNow := now + 600_000
	if err := CreateDeviceRequest(ctx, db, &DeviceRequest{
		ID: "dr2", AccountID: accountID, DeviceID: "d3",
		Pubkey: testPubkey1, Fingerprint: testFingerprint1, RolesJSON: `["harness"]`,
		Name: "bridge", State: "pending",
		RequestTokenHash: strings.Repeat("e", 64),
		CreatedAt:        now, ExpiresAt: expiredNow,
	}); err != nil {
		t.Fatalf("CreateDeviceRequest(dr2): %v", err)
	}
	if err := ExpirePendingDeviceRequests(ctx, db, expiredNow); err != nil {
		t.Fatalf("ExpirePendingDeviceRequests: %v", err)
	}
	if expired, err := GetDeviceRequest(ctx, db, accountID, "dr2"); err != nil || expired.State != "expired" {
		t.Fatalf("到期 pending 应置 expired：%+v, %v", expired, err)
	}
}

// TestOpenRejectsEmptyDataDir 校验 Open 的参数错误。
func TestOpenRejectsEmptyDataDir(t *testing.T) {
	if _, err := Open("  ", Options{}); err == nil {
		t.Fatal("空 dataDir 应返回错误")
	}
}
