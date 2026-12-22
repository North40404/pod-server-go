// Package store 是 pod-server-go 的持久层：SQLite 连接与 PRAGMA、schema 迁移、事务边界与基础查询。
//
// # 边界（S1 §6.2）
//
//   - store 是唯一出现 SQL 与 database/sql / SQLite 驱动（modernc.org/sqlite）的位置；
//     domain 不直接 import database/sql，只依赖自己定义的 repository 接口，由 store 实现。
//   - store 不做业务规则判断（ACL / 配额 / 状态机归 domain）：只负责把领域对象读写进 schema v3；
//     调用方保证已通过权限校验，或使用本身就是「按账号/会话范围」的查询形状。
//   - 事务由调用方（domain 用例）发起：一个用例 = 一次 WithinTx；事务内不做网络 IO、blob 落盘
//     与 SSE 推送（S2 §3.3）。
//
// # 版本与迁移
//
// schema 的权威版本是 PRAGMA user_version（当前 4，见 SchemaVersion）；迁移脚本内嵌在 migrations/
// 目录（schema v4 新基线：恢复公钥、fingerprint、device_roles、device_requests）。
// v1/v2/v3 旧库**不迁移、不兼容**：读到低版本一律拒绝启动并提示清库重建。
// 迁移由 Setup 按版本执行：空库建 v4；高版本拒绝启动（S2 §8，前向-only）。
//
// # 与 Batch 2（auth / domain）的衔接
//
// 本包提供 Batch 2 直接复用的类型：DB / Tx（事务句柄）、Querier（查询函数的最小 SQL 面）、
// Options（连接参数）以及 Account / Device / Token / SeqKind 等领域读写载体。按 S1 §7 的
// repository 分离，domain 侧定义自己的 repository 接口与 Transactor（回调接收 domain 的 Repos），
// store 实现时用 WithinTx + *Tx 适配（store → domain 是唯一允许的反方向依赖，S1 §6.1）；
// domain 不 import database/sql，也不自己拼 SQL。
//
// # 典型用法
//
//	db, err := store.Open(dataDir, store.Options{})
//	if err != nil {
//		return err
//	}
//	defer db.Close()
//	if err := db.Setup(ctx); err != nil { // 空库建 v4；已是最新版本则无操作
//		return err
//	}
//	err = db.WithinTx(ctx, func(tx *store.Tx) error { // 一个用例 = 一个写事务
//		accountID, err := auth.GenerateAccountID(rand.Reader) // accountId 由 CSPRNG 生成（不在 store 发号）
//		if err != nil {
//			return err
//		}
//		return store.CreateAccount(ctx, tx, &store.Account{
//			ID: accountID, Nickname: "Pod 用户", CreatedAt: nowMS,
//		})
//	})
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	_ "modernc.org/sqlite" // 注册 "sqlite" 驱动（纯 Go，CGO_ENABLED=0，S1 §3.3）
)

const (
	// SchemaVersion 是当前二进制支持并产出的 schema 版本（PRAGMA user_version，S2 §8.1）。
	// v4 = 登录系统 v0.4 新基线（恢复公钥/fingerprint/device_roles/device_requests；删 pairing_codes）。
	// v5 = 仅新增 SERVER-04 的 idx_conversations_updated 表达式索引（无表/字段/协议变化）。
	// v6 = SERVER-07：新增 ux_harnesses_device_active 部分唯一索引（未吊销 harness 每设备一条）。
	// v7 = 消息保留清理：conversations.messages_floor_seq（最旧已清理前缀上界，默认 0）。
	// v8 = 群聊一期：group_settings.agent_invite_enabled；max_members 改为 account+agent 总数口径。
	// v9 = 附件上传幂等：files.upload_id / upload_fingerprint + (owner_account_id, upload_id) 唯一索引。
	SchemaVersion = 9

	// dbFileName 是 dataDir 下的主库文件名（S2 §1/§9：单库单文件 pod-server.sqlite）。
	dbFileName = "pod-server.sqlite"
	// driverName 是 modernc.org/sqlite 注册的驱动名。
	driverName = "sqlite"
)

const (
	// defaultBusyTimeout 是写锁竞争的最长等待（S2 §3.1：busy_timeout 5000ms）。
	defaultBusyTimeout = 5 * time.Second
	// defaultMaxOpenConns / defaultMaxIdleConns 是连接池大小（S2 §3.2：8/8）。
	defaultMaxOpenConns = 8
	defaultMaxIdleConns = 8
	// openTimeout 是启动期 Ping / PRAGMA 校验的超时预算。
	openTimeout = 10 * time.Second
	// closeTimeout 是 Close 时 PRAGMA optimize / checkpoint 的超时预算。
	closeTimeout = 10 * time.Second
)

var (
	// ErrNotFound 表示按唯一键查询未命中（domain 据此映射 404）。
	ErrNotFound = errors.New("store: 记录不存在")
	// ErrSchemaTooNew 表示库的 user_version 高于二进制支持的版本：拒绝启动，防降级写坏库（S2 §8.1）。
	ErrSchemaTooNew = errors.New("store: 数据库 schema 版本高于当前二进制支持的版本")
	// ErrLegacySchema 表示库是旧基线（v1/v2/v3）：登录系统 v0.4 不迁移、不兼容，必须清库重建。
	ErrLegacySchema = errors.New("store: 检测到旧基线数据库（schema v1/v2/v3），需停服清库重建为 v4")
	// ErrAccountConflict 表示 accounts.id 唯一约束冲突（accountId 生成重试的判定依据）。
	ErrAccountConflict = errors.New("store: 账号 ID 已存在")
)

// Options 是 Open 的连接参数；零值即 S2 §3.1/§3.2 的默认值，生产与测试都推荐零值。
type Options struct {
	// BusyTimeout 是写锁竞争的最长等待，默认 5s（S2 §3.1，busy_timeout）。
	BusyTimeout time.Duration
	// MaxOpenConns 是连接池上限，默认 8（WAL 下允许「1 写 + 多读」并发，S2 §3.2）。
	MaxOpenConns int
	// MaxIdleConns 是空闲连接上限，默认 8（S2 §3.2）。
	MaxIdleConns int
}

// withDefaults 补齐零值字段，并把 idle 上限夹到 open 上限以内。
func (o Options) withDefaults() Options {
	if o.BusyTimeout <= 0 {
		o.BusyTimeout = defaultBusyTimeout
	}
	if o.MaxOpenConns <= 0 {
		o.MaxOpenConns = defaultMaxOpenConns
	}
	if o.MaxIdleConns <= 0 {
		o.MaxIdleConns = defaultMaxIdleConns
	}
	if o.MaxIdleConns > o.MaxOpenConns {
		o.MaxIdleConns = o.MaxOpenConns
	}
	return o
}

// DB 是 SQLite 主库连接池句柄，并发安全，供整个进程共享（单实例约束，S1-C3）。
type DB struct {
	sql  *sql.DB
	path string
	opts Options
	// metrics 是写事务等待/busy 计数（见 metrics.go）；原子负增，Metrics() 读取快照。
	metrics txMetrics
}

// Open 打开（或创建）dataDir 下的 SQLite 主库，并按 S2 §3.1/§3.2 设置连接级 PRAGMA：
//
//	busy_timeout(5000) / journal_mode(WAL) / synchronous(NORMAL) / foreign_keys(1)
//	+ temp_store(MEMORY) / cache_size(-32768)
//
// 返回的 DB 尚未建表：调用方必须紧接着调用 Setup 完成迁移。Open 负建立连接池，不启动后台任务。
func Open(dataDir string, opts Options) (*DB, error) {
	if strings.TrimSpace(dataDir) == "" {
		return nil, errors.New("store: dataDir 不能为空")
	}
	opts = opts.withDefaults()
	dataDir = filepath.Clean(dataDir)
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("store: 创建数据目录 %s: %w", dataDir, err)
	}
	path := filepath.Join(dataDir, dbFileName)
	sqlDB, err := sql.Open(driverName, buildDSN(path, opts))
	if err != nil {
		return nil, fmt.Errorf("store: 打开 SQLite %s: %w", path, err)
	}
	sqlDB.SetMaxOpenConns(opts.MaxOpenConns)
	sqlDB.SetMaxIdleConns(opts.MaxIdleConns)
	sqlDB.SetConnMaxLifetime(0) // 连接长期复用（S2 §3.2）

	db := &DB{sql: sqlDB, path: path, opts: opts}
	ctx, cancel := context.WithTimeout(context.Background(), openTimeout)
	defer cancel()
	if err := sqlDB.PingContext(ctx); err != nil {
		_ = sqlDB.Close()
		return nil, fmt.Errorf("store: 连接 SQLite %s: %w", path, err)
	}
	if err := db.verifyPragmas(ctx); err != nil {
		_ = sqlDB.Close()
		return nil, err
	}
	return db, nil
}

// buildDSN 构造 modernc.org/sqlite 的 DSN（S2 §3.2）：file:<path>?_pragma=...（可重复）。
// 路径转正斜杠，避免 Windows 反斜杠在 URI 中的转义歧义；P1 用最小用例验证该 DSN 行为
// （S2 §13/§12-2 的遗留待验项）。若驱动版本不支持 _pragma，Open 会在 verifyPragmas 显式失败。
func buildDSN(path string, opts Options) string {
	busyMS := strconv.FormatInt(int64(opts.BusyTimeout/time.Millisecond), 10)
	return "file:" + filepath.ToSlash(path) +
		"?_pragma=busy_timeout(" + busyMS + ")" +
		"&_pragma=journal_mode(WAL)" +
		"&_pragma=synchronous(NORMAL)" +
		"&_pragma=foreign_keys(1)" +
		"&_pragma=temp_store(MEMORY)" +
		"&_pragma=cache_size(-32768)"
}

// verifyPragmas 回读连接级 PRAGMA，确认 DSN 的 _pragma 确实生效（S2 §3.2 的 P1 验证项）。
// 不静默降级：foreign_keys 未开会让 schema 的外键/唯一约束兜底失效，必须启动即失败。
func (db *DB) verifyPragmas(ctx context.Context) error {
	want := []struct{ pragma, value string }{
		{"foreign_keys", "1"},
		{"journal_mode", "wal"},
		{"synchronous", "1"}, // NORMAL = 1
		{"busy_timeout", strconv.FormatInt(int64(db.opts.BusyTimeout/time.Millisecond), 10)},
	}
	for _, c := range want {
		var got string
		if err := db.sql.QueryRowContext(ctx, "PRAGMA "+c.pragma).Scan(&got); err != nil {
			return fmt.Errorf("store: 读取 PRAGMA %s: %w", c.pragma, err)
		}
		if !strings.EqualFold(got, c.value) {
			return fmt.Errorf(
				"store: PRAGMA %s=%q（期望 %q）未生效；请确认 modernc.org/sqlite 支持 DSN _pragma，否则按 S2 §3.2 改用 driver.Connector 包装，在每个新连接上执行 PRAGMA",
				c.pragma, got, c.value)
		}
	}
	return nil
}

// Path 返回主库文件路径（供日志、备份、健康检查使用）。
func (db *DB) Path() string { return db.path }

// Ping 探活连接池（/healthz 可选使用，S1 §9）。
func (db *DB) Ping(ctx context.Context) error { return db.sql.PingContext(ctx) }

// PoolStats 返回 database/sql 连接池只读统计快照（本地排障 /debug/dbpool 用；不改变池行为）。
func (db *DB) PoolStats() sql.DBStats { return db.sql.Stats() }

// SchemaVersion 读取权威版本号 PRAGMA user_version（S2 §8.1）。
func (db *DB) SchemaVersion(ctx context.Context) (int, error) {
	var version int
	if err := db.sql.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return 0, fmt.Errorf("store: 读取 PRAGMA user_version: %w", err)
	}
	return version, nil
}

// Setup 按 PRAGMA user_version 执行迁移（S2 §8），可重复调用（幂等）：
//
//	0 = 空库        → 执行内嵌 0001_init.sql 建 schema v4，再执行增量迁移到 SchemaVersion
//	1/2/3 = 旧基线  → 返回 ErrLegacySchema：v4 不迁移旧库，停服清库重建
//	4 = 旧 v4 库   → 增量迁移到 SchemaVersion（仅 0002 索引）
//	当前版本        → 无操作
//	>当前版本       → 返回 ErrSchemaTooNew，拒绝启动（防降级写坏库）
func (db *DB) Setup(ctx context.Context) error {
	current, err := db.SchemaVersion(ctx)
	if err != nil {
		return err
	}
	switch {
	case current > SchemaVersion:
		return fmt.Errorf("%w：库中 user_version=%d，二进制支持 ≤%d；请恢复匹配备份或换匹配二进制（S2 §8.1）",
			ErrSchemaTooNew, current, SchemaVersion)
	case current == SchemaVersion:
		return nil
	case current >= 1 && current < initMigration.target:
		return fmt.Errorf("%w：库中 user_version=%d；v4 新基线不迁移旧库，请停服删除 dataDir 内 %s（含 -wal/-shm）"+
			"并作废旧备份后重启",
			ErrLegacySchema, current, db.path)
	case current == 0:
		if err := db.applyInitMigration(ctx); err != nil {
			return err
		}
		current = initMigration.target
	}
	if current < initMigration.target {
		return fmt.Errorf("store: 未知 user_version=%d（二进制支持 ≤%d）", current, SchemaVersion)
	}
	return db.applyPendingMigrations(ctx, current)
}

// Optimize 执行 PRAGMA optimize（S2 §10.3：启动/关闭各一次，维护统计信息）。
func (db *DB) Optimize(ctx context.Context) error {
	return db.drainRows(ctx, "PRAGMA optimize")
}

// Close 在关闭连接池前做 PRAGMA optimize 与 WAL checkpoint(TRUNCATE)，供优雅退出路径调用
// （S1 §3.7、S2 §10.3）。可重复调用；失败负回传 Close 自身的错误（维护性语句错误忽略）。
func (db *DB) Close() error {
	if db == nil || db.sql == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
	defer cancel()
	_ = db.drainRows(ctx, "PRAGMA optimize")                 // 统计信息维护
	_ = db.drainRows(ctx, "PRAGMA wal_checkpoint(TRUNCATE)") // 回收 -wal 文件空间
	return db.sql.Close()
}

// drainRows 执行会/不会返回行的 PRAGMA（optimize、wal_checkpoint）并丢弃结果行。
func (db *DB) drainRows(ctx context.Context, query string) error {
	rows, err := db.sql.QueryContext(ctx, query)
	if err != nil {
		return fmt.Errorf("store: %s: %w", query, err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
	}
	return rows.Err()
}

// Querier 是 *DB 与 *Tx 共享的最小 SQL 访问面：查询函数接收它，从而既能在自动提交下复用，
// 也能在 WithinTx 事务内复用。方法不导出（sealed interface）——包外负能传 *DB / *Tx，
// 不能自行实现，避免 SQL 泄漏到 domain（S1 §6.2「store 是唯一出现 SQL 的位置」）。
type Querier interface {
	execContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	queryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	queryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func (db *DB) execContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return db.sql.ExecContext(ctx, query, args...)
}

func (db *DB) queryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return db.sql.QueryContext(ctx, query, args...)
}

func (db *DB) queryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return db.sql.QueryRowContext(ctx, query, args...)
}

// Tx 是一笔显式 BEGIN IMMEDIATE 写事务的句柄，负由 WithinTx 创建；事务内所有读写都走它，
// 保证「一个用例 = 一个事务」（S2 §3.3）。
type Tx struct {
	conn *sql.Conn
}

func (tx *Tx) execContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return tx.conn.ExecContext(ctx, query, args...)
}

func (tx *Tx) queryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return tx.conn.QueryContext(ctx, query, args...)
}

func (tx *Tx) queryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return tx.conn.QueryRowContext(ctx, query, args...)
}

// WithinTx 在固定连接上显式开启 BEGIN IMMEDIATE 写事务并执行 fn（S2 §3.3）：
//
//   - 用固定连接（db.Conn）而非连接池，保证 BEGIN / 语句 / COMMIT-ROLLBACK 在同一连接；
//   - BEGIN IMMEDIATE 立即拿写锁，避免 deferred 事务「先读后写」升级锁时的 SQLITE_BUSY_SNAPSHOT；
//   - fn 返回 error 或 panic 时 ROLLBACK（panic 继续向上抛）；COMMIT 失败也回滚；
//   - 禁止嵌套调用 WithinTx（会申请第二个写连接而自锁）：事务内负复用传入的 tx；
//   - fn 内负做 DB 操作：不 time.Sleep、不做 blob IO、不写 SSE（S2 §3.3）；
//   - 负统计指标（BEGIN IMMEDIATE 等待与 busy 次数，见 Metrics），不自动重试、不改沉默语义。
//
// BUSY 重试留给调用方按 S2 §3.3 的退避策略处理（本助手负保证边界语义；busy_timeout 已在连接级
// 等待 5s）。跨用例的写串行化由本助手 + 唯一约束共同兜底。
func (db *DB) WithinTx(ctx context.Context, fn func(tx *Tx) error) error {
	if fn == nil {
		return errors.New("store: WithinTx 的 fn 不能为 nil")
	}
	conn, err := db.sql.Conn(ctx)
	if err != nil {
		return fmt.Errorf("store: 获取事务连接: %w", err)
	}
	defer func() { _ = conn.Close() }()

	// 指标：BEGIN IMMEDIATE 的等待时长与 busy 次数（r-storage 建议，见 metrics.go）。
	// 负做两次时间取值 + 原子加，不加锁、不改语义；busy 重试仍留给调用方（S2 §3.3）。
	beginStart := time.Now()
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		db.recordTxBegin(time.Since(beginStart), false, isSQLiteBusy(err))
		return fmt.Errorf("store: BEGIN IMMEDIATE: %w", err)
	}
	db.recordTxBegin(time.Since(beginStart), true, false)
	committed := false
	defer func() {
		if committed {
			return
		}
		// 用不受 ctx 取消影响的上下文回滚，避免调用方取消后连接带着未结束事务回到池里。
		rollbackCtx := context.WithoutCancel(ctx)
		_, _ = conn.ExecContext(rollbackCtx, "ROLLBACK")
	}()

	if err := fn(&Tx{conn: conn}); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return fmt.Errorf("store: COMMIT: %w", err)
	}
	committed = true
	return nil
}

// readSnapshotTx 把一个只读 *sql.Tx 适配成 Querier（写方法显式拒绝）。
type readSnapshotTx struct{ tx *sql.Tx }

func (t *readSnapshotTx) execContext(context.Context, string, ...any) (sql.Result, error) {
	return nil, errors.New("store: 只读快照不允许写入")
}
func (t *readSnapshotTx) queryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return t.tx.QueryContext(ctx, query, args...)
}
func (t *readSnapshotTx) queryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return t.tx.QueryRowContext(ctx, query, args...)
}

// ReadSnapshot 在一个只读事务（SQLite BEGIN DEFERRED 读快照）中执行 fn：fn 内所有通过 q 的读
// 看到同一提交时刻的数据。给「多条 SQL 必须互相一致」的只读聚合用（GET /conversations、/sync）：
// 读取期间其它连接仍可在 WAL 下提交写入，但本快照的后续读不受影响；不占写锁、不阻塞写者。
// fn 内不得用 s.db 原始连接（那会是另一个快照）；只把 q 传给 store 查询函数。
func (db *DB) ReadSnapshot(ctx context.Context, fn func(q Querier) error) error {
	if fn == nil {
		return errors.New("store: ReadSnapshot 的 fn 不能为 nil")
	}
	tx, err := db.sql.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return fmt.Errorf("store: BEGIN 读快照: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(&readSnapshotTx{tx: tx}); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store: COMMIT 读快照: %w", err)
	}
	return nil
}
