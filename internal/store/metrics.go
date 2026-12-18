// 本文件是 store 层的进程内指标与 SQLite 版本核对（1.0.0 收尾，r-storage 建议）：
//
//   - 写事务计数：sqlite_tx_total（BEGIN IMMEDIATE 成功次数）、sqlite_tx_wait_ms
//     （BEGIN IMMEDIATE 获取写锁的累计等待毫秒）、sqlite_busy_retries_total
//     （BEGIN IMMEDIATE 撞上 SQLITE_BUSY/SQLITE_LOCKED 的次数）；
//   - 存储体积：db_bytes（主库文件字节数）、wal_bytes（-wal 文件字节数），快照时 os.Stat 读取；
//   - 版本核对：SQLiteVersion 查询驱动绑定库的 sqlite_version()，SQLiteVersionAtLeast 与
//     MinSQLiteVersion 比较；低于建议版本只告警、不阻断启动（不擅自升级依赖）。
//
// 设计约束（S2 §3.1/§3.3、S1 §3.4）：
//   - 只加原子计数（atomic.Int64），不加锁、不采样、不上报；读取方（/metrics、日志）按需快照；
//   - WithinTx 只在 BEGIN IMMEDIATE 前后取两次时间并做原子加，不阻塞、不改变事务语义；
//   - busy 重试仍留给调用方（S2 §3.3 原文）：本层只统计 busy 事件，不自动重试、不延长等待；
//   - 文件大小读取失败按 0 处理，不让指标影响请求路径；不引入第三方监控库（直接依赖仍为 2 个）。
package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	sqlite "modernc.org/sqlite"
)

// MinSQLiteVersion 是存储层建议的最低 SQLite 库版本（r-storage 1.0.0 结论）：
//
// 本服务是「多连接写 + WAL checkpoint」形态（S2 §3.1/§3.2：max_open_conns=8、WAL、关闭时
// checkpoint(TRUNCATE)），会落到 SQLite 的 WAL-reset 竞态路径；绑定 SQLite ≥ 3.51.3 的驱动已修复。
// 版本低于该值不阻断启动（只 WARN），升级依赖需要重新验证并与桌面端同步。
const MinSQLiteVersion = "3.51.3"

// SQLite 主结果码（扩展结果码的低 8 位；见 https://www.sqlite.org/rescode.html）。
const (
	// sqliteBusyResultCode 是 SQLITE_BUSY（写锁被其它连接占用；busy_timeout 用尽后返回）。
	sqliteBusyResultCode = 5
	// sqliteLockedResultCode 是 SQLITE_LOCKED（同连接/共享缓存层面的表锁冲突）。
	sqliteLockedResultCode = 6
)

// txMetrics 是写事务相关的进程内计数器（只增不减，快照由 Metrics 读取）。
type txMetrics struct {
	// txTotal 是 BEGIN IMMEDIATE 成功的写事务数（= 真正开始的写事务数）。
	txTotal atomic.Int64
	// txWaitNS 是 BEGIN IMMEDIATE 获取写锁的累计等待纳秒（含成功与失败尝试）。
	txWaitNS atomic.Int64
	// busy 是 BEGIN IMMEDIATE 撞上 SQLITE_BUSY/SQLITE_LOCKED 的次数（含最终失败的一次）。
	busy atomic.Int64
}

// Metrics 是 store 的只读指标快照（/metrics 与排障日志使用）。
type Metrics struct {
	// TxTotal 是已开始的写事务数（BEGIN IMMEDIATE 成功次数）。
	TxTotal int64
	// TxWaitMS 是 BEGIN IMMEDIATE 获取写锁的累计等待毫秒（累计值，非平均值）。
	TxWaitMS int64
	// BusyRetries 是 BEGIN IMMEDIATE 遇到 SQLITE_BUSY/SQLITE_LOCKED 的次数。
	BusyRetries int64
	// WALBytes 是 -wal 文件当前字节数（不存在或读取失败为 0）。
	WALBytes int64
	// DBBytes 是主库文件当前字节数（读取失败为 0）。
	DBBytes int64
}

// SQLiteVersion 查询驱动绑定库的 SQLite 版本（SELECT sqlite_version()，如 "3.46.0"）。
// 启动期调用一次，由 main 记录日志、判断是否低于 MinSQLiteVersion，并注入指标与 /readyz。
func (db *DB) SQLiteVersion(ctx context.Context) (string, error) {
	if db == nil || db.sql == nil {
		return "", errors.New("store: 数据库未初始化")
	}
	var version string
	if err := db.sql.QueryRowContext(ctx, "SELECT sqlite_version()").Scan(&version); err != nil {
		return "", fmt.Errorf("store: 查询 SQLite 版本: %w", err)
	}
	return version, nil
}

// Metrics 返回 store 的只读指标快照：计数直接读原子变量，文件大小用 os.Stat 实时读取
// （不缓存、不阻塞请求路径；文件不存在/读取失败按 0，不影响调用方）。
func (db *DB) Metrics() Metrics {
	if db == nil {
		return Metrics{}
	}
	metrics := Metrics{
		TxTotal:     db.metrics.txTotal.Load(),
		TxWaitMS:    db.metrics.txWaitNS.Load() / int64(time.Millisecond),
		BusyRetries: db.metrics.busy.Load(),
	}
	if info, err := os.Stat(db.path); err == nil {
		metrics.DBBytes = info.Size()
	}
	if info, err := os.Stat(db.path + "-wal"); err == nil {
		metrics.WALBytes = info.Size()
	}
	return metrics
}

// recordTxBegin 记录一次 BEGIN IMMEDIATE 尝试：wait 是本次尝试的等待时长，started 表示是否成功
// 开启事务（成功才计入 tx_total）；busy 表示是否因 SQLITE_BUSY/SQLITE_LOCKED 失败。
func (db *DB) recordTxBegin(wait time.Duration, started, busy bool) {
	if db == nil {
		return
	}
	db.metrics.txWaitNS.Add(int64(wait))
	if started {
		db.metrics.txTotal.Add(1)
	}
	if busy {
		db.metrics.busy.Add(1)
	}
}

// isSQLiteBusy 判断错误是否为 SQLITE_BUSY / SQLITE_LOCKED（含扩展结果码）。
// modernc.org/sqlite 的 *sqlite.Error 暴露 Code()；用 errors.As 兼容未来被包装的错误。
func isSQLiteBusy(err error) bool {
	if err == nil {
		return false
	}
	var sqliteErr *sqlite.Error
	if !errors.As(err, &sqliteErr) {
		return false
	}
	baseCode := sqliteErr.Code() & 0xff
	return baseCode == sqliteBusyResultCode || baseCode == sqliteLockedResultCode
}

// SQLiteVersionAtLeast 判断给定版本串是否不低于 MinSQLiteVersion（空串/无法解析视为不满足）。
func SQLiteVersionAtLeast(version string) bool {
	return compareVersion(version, MinSQLiteVersion) >= 0
}

// compareVersion 比较点分数字版本串（"3.46.0" vs "3.51.3"）：a<b 返回 -1、相等 0、a>b 返回 1。
// 段内只取前导数字（"3.46.0-beta1" 按 "3.46.0" 比较）；无法解析返回 -1（按旧版本处理，宁可告警）。
func compareVersion(a, b string) int {
	left, leftOK := versionParts(a)
	right, rightOK := versionParts(b)
	if !leftOK || !rightOK {
		return -1
	}
	length := len(left)
	if len(right) > length {
		length = len(right)
	}
	for index := 0; index < length; index++ {
		leftPart := 0
		if index < len(left) {
			leftPart = left[index]
		}
		rightPart := 0
		if index < len(right) {
			rightPart = right[index]
		}
		switch {
		case leftPart < rightPart:
			return -1
		case leftPart > rightPart:
			return 1
		}
	}
	return 0
}

// versionParts 把 "3.46.0" 拆成 [3 46 0]；任一分段不是数字则 ok=false。
func versionParts(version string) ([]int, bool) {
	trimmed := strings.TrimSpace(version)
	if trimmed == "" {
		return nil, false
	}
	fields := strings.Split(trimmed, ".")
	parts := make([]int, 0, len(fields))
	for _, field := range fields {
		digits := field
		for index := 0; index < len(field); index++ {
			if field[index] < '0' || field[index] > '9' {
				digits = field[:index]
				break
			}
		}
		if digits == "" {
			return nil, false
		}
		number, err := strconv.Atoi(digits)
		if err != nil {
			return nil, false
		}
		parts = append(parts, number)
	}
	return parts, true
}
