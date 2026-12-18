// store 指标与版本核对单测（1.0.0 收尾，r-storage 建议）：
// 写事务计数、BUSY 事件计数、库/WAL 体积快照、SQLite 版本查询与版本比较。
package store

import (
	"context"
	"errors"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"
)

// openMetricsDB 在临时目录建库并迁移，测试结束关闭。
func openMetricsDB(t *testing.T, opts Options) *DB {
	t.Helper()
	ctx := context.Background()
	db, err := Open(t.TempDir(), opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := db.Setup(ctx); err != nil {
		_ = db.Close()
		t.Fatalf("Setup: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return db
}

// TestMetricsTxCounters 校验成功的写事务计入 sqlite_tx_total、等待毫秒为非负累计值。
// Setup 迁移本身也走 WithinTx，因此断言用增量而不是绝对值。
func TestMetricsTxCounters(t *testing.T) {
	ctx := context.Background()
	db := openMetricsDB(t, Options{})
	before := db.Metrics()
	if before.TxTotal < 1 {
		t.Fatalf("Setup 迁移应经过 WithinTx，tx_total 至少 1，实际 %d", before.TxTotal)
	}
	if before.TxWaitMS < 0 {
		t.Fatalf("tx_wait_ms 不应为负：%d", before.TxWaitMS)
	}

	if err := db.WithinTx(ctx, func(tx *Tx) error { return nil }); err != nil {
		t.Fatalf("WithinTx: %v", err)
	}
	after := db.Metrics()
	if after.TxTotal != before.TxTotal+1 {
		t.Fatalf("成功后 tx_total = %d，期望 %d（+1）", after.TxTotal, before.TxTotal+1)
	}
	if after.TxWaitMS < before.TxWaitMS {
		t.Fatalf("tx_wait_ms 累计值不应回退：%d → %d", before.TxWaitMS, after.TxWaitMS)
	}
	if after.BusyRetries != before.BusyRetries {
		t.Fatalf("无竞争时不应记录 busy：%d → %d", before.BusyRetries, after.BusyRetries)
	}

	// 闭包返回错误：事务已开始（tx_total +1）但整体回滚；错误原样透出，busy 不增加。
	sentinel := errors.New("业务校验失败")
	if err := db.WithinTx(ctx, func(tx *Tx) error { return sentinel }); !errors.Is(err, sentinel) {
		t.Fatalf("期望透出闭包错误，得到 %v", err)
	}
	rolledBack := db.Metrics()
	if rolledBack.TxTotal != after.TxTotal+1 {
		t.Fatalf("业务回滚的事务也已开始，tx_total 期望 %d（+1），实际 %d",
			after.TxTotal+1, rolledBack.TxTotal)
	}
	if rolledBack.BusyRetries != after.BusyRetries {
		t.Fatalf("业务回滚不应记录 busy：%d → %d", after.BusyRetries, rolledBack.BusyRetries)
	}
}

// TestMetricsBusyCounter 校验写锁竞争：第二个 BEGIN IMMEDIATE 在 busy_timeout 用尽后失败，
// 计入 sqlite_busy_retries_total，且不增加 sqlite_tx_total。
func TestMetricsBusyCounter(t *testing.T) {
	// busy_timeout 调短（30ms），避免测试等待默认 5s。
	db := openMetricsDB(t, Options{BusyTimeout: 30 * time.Millisecond})
	before := db.Metrics()

	held := make(chan struct{})
	release := make(chan struct{})
	finished := make(chan error, 1)
	go func() {
		finished <- db.WithinTx(context.Background(), func(tx *Tx) error {
			close(held)
			<-release
			return nil
		})
	}()
	<-held

	err := db.WithinTx(context.Background(), func(tx *Tx) error { return nil })
	close(release)
	if goroutineErr := <-finished; goroutineErr != nil {
		t.Fatalf("持锁事务应成功：%v", goroutineErr)
	}
	if err == nil {
		t.Fatal("写锁被占用时第二个 BEGIN IMMEDIATE 应返回错误（busy_timeout 已用尽）")
	}
	if !strings.Contains(strings.ToLower(err.Error()), "begin immediate") {
		t.Fatalf("错误应带 BEGIN IMMEDIATE 上下文：%v", err)
	}
	// 真实驱动错误应被识别为 SQLITE_BUSY/SQLITE_LOCKED（isSQLiteBusy 走 errors.As 解包装）。
	if !isSQLiteBusy(err) {
		t.Fatalf("busy_timeout 用尽的错误应判为 SQLITE_BUSY：%v", err)
	}

	after := db.Metrics()
	if after.BusyRetries != before.BusyRetries+1 {
		t.Fatalf("busy_retries_total = %d，期望 %d（+1）", after.BusyRetries, before.BusyRetries+1)
	}
	// 持锁事务已成功开始（tx_total +1）；busy 失败的尝试不算开始，不应再 +1。
	if after.TxTotal != before.TxTotal+1 {
		t.Fatalf("busy 失败不应增加 tx_total：期望 %d（仅持锁事务），实际 %d",
			before.TxTotal+1, after.TxTotal)
	}
	// 竞争下两个尝试的总等待应 ≥ busy_timeout（30ms），只为验证等待被记录（宽松下界）。
	if after.TxWaitMS < before.TxWaitMS+int64(30*time.Millisecond/time.Millisecond) {
		t.Fatalf("tx_wait_ms 增量 %d，期望至少 30（busy_timeout）", after.TxWaitMS-before.TxWaitMS)
	}
}

// TestMetricsFileSizes 校验 db_bytes / wal_bytes 与磁盘文件大小一致（WAL 不存在按 0）。
func TestMetricsFileSizes(t *testing.T) {
	ctx := context.Background()
	db := openMetricsDB(t, Options{})

	// 写一笔真实数据，确保 -wal 有内容。
	now := time.Now().UnixMilli()
	recovery := testRecoveryPubkey1
	if err := db.WithinTx(ctx, func(tx *Tx) error {
		return CreateAccount(ctx, tx, &Account{
			ID: "acc0000000001", Nickname: "Metrics", RecoveryPubkey: &recovery, CreatedAt: now,
		})
	}); err != nil {
		t.Fatalf("写入账号: %v", err)
	}

	metrics := db.Metrics()
	dbInfo, err := os.Stat(db.Path())
	if err != nil {
		t.Fatalf("stat 主库: %v", err)
	}
	if metrics.DBBytes != dbInfo.Size() {
		t.Fatalf("db_bytes = %d，实际主库大小 %d", metrics.DBBytes, dbInfo.Size())
	}
	wantWAL := int64(0)
	if walInfo, walErr := os.Stat(db.Path() + "-wal"); walErr == nil {
		wantWAL = walInfo.Size()
	} else if !errors.Is(walErr, os.ErrNotExist) {
		t.Fatalf("stat -wal: %v", walErr)
	}
	if metrics.WALBytes != wantWAL {
		t.Fatalf("wal_bytes = %d，实际 -wal 大小 %d", metrics.WALBytes, wantWAL)
	}
	if metrics.WALBytes == 0 {
		t.Fatal("写入后 -wal 应有内容（wal_bytes > 0）")
	}
}

// TestSQLiteVersion 校验版本查询格式与建议下限比较（MinSQLiteVersion=3.51.3）。
func TestSQLiteVersion(t *testing.T) {
	ctx := context.Background()
	db := openMetricsDB(t, Options{})
	version, err := db.SQLiteVersion(ctx)
	if err != nil {
		t.Fatalf("SQLiteVersion: %v", err)
	}
	if !regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+$`).MatchString(version) {
		t.Fatalf("sqlite_version() = %q，期望 x.y.z 形式", version)
	}
	if got, want := SQLiteVersionAtLeast(version), compareVersion(version, MinSQLiteVersion) >= 0; got != want {
		t.Fatalf("SQLiteVersionAtLeast(%q) = %v，期望 %v", version, got, want)
	}

	cases := []struct {
		version string
		want    bool
	}{
		{"3.51.3", true},
		{"3.51.4", true},
		{"3.52.0", true},
		{"4.0.0", true},
		{"3.51.3-beta1", true}, // 段内只取前导数字
		{"3.51.2", false},
		{"3.46.0", false},
		{"3.51", false}, // 缺段按 0：3.51.0 < 3.51.3
		{"", false},
		{"unknown", false},
	}
	for _, testCase := range cases {
		if got := SQLiteVersionAtLeast(testCase.version); got != testCase.want {
			t.Errorf("SQLiteVersionAtLeast(%q) = %v，期望 %v", testCase.version, got, testCase.want)
		}
	}

	// 版本比较的对称性/相等性（用于核对升级前后的行为）。
	for _, pair := range [][2]string{
		{"3.51.3", "3.51.3"}, {"3.46.0", "3.51.3"}, {"3.52.0", "3.51.3"},
	} {
		left, right := compareVersion(pair[0], pair[1]), compareVersion(pair[1], pair[0])
		if want := map[[2]string]int{{"3.51.3", "3.51.3"}: 0, {"3.46.0", "3.51.3"}: -1,
			{"3.52.0", "3.51.3"}: 1}[pair]; left != want || (want != 0 && right != -want) {
			t.Errorf("compareVersion(%q,%q)=%d / 反向=%d，期望 %d", pair[0], pair[1], left, right, want)
		}
	}
}

// TestMetricsNilDB 校验 nil 接收者的快照安全（日志/运维路径防御）。
func TestMetricsNilDB(t *testing.T) {
	var db *DB
	if got := db.Metrics(); got != (Metrics{}) {
		t.Fatalf("nil DB 的 Metrics 应为零值，实际 %+v", got)
	}
	if _, err := db.SQLiteVersion(context.Background()); err == nil {
		t.Fatal("nil DB 的 SQLiteVersion 应返回错误")
	}
}
