// 本文件是 /readyz 的真实只读探测器（Batch 2 起替换 P1-A 占位实现）。
//
// 固定七项（草案 §10.1，顺序与 api.readyCheckOrder 一致）：db / schema / dataDir / disk / wal /
// backup / sse。全部只读：不写库、不触发迁移、不产生备份。
//
// 约定：
//   - detail 只写人类可读原因，不输出路径/token 等内部细节（草案 §10.1）；
//   - 无备份文件时 backup 视为通过（P1 未启用定时备份，不因「从未备份」让服务长期 503）；
//     已存在备份但最近一次超过 24h → 失败（S5 备份口径）；
//   - wal 超过 2 GiB → 失败（提示 checkpoint/备份窗口）；
//   - disk 达到 config.Disk.BlockRatio → 失败。
package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"time"

	"pod-server-go/internal/api"
	"pod-server-go/internal/config"
	"pod-server-go/internal/sse"
	"pod-server-go/internal/store"
)

// 就绪探测常量（S5 §备份/§容量、S2 §10）。
const (
	// readyCheckTimeout 是单项探测的最长耗时（不含 disk/backup 的文件系统调用）。
	readyCheckTimeout = 2 * time.Second
	// walMaxBytes 是 -wal 文件告警阈值（超过说明 checkpoint 长期未生效，S2 §10）。
	walMaxBytes int64 = 2 << 30
	// backupMaxAge 是「最近成功备份」的允许年龄（S5 备份口径：≤24h）。
	backupMaxAge = 24 * time.Hour
)

// readiness 是 api.Readiness 的生产实现。
type readiness struct {
	db         *store.DB
	dataDir    string
	backupsDir string
	hub        *sse.Hub
	blockRatio float64
	// sqliteVersion 是启动期核对的 SQLite 库版本（sqlite_version()，见 cmd/pod-server/metrics.go）。
	sqliteVersion string
	// sqliteVersionOK 表示版本是否 ≥ store.MinSQLiteVersion（仅用于 detail 提示，不影响就绪判定）。
	sqliteVersionOK bool
	now             func() time.Time
}

// newReadiness 构造真实就绪探测器；db/hub 为 nil 时对应检查按失败处理（不静默当就绪）。
// sqliteVersion/sqliteVersionOK 是启动期核对的版本信息，只写入 db 检查的 detail（协议 detail 可选）。
func newReadiness(cfg config.Config, db *store.DB, hub *sse.Hub, sqliteVersion string, sqliteVersionOK bool) api.Readiness {
	return &readiness{
		db:              db,
		dataDir:         cfg.DataDir,
		backupsDir:      filepath.Join(cfg.DataDir, "backups"),
		hub:             hub,
		blockRatio:      cfg.Disk.BlockRatio,
		sqliteVersion:   sqliteVersion,
		sqliteVersionOK: sqliteVersionOK,
		now:             time.Now,
	}
}

// Checks 实现 api.Readiness（返回顺序即 /readyz 输出顺序，协议未冻结顺序）。
func (r *readiness) Checks(_ context.Context) []api.Check {
	return []api.Check{
		r.checkDB(),
		r.checkSchema(),
		r.checkDataDir(),
		r.checkDisk(),
		r.checkWAL(),
		r.checkBackup(),
		r.checkSSE(),
	}
}

// checkDB 执行 SELECT 1 级别的连接探活。
func (r *readiness) checkDB() api.Check {
	check := api.Check{Name: "db"}
	if r.db == nil {
		check.Detail = "数据库连接未装配"
		return check
	}
	ctx, cancel := context.WithTimeout(context.Background(), readyCheckTimeout)
	defer cancel()
	if err := r.db.Ping(ctx); err != nil {
		check.Detail = "数据库连接不可用"
		return check
	}
	check.OK = true
	// detail 可选：输出启动期核对的 SQLite 库版本（不含路径/token，可安全外露）；低于建议版本时附升级提示。
	if r.sqliteVersion != "" {
		check.Detail = "sqlite=" + r.sqliteVersion
		if !r.sqliteVersionOK {
			check.Detail += "（低于建议 " + store.MinSQLiteVersion + "，建议升级驱动）"
		}
	}
	return check
}

// checkSchema 校验 PRAGMA user_version 与二进制支持版本一致。
func (r *readiness) checkSchema() api.Check {
	check := api.Check{Name: "schema"}
	if r.db == nil {
		check.Detail = "数据库连接未装配"
		return check
	}
	ctx, cancel := context.WithTimeout(context.Background(), readyCheckTimeout)
	defer cancel()
	version, err := r.db.SchemaVersion(ctx)
	if err != nil {
		check.Detail = "无法读取 schema 版本"
		return check
	}
	if version != store.SchemaVersion {
		check.Detail = "schema 版本与二进制不匹配"
		return check
	}
	check.OK = true
	return check
}

// checkDataDir 校验数据目录存在且可写（创建并删除一个探测文件）。
func (r *readiness) checkDataDir() api.Check {
	check := api.Check{Name: "dataDir"}
	info, err := os.Stat(r.dataDir)
	if err != nil || !info.IsDir() {
		check.Detail = "数据目录不可访问"
		return check
	}
	probe, err := os.CreateTemp(r.dataDir, ".pod-server-readyz-*")
	if err != nil {
		check.Detail = "数据目录不可写"
		return check
	}
	name := probe.Name()
	closeErr := probe.Close()
	removeErr := os.Remove(name)
	if closeErr != nil || removeErr != nil {
		check.Detail = "数据目录写入探测失败"
		return check
	}
	check.OK = true
	return check
}

// checkDisk 校验数据目录所在磁盘使用率未达 blockRatio。
func (r *readiness) checkDisk() api.Check {
	check := api.Check{Name: "disk"}
	ratio, err := diskUsedRatio(r.dataDir)
	if err != nil {
		check.Detail = "磁盘空间不可读"
		return check
	}
	if r.blockRatio > 0 && ratio >= r.blockRatio {
		check.Detail = "磁盘使用率已达上限"
		return check
	}
	check.OK = true
	return check
}

// checkWAL 校验 -wal 文件低于阈值（不存在按通过）。
func (r *readiness) checkWAL() api.Check {
	check := api.Check{Name: "wal"}
	if r.db == nil {
		check.Detail = "数据库连接未装配"
		return check
	}
	info, err := os.Stat(r.db.Path() + "-wal")
	if errors.Is(err, os.ErrNotExist) {
		check.OK = true
		return check
	}
	if err != nil {
		check.Detail = "WAL 文件不可读"
		return check
	}
	if info.Size() > walMaxBytes {
		check.Detail = "WAL 文件超过 2 GiB，需 checkpoint"
		return check
	}
	check.OK = true
	return check
}

// checkBackup 校验最近成功备份年龄（无备份文件时按通过，已启用备份则要求 ≤24h）。
func (r *readiness) checkBackup() api.Check {
	check := api.Check{Name: "backup"}
	entries, err := os.ReadDir(r.backupsDir)
	if errors.Is(err, os.ErrNotExist) {
		check.OK = true
		check.Detail = "尚未启用定时备份"
		return check
	}
	if err != nil {
		check.Detail = "备份目录不可读"
		return check
	}
	var latest time.Time
	found := false
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		info, infoErr := entry.Info()
		if infoErr != nil {
			continue
		}
		if !found || info.ModTime().After(latest) {
			latest = info.ModTime()
			found = true
		}
	}
	if !found {
		check.OK = true
		check.Detail = "尚未产生备份"
		return check
	}
	if r.now().Sub(latest) > backupMaxAge {
		check.Detail = "最近备份超过 24 小时"
		return check
	}
	check.OK = true
	return check
}

// checkSSE 校验 Hub 可用且连接数未达全局硬顶。
func (r *readiness) checkSSE() api.Check {
	check := api.Check{Name: "sse"}
	if r.hub == nil {
		check.Detail = "SSE Hub 未装配"
		return check
	}
	if r.hub.Closed() {
		check.Detail = "服务正在退出"
		return check
	}
	if stats := r.hub.Stats(); stats.Connections > sse.DefaultMaxTotalConns {
		check.Detail = "SSE 连接数超过全局上限"
		return check
	}
	check.OK = true
	return check
}
