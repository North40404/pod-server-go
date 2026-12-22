// 本文件实现 /metrics 的指标聚合与 Prometheus 文本渲染（1.0.0 收尾，r-storage 建议）：
//
//   - store 侧：SQLite 版本核对（版本信息/是否达标）、写事务计数（sqlite_tx_total /
//     sqlite_tx_wait_ms / sqlite_busy_retries_total）、存储体积（db_bytes / wal_bytes）；
//   - sse 侧：复用 Hub.Stats()（连接数、队列字节、发布/丢弃帧、慢消费者、补发截断）；
//   - 只读：采集只做原子读取与 os.Stat（见 store.DB.Metrics / sse.Hub.Stats），不写库、不改变状态；
//   - 渲染为 Prometheus 文本 exposition（# HELP / # TYPE + 单行样本），不引入监控依赖。
//
// 版本口径（store.MinSQLiteVersion=3.51.3）：低于建议版本只在启动日志 WARN，不阻断服务，
// 也不在启动路径自动升级依赖；sqlite_version_ok 供看板/告警读取。
package main

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"pod-server-go/internal/sse"
	"pod-server-go/internal/store"
)

// checkSQLiteVersion 查询驱动绑定的 SQLite 版本并核对建议下限（store.MinSQLiteVersion）：
// 查询失败返回 ("", false) 只告警；低于建议版本输出明确 WARN + 升级建议，但不阻断启动。
func checkSQLiteVersion(ctx context.Context, db *store.DB, logger *slog.Logger) (string, bool) {
	if db == nil {
		return "", false
	}
	version, err := db.SQLiteVersion(ctx)
	if err != nil {
		logger.Warn("无法读取 SQLite 库版本（版本核对跳过，/metrics 按 unknown 输出）", "err", err)
		return "", false
	}
	if store.SQLiteVersionAtLeast(version) {
		return version, true
	}
	logger.Warn("SQLite 库版本低于建议下限：多连接写 + WAL checkpoint 形态可能触发 WAL-reset 竞态",
		"sqlite_version", version,
		"min_recommended", store.MinSQLiteVersion,
		"upgrade_hint", "升级 modernc.org/sqlite 至绑定 SQLite ≥3.51.3 的版本；需联网下载依赖并重跑 build/vet/test 与冒烟（启动路径不自动升级）",
	)
	return version, false
}

// serverMetrics 是 /metrics 的指标提供者（聚合 store 与 sse 快照并渲染文本）。
type serverMetrics struct {
	db              *store.DB
	hub             *sse.Hub
	sqliteVersion   string
	sqliteVersionOK bool
	retention       *retentionStats
}

// newServerMetrics 构造指标提供者；sqliteVersion 为空表示启动期查询失败（按 unknown 输出）。
func newServerMetrics(db *store.DB, hub *sse.Hub, sqliteVersion string, sqliteVersionOK bool, retention ...*retentionStats) *serverMetrics {
	metrics := &serverMetrics{
		db:              db,
		hub:             hub,
		sqliteVersion:   sqliteVersion,
		sqliteVersionOK: sqliteVersionOK,
	}
	if len(retention) > 0 {
		metrics.retention = retention[0]
	}
	return metrics
}

// MetricsText 实现 api.MetricsProvider：返回一次完整的 Prometheus 文本 exposition。
// 输出顺序固定（版本 → store → sse），字段名稳定，便于看板与单测断言。
func (m *serverMetrics) MetricsText(_ context.Context) (string, error) {
	var builder strings.Builder

	// ① SQLite 版本核对（信息型 gauge + 布尔 gauge；min_required 与 store.MinSQLiteVersion 同源）。
	version := m.sqliteVersion
	if version == "" {
		version = "unknown"
	}
	versionOK := "false"
	versionOKValue := int64(0)
	if m.sqliteVersionOK {
		versionOK = "true"
		versionOKValue = 1
	}
	writeLabeledMetric(&builder, "sqlite_version_info",
		"驱动绑定的 SQLite 库版本与建议最低版本（值恒为 1，供看板展示）", "gauge",
		`version="`+escapeLabelValue(version)+`",min_required="`+
			escapeLabelValue(store.MinSQLiteVersion)+`",ok="`+versionOK+`"`, 1)
	writeMetric(&builder, "sqlite_version_ok",
		"SQLite 库版本是否 ≥ 建议最低版本（1=达标，0=建议升级驱动）", "gauge", versionOKValue)

	// ② store 指标：写事务等待/busy、库与 WAL 体积。
	dbMetrics := m.db.Metrics()
	writeMetric(&builder, "sqlite_tx_total",
		"已开始的写事务数（BEGIN IMMEDIATE 成功次数）", "counter", dbMetrics.TxTotal)
	writeMetric(&builder, "sqlite_tx_wait_ms",
		"BEGIN IMMEDIATE 获取写锁的累计等待毫秒（累计值，非平均值）", "counter", dbMetrics.TxWaitMS)
	writeMetric(&builder, "sqlite_busy_retries_total",
		"BEGIN IMMEDIATE 遇到 SQLITE_BUSY/SQLITE_LOCKED 的次数（本层不自动重试，S2 §3.3）",
		"counter", dbMetrics.BusyRetries)
	writeMetric(&builder, "wal_bytes",
		"-wal 文件当前字节数（不存在或读取失败为 0）", "gauge", dbMetrics.WALBytes)
	writeMetric(&builder, "db_bytes",
		"主库文件当前字节数（读取失败为 0）", "gauge", dbMetrics.DBBytes)

	// ③ sse 指标：连接数、队列字节、发布/丢弃帧、慢消费者、补发截断。
	var hubStats sse.Stats
	if m.hub != nil {
		hubStats = m.hub.Stats()
	}
	writeMetric(&builder, "sse_connections", "当前 SSE 连接数（app+harness）", "gauge", int64(hubStats.Connections))
	writeMetric(&builder, "sse_app_connections", "当前 app SSE 连接数", "gauge", int64(hubStats.AppConnections))
	writeMetric(&builder, "sse_harness_connections", "当前 harness SSE 连接数", "gauge",
		int64(hubStats.HarnessConnections))
	writeMetric(&builder, "sse_queued_bytes", "全部连接队列占用字节数", "gauge", hubStats.QueuedBytes)
	writeMetric(&builder, "sse_published_frames_total", "成功入队的帧数", "counter", hubStats.PublishedFrames)
	writeMetric(&builder, "sse_dropped_ephemeral_total", "丢弃的可丢（E 类）帧数", "counter",
		hubStats.DroppedEphemeral)
	writeMetric(&builder, "sse_dropped_reliable_total", "丢弃的不可丢（L 类）帧数", "counter",
		hubStats.DroppedReliable)
	writeMetric(&builder, "sse_dropped_stale_total", "补发已覆盖而丢弃的过期实时帧数", "counter",
		hubStats.DroppedStale)
	writeMetric(&builder, "sse_slow_consumers_total", "判定为慢消费者并断开的连接数", "counter",
		hubStats.SlowConsumers)
	writeMetric(&builder, "sse_closed_frames_total", "已排队 closed 帧数", "counter", hubStats.ClosedFrames)
	writeMetric(&builder, "sse_replay_truncated_total", "补发/队列护栏触发截断次数", "counter",
		hubStats.ReplayTruncated)

	// ④ retention 指标：只在 main 注入了 stats 时输出（旧 4 参数 newServerMetrics 测试调用不受影响）。
	if m.retention != nil {
		mode := m.retention.mode
		if mode == "" {
			mode = "unknown"
		}
		writeLabeledMetric(&builder, "retention_mode", "当前服务端消息保留清理模式（cleanup 或 full）", "gauge",
			fmt.Sprintf("mode=%q", mode), 1)
		writeMetric(&builder, "retention_sweeps_total", "已尝试的消息保留清理 sweep 数", "counter", m.retention.sweeps.Load())
		writeMetric(&builder, "retention_sweep_errors_total", "消息保留清理会话/查询错误累计", "counter", m.retention.sweepErrors.Load())
		writeMetric(&builder, "retention_messages_deleted_total", "保留清理累计删除的消息行数", "counter", m.retention.messagesDeleted.Load())
		writeMetric(&builder, "retention_reply_refs_cleared_total", "保留清理置空 replyTo 的存活回复行数", "counter", m.retention.replyRefsCleared.Load())
		writeMetric(&builder, "retention_chat_files_marked_deleted_total", "保留清理因失去最后 chat 引用而标记删除的 files 行数", "counter", m.retention.chatFilesMarkedDeleted.Load())
		writeMetric(&builder, "retention_last_success_timestamp_seconds", "最近一次无错误 retention sweep 的 Unix 秒时间（0=尚未成功）", "gauge", m.retention.lastSuccessUnix.Load())
		writeMetric(&builder, "retention_last_duration_ms", "最近一次 retention sweep 的耗时毫秒", "gauge", m.retention.lastDurationMS.Load())
		writeMetric(&builder, "retention_eligible_messages", "最近一次 sweep 发现的符合清理阈值消息数（本轮删除数）", "gauge", m.retention.eligibleMessages.Load())
	}

	return builder.String(), nil
}

// writeMetric 写入一条无标签指标（# HELP + # TYPE + 样本行）。
func writeMetric(builder *strings.Builder, name, help, metricType string, value int64) {
	writeLabeledMetric(builder, name, help, metricType, "", value)
}

// writeLabeledMetric 写入一条带标签的指标；labels 形如 `k="v",k2="v2"`，为空表示无标签。
func writeLabeledMetric(builder *strings.Builder, name, help, metricType, labels string, value int64) {
	fmt.Fprintf(builder, "# HELP %s %s\n", name, help)
	fmt.Fprintf(builder, "# TYPE %s %s\n", name, metricType)
	if labels == "" {
		fmt.Fprintf(builder, "%s %d\n", name, value)
		return
	}
	fmt.Fprintf(builder, "%s{%s} %d\n", name, labels, value)
}

// escapeLabelValue 按 Prometheus 文本格式转义标签值（反斜杠/双引号/换行）。
func escapeLabelValue(value string) string {
	replacer := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)
	return replacer.Replace(value)
}
