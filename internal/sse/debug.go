// 本文件是 SSE 下行链路的**默认关闭**排障埋点：记录「入队 → 出队 → 写 socket」的时间分解，
// 用于定位端到端尾延迟发生在哪一段（等 writer 唤醒 / 写阻塞 / 网络与客户端读取）。
//
// 生产默认：Config.Debug == nil，此时不记录任何时间戳、不做额外时间调用、不产生日志，行为与未
// 引入埋点前完全一致；只有显式注入 DebugOptions（服务端由 POD_DEBUG_SSE=1 装配）才开启。
//
// 设计取舍：埋点只做「超阈值事件计数 + 前若干条 Warn 日志 + 只读快照」，不收集全量样本、
// 不做每帧分配；排障接口由 cmd/pod-server 的调试端口（/debug/sse）暴露。
package sse

import (
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// 埋点默认阈值：超过阈值才算「慢」，避免正常路径产生日志。
const (
	// DefaultDebugSlowQueueWait 是「入队 → writer 出队」的慢阈值。
	DefaultDebugSlowQueueWait = 100 * time.Millisecond
	// DefaultDebugSlowWrite 是单帧「SetWriteDeadline + Write + Flush」的慢阈值。
	DefaultDebugSlowWrite = 100 * time.Millisecond
	// debugLogLimit 是每类慢事件最多打印多少条 Warn 日志（其余只计数，避免日志风暴）。
	debugLogLimit = 50
)

// DebugOptions 是 SSE 埋点开关（默认 nil 表示关闭）。
type DebugOptions struct {
	// SlowQueueWait 是「入队 → 出队」慢阈值（<=0 时用 DefaultDebugSlowQueueWait）。
	SlowQueueWait time.Duration
	// SlowWrite 是单帧写慢阈值（<=0 时用 DefaultDebugSlowWrite）。
	SlowWrite time.Duration
	// Logger 是慢事件日志（为 nil 时用 Hub 的 Logger）。
	Logger *slog.Logger
}

// withDefaults 补齐阈值与日志器。
func (o *DebugOptions) withDefaults(logger *slog.Logger) {
	if o.SlowQueueWait <= 0 {
		o.SlowQueueWait = DefaultDebugSlowQueueWait
	}
	if o.SlowWrite <= 0 {
		o.SlowWrite = DefaultDebugSlowWrite
	}
	if o.Logger == nil {
		o.Logger = logger
	}
}

// DebugStats 是埋点计数快照（/debug/sse 输出；全部为自进程启动以来的累计值）。
type DebugStats struct {
	// EnqueuedFrames 是入队的帧数（含心跳以外的所有实时帧）。
	EnqueuedFrames int64 `json:"enqueuedFrames"`
	// SlowQueueWait 是「入队 → 出队」超过阈值的帧数。
	SlowQueueWait int64 `json:"slowQueueWait"`
	// QueueWaitMaxMs 是观测到的最大队列等待（毫秒）。
	QueueWaitMaxMs float64 `json:"queueWaitMaxMs"`
	// SlowWrite 是单帧写超过阈值的帧数。
	SlowWrite int64 `json:"slowWrite"`
	// WriteMaxMs 是观测到的最大单次 Sink.Write 耗时（毫秒，不含 Flush）。
	WriteMaxMs float64 `json:"writeMaxMs"`
	// FlushMaxMs 是观测到的最大单次 Flush 耗时（毫秒）。
	FlushMaxMs float64 `json:"flushMaxMs"`
	// SetDeadlineMaxMs 是观测到的最大单次 SetWriteDeadline 耗时（毫秒）。
	SetDeadlineMaxMs float64 `json:"setDeadlineMaxMs"`
}

// debugMetrics 是原子计数（无锁、低开销；仅在 Debug != nil 时被写入）。
type debugMetrics struct {
	enqueued      atomic.Int64
	slowQueueWait atomic.Int64
	queueWaitMax  atomic.Int64
	slowWrite     atomic.Int64
	writeMax      atomic.Int64
	flushMax      atomic.Int64
	deadlineMax   atomic.Int64

	// logOnce 控制每类慢事件只打印前 debugLogLimit 条 Warn。
	logOnceMu     sync.Mutex
	queueWaitLogs int
	writeLogs     int
}

// storeMax 用 CAS 把 nanoseconds 更新为当前最大值。
func storeMax(target *atomic.Int64, nanoseconds int64) {
	for {
		current := target.Load()
		if nanoseconds <= current || target.CompareAndSwap(current, nanoseconds) {
			return
		}
	}
}

// allowQueueWaitLog 判断本次慢队列等待是否还要打印日志（前 debugLogLimit 条）。
func (m *debugMetrics) allowQueueWaitLog() bool {
	m.logOnceMu.Lock()
	defer m.logOnceMu.Unlock()
	if m.queueWaitLogs >= debugLogLimit {
		return false
	}
	m.queueWaitLogs++
	return true
}

// allowWriteLog 判断本次慢写是否还要打印日志（前 debugLogLimit 条）。
func (m *debugMetrics) allowWriteLog() bool {
	m.logOnceMu.Lock()
	defer m.logOnceMu.Unlock()
	if m.writeLogs >= debugLogLimit {
		return false
	}
	m.writeLogs++
	return true
}

// DebugEnabled 返回 Hub 是否开启排障埋点。
func (h *Hub) DebugEnabled() bool { return h.debug != nil }

// DebugStats 返回埋点计数快照；未开启时返回零值。
func (h *Hub) DebugStats() DebugStats {
	if h.dbg == nil {
		return DebugStats{}
	}
	return DebugStats{
		EnqueuedFrames:   h.dbg.enqueued.Load(),
		SlowQueueWait:    h.dbg.slowQueueWait.Load(),
		QueueWaitMaxMs:   float64(h.dbg.queueWaitMax.Load()) / float64(time.Millisecond),
		SlowWrite:        h.dbg.slowWrite.Load(),
		WriteMaxMs:       float64(h.dbg.writeMax.Load()) / float64(time.Millisecond),
		FlushMaxMs:       float64(h.dbg.flushMax.Load()) / float64(time.Millisecond),
		SetDeadlineMaxMs: float64(h.dbg.deadlineMax.Load()) / float64(time.Millisecond),
	}
}

// recordEnqueue 记录一次入队（仅埋点开启时）。
func (c *Conn) recordEnqueue() time.Time {
	if c.hub.dbg == nil {
		return time.Time{}
	}
	c.hub.dbg.enqueued.Add(1)
	return c.hub.now()
}

// recordQueueWait 记录「入队 → 出队」耗时；超过阈值时计数并按上限打印日志。
func (c *Conn) recordQueueWait(enqueuedAt time.Time, queueFrames int, class FrameClass) {
	if c.hub.dbg == nil || enqueuedAt.IsZero() {
		return
	}
	wait := c.hub.now().Sub(enqueuedAt)
	nanoseconds := wait.Nanoseconds()
	if nanoseconds <= 0 {
		return
	}
	storeMax(&c.hub.dbg.queueWaitMax, nanoseconds)
	if wait < c.hub.debug.SlowQueueWait {
		return
	}
	c.hub.dbg.slowQueueWait.Add(1)
	if !c.hub.dbg.allowQueueWaitLog() {
		return
	}
	c.hub.debug.Logger.Warn("sse 慢队列等待（入队→出队）",
		"conn_id", c.id, "queue_frames", queueFrames, "class", int(class),
		"wait_ms", float64(nanoseconds)/float64(time.Millisecond))
}

// recordWriteStages 记录单帧写的分段耗时（SetWriteDeadline / Write / Flush），
// 超过 SlowWrite 时计数并打印前 debugLogLimit 条日志。
func (c *Conn) recordWriteStages(deadline, write, flush time.Duration, frameBytes int) {
	if c.hub.dbg == nil {
		return
	}
	storeMax(&c.hub.dbg.deadlineMax, deadline.Nanoseconds())
	storeMax(&c.hub.dbg.writeMax, write.Nanoseconds())
	storeMax(&c.hub.dbg.flushMax, flush.Nanoseconds())
	total := deadline + write + flush
	if total < c.hub.debug.SlowWrite {
		return
	}
	c.hub.dbg.slowWrite.Add(1)
	if !c.hub.dbg.allowWriteLog() {
		return
	}
	c.hub.debug.Logger.Warn("sse 慢写帧（SetDeadline/Write/Flush）",
		"conn_id", c.id, "frame_bytes", frameBytes,
		"set_deadline_ms", float64(deadline.Nanoseconds())/float64(time.Millisecond),
		"write_ms", float64(write.Nanoseconds())/float64(time.Millisecond),
		"flush_ms", float64(flush.Nanoseconds())/float64(time.Millisecond),
		"total_ms", float64(total.Nanoseconds())/float64(time.Millisecond))
}
