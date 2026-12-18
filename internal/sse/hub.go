// Package sse 实现 Pod App 服务端 SSE 下行通道：连接注册/注销、按账号/设备/harness 索引与
// 订阅过滤、每连接有界队列与背压、15s 注释心跳、连接上限、优雅关闭，以及重连补发与实时帧的
// 顺序衔接。
//
// # 边界（S1 §6.2、S3 §2.1/§14.3）
//
//   - sse 不判 ACL、不查业务库：消息目标集合（账号/agent）由 domain 计算后传入；补发消息由注入的
//     ReplaySource 读取（replay.go）。本包只做注册/过滤/入队/写流。
//   - 本包不出现 net/http：单连接写端抽象为 Sink，*http.ResponseWriter 的适配在 api 层
//     （api/stream_handler.go），测试用内存 Sink。
//   - 单实例：连接表/队列/水位只在进程内存；重启全部断连，由客户端带 since 重连恢复（S3 §1-7）。
//
// # 并发与所有权（S3 §3.3/§3.4/§14）
//
//   - Hub 索引与计数由 Hub.mu 保护，只做增删查；广播先快照目标、释放锁后再入队
//     （不持 Hub.mu 做 marshal/入队/IO）。
//   - 每连接队列/水位/状态由 Conn.mu 保护；入队非阻塞，发布路径绝不为单连接等待。
//   - 下行写端任一时刻只有一个所有者：握手阶段是 handler（Conn.WriteHandshake，串行调用），
//     补发完成后经 Conn.Handoff 移交给唯一 writer goroutine；移交后 handler 不再写。
//   - 锁不嵌套：Hub.mu 与 Conn.mu 不同时持有（例外：UpdateHarnessAgents 按 S3 固定锁序
//     Hub.mu → Conn.mu），任何路径禁止反向。
//
// # 背压（S3 §3.3）
//
//   - 每连接队列双上限（默认 256 帧 / 512 KiB），全局队列字节预算 64 MiB（部署常量）。
//   - 帧分两级：typing 可丢（E 类），其余不可丢（L 类）。超过 70% 水位后只丢 E 类；达到硬上限
//     且丢 E 类仍腾不出空间 → 推 closed{slow_consumer} 后断开。
//   - 全局预算超限时优先断开队列占用最大（且最久未消费）的连接，防 500 连接极端叠加。
package sse

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// 连接类别（草案 §5.1：app=设备连接，harness=桥接连接）。
const (
	// RoleApp 是 app（设备）连接，接收其账号为成员的会话帧。
	RoleApp Role = "app"
	// RoleHarness 是 harness（桥接）连接，只接收其承载 agent 为成员的会话帧。
	RoleHarness Role = "harness"
)

// 部署常量与协议冻结默认值。
const (
	// DefaultQueueFrames / DefaultQueueBytes 是每连接队列初始值（S3 §3.3，配置可调）。
	DefaultQueueFrames = 256
	// DefaultQueueBytes 是每连接队列字节上限（512 KiB）。
	DefaultQueueBytes int64 = 512 << 10
	// DefaultGlobalQueueBytes 是全局队列字节预算（S3 §3.3，部署常量非协议）。
	DefaultGlobalQueueBytes int64 = 64 << 20
	// DefaultDropWatermark 是丢 E 类帧的水位（超过 70% 只丢 typing）。
	DefaultDropWatermark = 0.70

	// DefaultMaxAppPerAccount / DefaultMaxAppPerDevice / DefaultMaxPerHarness 是协议冻结的连接
	// 上限（草案 §0.2-3/§5.1：10/2/2，harness 不占 app 配额，不得由配置改写）。
	DefaultMaxAppPerAccount = 10
	// DefaultMaxAppPerDevice 是每设备 app 连接上限（2）。
	DefaultMaxAppPerDevice = 2
	// DefaultMaxPerHarness 是每 harness 并发连接上限（2，用于重连重叠）。
	DefaultMaxPerHarness = 2
	// DefaultMaxTotalConns 是全局连接硬顶（部署常量非协议，示例 1200 > 500 目标留余量）。
	DefaultMaxTotalConns = 1200

	// DefaultHeartbeatInterval 是注释心跳间隔（约定 §1：15s）。
	DefaultHeartbeatInterval = 15 * time.Second
	// DefaultWriteTimeout 是单次写的 deadline（S3 §3.4：10s，不设全局 WriteTimeout）。
	DefaultWriteTimeout = 10 * time.Second
	// DefaultHandshakeTimeout 是握手（含补发）总预算（S3 §3.1：5s）。
	DefaultHandshakeTimeout = 5 * time.Second
	// DefaultCloseBudget 是关闭时写 closed 帧的预算（S3 §3.5：1s）。
	DefaultCloseBudget = time.Second
	// DefaultShutdownBudget 是优雅退出等待全部连接刷出的预算（S3 §3.6：3s）。
	DefaultShutdownBudget = 3 * time.Second

	// DefaultReplayFramesTotal / DefaultReplayBytesTotal 是补发全局护栏（S3 §10.4 部署常量）。
	DefaultReplayFramesTotal = 3000
	// DefaultReplayBytesTotal 是单次连接补发总字节护栏（4 MiB）。
	DefaultReplayBytesTotal int64 = 4 << 20
)

// 连接相关错误：由 api 层映射为协议错误码（不写 closed 帧）。
var (
	// ErrLimitReached 表示连接数达到协议冻结上限或全局硬顶 → 429 too_many_connections。
	ErrLimitReached = errors.New("sse: 连接数超限")
	// ErrHubClosed 表示 Hub 已进入优雅退出，不再接受新连接 → 503 unavailable。
	ErrHubClosed = errors.New("sse: hub 已关闭")
	// ErrInvalidPrincipal 表示连接身份字段不全（正常应由鉴权中间件保证）→ 401 invalid_token。
	ErrInvalidPrincipal = errors.New("sse: 连接身份非法")
	// ErrWriterHandedOff 表示写权已移交 writer goroutine，handler 不得再直写。
	ErrWriterHandedOff = errors.New("sse: 写权已移交 writer")
	// ErrConnClosing 表示连接正在关闭（closed 帧已排队）。
	ErrConnClosing = errors.New("sse: 连接正在关闭")
	// ErrConnClosed 表示连接已注销。
	ErrConnClosed = errors.New("sse: 连接已关闭")
)

// Role 是 SSE 连接类别。
type Role string

// valid 判断连接类别是否合法。
func (r Role) valid() bool {
	return r == RoleApp || r == RoleHarness
}

// Principal 是已鉴权的连接身份：token 解析/校验在 auth 中间件完成，sse 只接收结论。
type Principal struct {
	// AccountID 是 token 绑定的账号（u{n}）。
	AccountID string
	// DeviceID 是 token 绑定的设备（d{n}）；app 与 harness 都绑设备（草案 §8.2）。
	DeviceID string
	// Role 是连接类别。
	Role Role
	// HarnessID 仅 RoleHarness 非空（h{n}）。
	HarnessID string
	// TokenID 是 token 流水号/摘要，用于单 token 吊销时按 byToken 索引断连（S4 §2.5）。
	TokenID string
	// Agents 是 harness 当前 attached 的 agent（a{n}），用于 hello.agents[] 与订阅过滤；app 为空。
	Agents []string
}

// validate 校验身份字段完整性。
func (p Principal) validate() error {
	if p.AccountID == "" || p.DeviceID == "" || !p.Role.valid() {
		return fmt.Errorf("%w：accountId/deviceId/role 不全", ErrInvalidPrincipal)
	}
	if p.Role == RoleHarness && p.HarnessID == "" {
		return fmt.Errorf("%w：harness 连接缺少 harnessId", ErrInvalidPrincipal)
	}
	return nil
}

// Sink 是单连接下行写端（api 层用 *http.ResponseWriter 适配；测试用内存实现）。
// 任一时刻只允许一个 goroutine 调用（握手期 handler，Handoff 后 writer）。
type Sink interface {
	// Write 写原始字节（完整帧或心跳注释行）。
	Write(p []byte) (int, error)
	// Flush 立即下发已写字节。
	Flush() error
	// SetWriteDeadline 设置本次写 deadline；不支持 deadline 的实现应返回 nil。
	SetWriteDeadline(t time.Time) error
}

// Limits 是连接数上限（协议冻结 10/2/2 + 部署硬顶）。
type Limits struct {
	// MaxAppPerAccount 是每账号 app 连接上限（协议 10）。
	MaxAppPerAccount int
	// MaxAppPerDevice 是每设备 app 连接上限（协议 2）。
	MaxAppPerDevice int
	// MaxPerHarness 是每 harness 并发连接上限（协议 2，重连重叠用）。
	MaxPerHarness int
	// MaxTotal 是全局连接硬顶（部署常量；0 表示不限制）。
	MaxTotal int
}

// QueueLimits 是每连接/全局队列上限（S3 §3.3）。
type QueueLimits struct {
	// MaxFrames 是每连接帧数上限。
	MaxFrames int
	// MaxBytes 是每连接字节上限。
	MaxBytes int64
	// GlobalMaxBytes 是全局队列字节预算（0 表示不限制）。
	GlobalMaxBytes int64
	// DropWatermark 是丢弃 E 类帧的水位比例（0,1]。
	DropWatermark float64
}

// ReplayLimits 是补发全局护栏（S3 §10.4 部署常量）。
type ReplayLimits struct {
	// MaxFramesTotal 是单次连接补发总帧数护栏。
	MaxFramesTotal int
	// MaxBytesTotal 是单次连接补发总字节护栏。
	MaxBytesTotal int64
}

// Config 是 Hub 的运行参数；零值字段由 withDefaults 填默认值（协议冻结值不得改写）。
type Config struct {
	// Limits 是连接数上限。
	Limits Limits
	// Queue 是队列与背压参数。
	Queue QueueLimits
	// Replay 是补发全局护栏。
	Replay ReplayLimits
	// HeartbeatInterval 是注释心跳间隔（默认 15s）。
	HeartbeatInterval time.Duration
	// WriteTimeout 是单次写 deadline（默认 10s）。
	WriteTimeout time.Duration
	// HandshakeTimeout 是握手（hello+补发）总预算（默认 5s）。
	HandshakeTimeout time.Duration
	// ShutdownBudget 是优雅退出刷出预算（默认 3s）。
	ShutdownBudget time.Duration
	// Now 是时钟注入点（测试用）；为空时使用 time.Now。
	Now func() time.Time
	// Logger 是结构化日志；为空时使用 slog.Default()。
	Logger *slog.Logger
	// Debug 是默认关闭的排障埋点（nil=关闭）；服务端由 POD_DEBUG_SSE=1 装配，
	// 生产默认不记录任何额外时间戳、不产生日志（见 debug.go）。
	Debug *DebugOptions
}

// withDefaults 补齐零值字段；协议冻结值（10/2/2、15s、500）不允许通过配置绕过。
func (c Config) withDefaults() Config {
	if c.Limits.MaxAppPerAccount <= 0 {
		c.Limits.MaxAppPerAccount = DefaultMaxAppPerAccount
	}
	if c.Limits.MaxAppPerDevice <= 0 {
		c.Limits.MaxAppPerDevice = DefaultMaxAppPerDevice
	}
	if c.Limits.MaxPerHarness <= 0 {
		c.Limits.MaxPerHarness = DefaultMaxPerHarness
	}
	if c.Limits.MaxTotal <= 0 {
		c.Limits.MaxTotal = DefaultMaxTotalConns
	}
	if c.Queue.MaxFrames <= 0 {
		c.Queue.MaxFrames = DefaultQueueFrames
	}
	if c.Queue.MaxBytes <= 0 {
		c.Queue.MaxBytes = DefaultQueueBytes
	}
	if c.Queue.GlobalMaxBytes <= 0 {
		c.Queue.GlobalMaxBytes = DefaultGlobalQueueBytes
	}
	if c.Queue.DropWatermark <= 0 || c.Queue.DropWatermark > 1 {
		c.Queue.DropWatermark = DefaultDropWatermark
	}
	if c.Replay.MaxFramesTotal <= 0 {
		c.Replay.MaxFramesTotal = DefaultReplayFramesTotal
	}
	if c.Replay.MaxBytesTotal <= 0 {
		c.Replay.MaxBytesTotal = DefaultReplayBytesTotal
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = DefaultHeartbeatInterval
	}
	if c.WriteTimeout <= 0 {
		c.WriteTimeout = DefaultWriteTimeout
	}
	if c.HandshakeTimeout <= 0 {
		c.HandshakeTimeout = DefaultHandshakeTimeout
	}
	if c.ShutdownBudget <= 0 {
		c.ShutdownBudget = DefaultShutdownBudget
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
}

// hubMetrics 是 Hub 的计数指标（原子，无外部观测依赖；/readyz 与 /metrics 集成时读取）。
type hubMetrics struct {
	connects         atomic.Int64
	publishedFrames  atomic.Int64
	droppedEphemeral atomic.Int64
	droppedReliable  atomic.Int64
	droppedStale     atomic.Int64
	slowConsumers    atomic.Int64
	closedFrames     atomic.Int64
	replayTruncated  atomic.Int64
}

// Stats 是 Hub 的只读快照（供 /readyz 的 sse 检查与指标导出）。
type Stats struct {
	Connections        int
	AppConnections     int
	HarnessConnections int
	QueuedBytes        int64
	PublishedFrames    int64
	DroppedEphemeral   int64
	DroppedReliable    int64
	DroppedStale       int64
	SlowConsumers      int64
	ClosedFrames       int64
	ReplayTruncated    int64
}

// OnlineCounts 是在线连接数快照。
type OnlineCounts struct {
	Total   int
	App     int
	Harness int
}

// Hub 是进程内 SSE 连接管理与广播中心。
type Hub struct {
	cfg   Config
	log   *slog.Logger
	now   func() time.Time
	debug *DebugOptions
	dbg   *debugMetrics

	mu         sync.RWMutex
	conns      map[*Conn]struct{}
	byAccount  map[string]map[*Conn]struct{}
	byDevice   map[string]map[*Conn]struct{}
	byHarness  map[string]map[*Conn]struct{}
	byToken    map[string]map[*Conn]struct{}
	byAgent    map[string]map[*Conn]struct{}
	appOfAcct  map[string]int
	appOfDev   map[string]int
	connsOfHrn map[string]int
	appConns   int
	harnessCon int
	closed     bool

	nextID      atomic.Uint64
	globalBytes atomic.Int64
	metrics     hubMetrics
}

// New 构造 Hub；cfg 零值字段按协议冻结默认值补齐。
func New(cfg Config) *Hub {
	cfg = cfg.withDefaults()
	hub := &Hub{
		cfg:        cfg,
		log:        cfg.Logger,
		now:        cfg.Now,
		conns:      make(map[*Conn]struct{}),
		byAccount:  make(map[string]map[*Conn]struct{}),
		byDevice:   make(map[string]map[*Conn]struct{}),
		byHarness:  make(map[string]map[*Conn]struct{}),
		byToken:    make(map[string]map[*Conn]struct{}),
		byAgent:    make(map[string]map[*Conn]struct{}),
		appOfAcct:  make(map[string]int),
		appOfDev:   make(map[string]int),
		connsOfHrn: make(map[string]int),
	}
	if cfg.Debug != nil {
		options := *cfg.Debug
		options.withDefaults(cfg.Logger)
		hub.debug = &options
		hub.dbg = &debugMetrics{}
	}
	return hub
}

// HandshakeTimeout 返回握手总预算，供 api 层限制 hello+补发耗时（S3 §3.1）。
func (h *Hub) HandshakeTimeout() time.Duration { return h.cfg.HandshakeTimeout }

// HeartbeatInterval 返回注释心跳间隔（供 api 层文档/测试断言）。
func (h *Hub) HeartbeatInterval() time.Duration { return h.cfg.HeartbeatInterval }

// Closed 返回 Hub 是否已进入优雅退出（不再接受新连接）。
func (h *Hub) Closed() bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.closed
}

// Register 占用连接配额并登记连接（S3 §3.1；先原子占配额再登记）。
//
// 返回的 *Conn 处于握手阶段：只有 handler 可以调用 WriteHandshake/AbortHandshake，补发完成后
// 必须调用 Handoff 移交写权。失败返回 ErrLimitReached（429）/ErrHubClosed（503）/
// ErrInvalidPrincipal（401），由 api 层映射。
func (h *Hub) Register(ctx context.Context, principal Principal, sink Sink) (*Conn, error) {
	if err := principal.validate(); err != nil {
		return nil, err
	}
	if sink == nil {
		return nil, errors.New("sse: Register: sink 不能为 nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	agents := make(map[string]struct{}, len(principal.Agents))
	for _, agentID := range principal.Agents {
		if agentID != "" {
			agents[agentID] = struct{}{}
		}
	}

	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil, ErrHubClosed
	}
	if err := h.checkLimitsLocked(principal); err != nil {
		h.mu.Unlock()
		return nil, err
	}
	connCtx, cancel := context.WithCancel(ctx)
	conn := &Conn{
		hub:       h,
		id:        h.nextID.Add(1),
		principal: principal,
		agents:    agents,
		ctx:       connCtx,
		cancel:    cancel,
		sink:      sink,
		done:      make(chan struct{}),
		notify:    make(chan struct{}, 1),
		state:     stateOpen,
		watermark: make(map[string]int64),
	}
	h.conns[conn] = struct{}{}
	h.indexConnLocked(conn)
	h.mu.Unlock()

	h.metrics.connects.Add(1)
	h.log.Debug("sse 连接注册", "conn_id", conn.id, "account_id", principal.AccountID,
		"role", string(principal.Role), "device_id", principal.DeviceID, "harness_id", principal.HarnessID)
	return conn, nil
}

// checkLimitsLocked 在 Hub.mu 写锁内判定连接上限（S3 §3.2：10/2/2 + 部署硬顶）。
func (h *Hub) checkLimitsLocked(principal Principal) error {
	limits := h.cfg.Limits
	if limits.MaxTotal > 0 && len(h.conns) >= limits.MaxTotal {
		return fmt.Errorf("%w：全局连接数达到硬顶 %d", ErrLimitReached, limits.MaxTotal)
	}
	if principal.Role == RoleHarness {
		if limits.MaxPerHarness > 0 && h.connsOfHrn[principal.HarnessID] >= limits.MaxPerHarness {
			return fmt.Errorf("%w：harness %s 并发连接达到 %d",
				ErrLimitReached, principal.HarnessID, limits.MaxPerHarness)
		}
		return nil
	}
	if limits.MaxAppPerAccount > 0 && h.appOfAcct[principal.AccountID] >= limits.MaxAppPerAccount {
		return fmt.Errorf("%w：账号 %s 的 app 连接达到 %d",
			ErrLimitReached, principal.AccountID, limits.MaxAppPerAccount)
	}
	if limits.MaxAppPerDevice > 0 &&
		h.appOfDev[deviceIndexKey(principal.AccountID, principal.DeviceID)] >= limits.MaxAppPerDevice {
		return fmt.Errorf("%w：设备 %s 的 app 连接达到 %d",
			ErrLimitReached, principal.DeviceID, limits.MaxAppPerDevice)
	}
	return nil
}

// indexConnLocked 把连接写入各索引并更新计数（Hub.mu 写锁内调用）。
func (h *Hub) indexConnLocked(conn *Conn) {
	principal := conn.principal
	indexAdd(h.byAccount, principal.AccountID, conn)
	indexAdd(h.byDevice, deviceIndexKey(principal.AccountID, principal.DeviceID), conn)
	if principal.TokenID != "" {
		indexAdd(h.byToken, principal.TokenID, conn)
	}
	if principal.Role == RoleHarness {
		indexAdd(h.byHarness, principal.HarnessID, conn)
		for agentID := range conn.agents {
			indexAdd(h.byAgent, agentID, conn)
		}
		h.connsOfHrn[principal.HarnessID]++
		h.harnessCon++
		return
	}
	h.appOfAcct[principal.AccountID]++
	h.appOfDev[deviceIndexKey(principal.AccountID, principal.DeviceID)]++
	h.appConns++
}

// unindexConnLocked 从各索引移除连接并更新计数（Hub.mu 写锁内调用）。
func (h *Hub) unindexConnLocked(conn *Conn) {
	principal := conn.principal
	indexRemove(h.byAccount, principal.AccountID, conn)
	indexRemove(h.byDevice, deviceIndexKey(principal.AccountID, principal.DeviceID), conn)
	if principal.TokenID != "" {
		indexRemove(h.byToken, principal.TokenID, conn)
	}
	if principal.Role == RoleHarness {
		indexRemove(h.byHarness, principal.HarnessID, conn)
		for agentID := range conn.agentsCopy() {
			indexRemove(h.byAgent, agentID, conn)
		}
		if h.connsOfHrn[principal.HarnessID] > 1 {
			h.connsOfHrn[principal.HarnessID]--
		} else {
			delete(h.connsOfHrn, principal.HarnessID)
		}
		if h.harnessCon > 0 {
			h.harnessCon--
		}
		return
	}
	decrementCounter(h.appOfAcct, principal.AccountID)
	decrementCounter(h.appOfDev, deviceIndexKey(principal.AccountID, principal.DeviceID))
	if h.appConns > 0 {
		h.appConns--
	}
}

// Unregister 幂等注销连接：释放队列字节、移除索引/配额、取消 ctx 并关闭 Done 通道。
// handler 与 writer goroutine 都会调用；重复调用无副作用。
func (h *Hub) Unregister(conn *Conn) {
	if conn == nil {
		return
	}
	conn.unregisterOnce.Do(func() {
		conn.mu.Lock()
		conn.unregistered = true
		released := conn.clearQueueLocked()
		conn.state = stateClosed
		conn.mu.Unlock()
		if released > 0 {
			h.globalBytes.Add(-released)
		}
		conn.cancel()

		h.mu.Lock()
		if _, registered := h.conns[conn]; registered {
			delete(h.conns, conn)
			h.unindexConnLocked(conn)
		}
		h.mu.Unlock()

		close(conn.done)
	})
}

// 广播路由输入（由 domain 计算后传入；Hub 不查库、不判 ACL）。

// MessageRouting 是一条已提交消息的投递路由（S3 §4.1）。
// 调用方（domain）负责按会话串行发布（S3 §4.3）：提交事务后仍在会话发布临界区内调用
// PublishMessage，保证同会话入队顺序与 seq 一致。
type MessageRouting struct {
	// ConversationID 是会话 ID。
	ConversationID string
	// Seq 是会话内严格递增序号，用于客户端去重与补发/实时水位。
	Seq int64
	// Sender 是发送者投影，仅用于诊断与 harness 去自回声的兜底判定。
	Sender SenderRef
	// AccountIDs 是会话内 account 成员账号；其全部 app 连接为投递目标。
	AccountIDs []string
	// AgentIDs 是会话内 agent 成员；其归属 harness 的活连接为投递目标（同一 harness 只投一条）。
	AgentIDs []string
	// ExcludeConnID 是发起本次 HTTP 请求的连接（app 发送时跳过，S3 §4.1）。
	ExcludeConnID uint64
	// ExcludeDeviceID 是发起请求的 app 设备（v4: app 发送时跳过该设备的全部 app 连接；
	// HTTP 入口只有 device 粒度，无 SSE connId；同账号其它设备照常收）。
	ExcludeDeviceID string
	// ExcludeHarnessID 是发送方 harness（harness 发送时跳过其全部连接，A7 去自身回显）。
	ExcludeHarnessID string
}

// ReadRouting 是已读回执的广播路由（草案 §4.6：同账号其它 app 连接，排除发起设备，不下发 harness）。
type ReadRouting struct {
	// AccountID 是产生回执的账号。
	AccountID string
	// ConversationID 是会话 ID。
	ConversationID string
	// ReadSeq 是推进后的已读水位。
	ReadSeq int64
	// DeviceID 是发起设备（排除该设备全部 app 连接）。
	DeviceID string
	// At 是服务端毫秒时间。
	At int64
}

// TypingRouting 是输入中提示的广播路由（草案 §4.7：同会话其它 app 连接，不含发送连接与 harness）。
type TypingRouting struct {
	// ConversationID 是会话 ID。
	ConversationID string
	// Member 是输入方成员引用。
	Member MemberRef
	// State 是 start/stop。
	State TypingState
	// ExpiresAt 是服务端毫秒过期时间（TTL 默认 5s）。
	ExpiresAt int64
	// AccountIDs 是会话内 account 成员账号。
	AccountIDs []string
	// ExcludeConnID 是发送请求的连接（不回发发送者）。
	ExcludeConnID uint64
	// ExcludeDeviceID 是发起请求的 app 设备（v4: 该设备的 app 连接不回显）。
	ExcludeDeviceID string
}

// appConnFilter 是 app 扇出时各发布入口的过滤差异（零值 = 全部 app）。
type appConnFilter struct {
	excludeConnID   uint64
	excludeDeviceID string
}

// appTargets 返回 accountIDs 下所有 app 连接（去重）；调用方必须持 h.mu.RLock。
// 保留 accountIDs 的遍历顺序；不包含 harness 连接（byAgent 的 harness 分支由 messageTargets 另处理）。
func (h *Hub) appTargets(accountIDs []string, filter appConnFilter) map[*Conn]struct{} {
	seen := make(map[*Conn]struct{}, len(accountIDs))
	for _, accountID := range accountIDs {
		for conn := range h.byAccount[accountID] {
			if conn.principal.Role != RoleApp {
				continue
			}
			if filter.excludeConnID != 0 && conn.id == filter.excludeConnID {
				continue
			}
			if filter.excludeDeviceID != "" && conn.principal.DeviceID == filter.excludeDeviceID {
				continue
			}
			seen[conn] = struct{}{}
		}
	}
	return seen
}

// PublishMessage 广播一条新消息（实时或补发后加入扇出；S3 §4.4）。
// 帧只 marshal 一次，所有目标连接共享只读字节；入队非阻塞，不重试、不等待客户端 ACK。
// 返回成功入队的目标连接数。
func (h *Hub) PublishMessage(routing MessageRouting, message json.RawMessage) (int, error) {
	frame, err := NewMessageFrame(routing.ConversationID, message)
	if err != nil {
		return 0, err
	}
	return h.publish(frame, ClassReliable, routing.ConversationID, routing.Seq, h.messageTargets(routing))
}

// PublishRead 广播 read 帧：只投同账号其它 app 连接（排除发起设备；不下发 harness，A7）。
func (h *Hub) PublishRead(routing ReadRouting) (int, error) {
	frame := NewReadFrame(routing.ConversationID, routing.ReadSeq, routing.DeviceID, routing.At)
	h.mu.RLock()
	seen := h.appTargets([]string{routing.AccountID}, appConnFilter{excludeDeviceID: routing.DeviceID})
	h.mu.RUnlock()
	return h.publish(frame, ClassReliable, "", 0, connSet(seen))
}

// PublishTyping 广播 typing 帧（E 类可丢）：只投同会话其它 app 连接（不回发发送连接、不下发
// harness，A7）。与消息帧共用同一过滤口径。
func (h *Hub) PublishTyping(routing TypingRouting) (int, error) {
	frame, err := NewTypingFrame(routing.ConversationID, routing.Member, routing.State, routing.ExpiresAt)
	if err != nil {
		return 0, err
	}
	h.mu.RLock()
	seen := h.appTargets(routing.AccountIDs, appConnFilter{excludeConnID: routing.ExcludeConnID, excludeDeviceID: routing.ExcludeDeviceID})
	h.mu.RUnlock()
	return h.publish(frame, ClassEphemeral, "", 0, connSet(seen))
}

// PublishState 广播 state 帧：投受影响账号的 app + harness 连接（草案 §5.2/§9）。
func (h *Hub) PublishState(accountIDs []string, rev int64, reason StateReason) (int, error) {
	frame, err := NewStateFrame(rev, reason)
	if err != nil {
		return 0, err
	}
	h.mu.RLock()
	seen := make(map[*Conn]struct{}, len(accountIDs))
	for _, accountID := range accountIDs {
		for conn := range h.byAccount[accountID] {
			seen[conn] = struct{}{}
		}
	}
	h.mu.RUnlock()
	return h.publish(frame, ClassReliable, "", 0, connSet(seen))
}

// PublishAppState 广播 state 帧：只投受影响账号的 app 连接（不下发 harness）。
// 用于「删除 agent」：app 设备据 rev 刷新 agent 列表，但不得通知/扰动 harness 订阅（M4 §3.2）。
func (h *Hub) PublishAppState(accountIDs []string, rev int64, reason StateReason) (int, error) {
	frame, err := NewStateFrame(rev, reason)
	if err != nil {
		return 0, err
	}
	h.mu.RLock()
	seen := h.appTargets(accountIDs, appConnFilter{})
	h.mu.RUnlock()
	return h.publish(frame, ClassReliable, "", 0, connSet(seen))
}

// PublishFriend 广播 friend 帧（R2 预留）：只投相关账号的 app 连接（草案 §5.3/A7）。
func (h *Hub) PublishFriend(accountIDs []string, frame FriendFrame) (int, error) {
	h.mu.RLock()
	seen := h.appTargets(accountIDs, appConnFilter{})
	h.mu.RUnlock()
	return h.publish(frame, ClassReliable, "", 0, connSet(seen))
}

// PublishDeviceRequest 广播 pending 帧：只投相关账号的 app 连接。
func (h *Hub) PublishDeviceRequest(accountIDs []string, frame DeviceRequestFrame) (int, error) {
	h.mu.RLock()
	seen := h.appTargets(accountIDs, appConnFilter{})
	h.mu.RUnlock()
	return h.publish(frame, ClassReliable, "", 0, connSet(seen))
}

// publish 编码一次并投递到目标集合（目标为快照，调用时不持 Hub.mu）。
func (h *Hub) publish(frame Frame, class FrameClass, conversationID string, seq int64, targets []*Conn) (int, error) {
	encoded, err := EncodeFrame(frame)
	if err != nil {
		return 0, err
	}
	if len(encoded) > MaxFrameBytes {
		return 0, fmt.Errorf("sse: %s 帧超过单帧上限 %d 字节（实际 %d），拒绝投递",
			frame.FrameKind(), MaxFrameBytes, len(encoded))
	}
	delivered := 0
	for _, target := range targets {
		if target.enqueue(encoded, class, conversationID, seq) {
			delivered++
		}
	}
	return delivered, nil
}

// messageTargets 计算消息帧目标：account 成员的 app 连接 + agent 成员归属 harness 的连接。
func (h *Hub) messageTargets(routing MessageRouting) []*Conn {
	h.mu.RLock()
	defer h.mu.RUnlock()
	seen := h.appTargets(routing.AccountIDs, appConnFilter{excludeConnID: routing.ExcludeConnID, excludeDeviceID: routing.ExcludeDeviceID})
	for _, agentID := range routing.AgentIDs {
		for conn := range h.byAgent[agentID] {
			if routing.ExcludeHarnessID != "" && conn.principal.HarnessID == routing.ExcludeHarnessID {
				continue
			}
			seen[conn] = struct{}{}
		}
	}
	return connSet(seen)
}

// ConnFilter 是控制面断连的连接选择器（S3 §14.3 CloseBy）；空字段表示不限制该维度。
type ConnFilter struct {
	// AccountID 按账号匹配。
	AccountID string
	// DeviceID 按 token 绑定设备匹配（d{n} 全局唯一）。
	DeviceID string
	// HarnessID 按 harness 匹配。
	HarnessID string
	// TokenID 按 token 流水号/摘要匹配（单 token 吊销/轮换，S4 §2.5）。
	TokenID string
	// Role 非空时限定连接类别。
	Role Role
}

// matches 判断连接是否命中选择器。
func (f ConnFilter) matches(conn *Conn) bool {
	principal := conn.principal
	if f.AccountID != "" && principal.AccountID != f.AccountID {
		return false
	}
	if f.DeviceID != "" && principal.DeviceID != f.DeviceID {
		return false
	}
	if f.HarnessID != "" && principal.HarnessID != f.HarnessID {
		return false
	}
	if f.TokenID != "" && principal.TokenID != f.TokenID {
		return false
	}
	if f.Role != "" && principal.Role != f.Role {
		return false
	}
	return true
}

// CloseBy 按选择器关闭连接并推 closed{reason}（吊销/封禁/登出等控制面事件；
// 调用方必须先落库失效再调用，S3 §3.5）。返回命中的连接数。
func (h *Hub) CloseBy(filter ConnFilter, reason ClosedReason) int {
	if !reason.Valid() {
		h.log.Error("sse: CloseBy 收到非法 closed.reason，忽略", "reason", string(reason))
		return 0
	}
	h.mu.RLock()
	targets := make([]*Conn, 0, len(h.conns))
	for conn := range h.conns {
		if filter.matches(conn) {
			targets = append(targets, conn)
		}
	}
	h.mu.RUnlock()
	for _, conn := range targets {
		conn.Close(reason)
	}
	return len(targets)
}

// CloseAll 是优雅退出入口：拒绝新连接并给全部连接推 closed{reason}，最多等待 budget 刷出
// （S3 §3.6）。预算耗尽后强制注销剩余连接（写不出去就丢弃）。
func (h *Hub) CloseAll(reason ClosedReason, budget time.Duration) {
	if !reason.Valid() {
		reason = ClosedServerShutdown
	}
	if budget <= 0 {
		budget = h.cfg.ShutdownBudget
	}
	h.mu.Lock()
	h.closed = true
	targets := make([]*Conn, 0, len(h.conns))
	for conn := range h.conns {
		targets = append(targets, conn)
	}
	h.mu.Unlock()

	for _, conn := range targets {
		conn.Close(reason)
	}
	if len(targets) == 0 {
		return
	}
	deadline := time.NewTimer(budget)
	defer deadline.Stop()
	for _, conn := range targets {
		select {
		case <-conn.Done():
		case <-deadline.C:
			for _, remaining := range targets {
				h.Unregister(remaining)
			}
			return
		}
	}
}

// EndOlderHarnessConns 在 harness 新连接完成 hello+补发后静默结束同 harness 更早的连接
// （S3 §3.2 重连重叠：不推 closed 帧，重复帧由 harness 按 (conversationId,seq) 丢弃）。
func (h *Hub) EndOlderHarnessConns(conn *Conn) int {
	if conn == nil || conn.principal.Role != RoleHarness {
		return 0
	}
	h.mu.RLock()
	targets := make([]*Conn, 0, 2)
	for older := range h.byHarness[conn.principal.HarnessID] {
		if older != conn && older.id < conn.id {
			targets = append(targets, older)
		}
	}
	h.mu.RUnlock()
	for _, older := range targets {
		older.endQuietly()
	}
	return len(targets)
}

// UpdateHarnessAgents 在 attach/detach 后刷新某 harness 的订阅集（草案 §8.5）：重建其全部
// 连接的 agent 索引；state 帧由 domain 另行广播。返回受影响的连接数。
func (h *Hub) UpdateHarnessAgents(harnessID string, agentIDs []string) int {
	agents := make(map[string]struct{}, len(agentIDs))
	for _, agentID := range agentIDs {
		if agentID != "" {
			agents[agentID] = struct{}{}
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	conns := h.byHarness[harnessID]
	for conn := range conns {
		for agentID := range conn.agentsCopy() {
			indexRemove(h.byAgent, agentID, conn)
		}
		conn.mu.Lock()
		conn.agents = agents
		conn.mu.Unlock()
		for agentID := range agents {
			indexAdd(h.byAgent, agentID, conn)
		}
	}
	return len(conns)
}

// HasLiveHarnessConn 判断 harness 是否至少有一条活连接（online 组合判定的一项，P5 §2.4）。
func (h *Hub) HasLiveHarnessConn(harnessID string) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.byHarness[harnessID]) > 0
}

// OnlineDevices 返回账号当前有 app 连接的设备 ID（去重升序）。
func (h *Hub) OnlineDevices(accountID string) []string {
	h.mu.RLock()
	seen := make(map[string]struct{}, len(h.byAccount[accountID]))
	for conn := range h.byAccount[accountID] {
		if conn.principal.Role == RoleApp {
			seen[conn.principal.DeviceID] = struct{}{}
		}
	}
	h.mu.RUnlock()
	devices := connSetKeys(seen)
	sort.Strings(devices)
	return devices
}

// OnlineCounts 返回在线连接数快照。
func (h *Hub) OnlineCounts() OnlineCounts {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return OnlineCounts{Total: len(h.conns), App: h.appConns, Harness: h.harnessCon}
}

// Stats 返回 Hub 只读指标快照（/readyz 的 sse 检查可直接使用）。
func (h *Hub) Stats() Stats {
	h.mu.RLock()
	connections := len(h.conns)
	appConns := h.appConns
	harnessConns := h.harnessCon
	h.mu.RUnlock()
	return Stats{
		Connections:        connections,
		AppConnections:     appConns,
		HarnessConnections: harnessConns,
		QueuedBytes:        h.globalBytes.Load(),
		PublishedFrames:    h.metrics.publishedFrames.Load(),
		DroppedEphemeral:   h.metrics.droppedEphemeral.Load(),
		DroppedReliable:    h.metrics.droppedReliable.Load(),
		DroppedStale:       h.metrics.droppedStale.Load(),
		SlowConsumers:      h.metrics.slowConsumers.Load(),
		ClosedFrames:       h.metrics.closedFrames.Load(),
		ReplayTruncated:    h.metrics.replayTruncated.Load(),
	}
}

// enforceGlobalBudget 在全局队列字节超预算时断开占用最大的连接（S3 §3.3）。
func (h *Hub) enforceGlobalBudget() {
	limit := h.cfg.Queue.GlobalMaxBytes
	if limit <= 0 {
		return
	}
	for attempt := 0; attempt < 4; attempt++ {
		if h.globalBytes.Load() <= limit {
			return
		}
		victim := h.largestQueueConn()
		if victim == nil {
			return
		}
		h.metrics.slowConsumers.Add(1)
		victim.Close(ClosedSlowConsumer)
	}
}

// largestQueueConn 返回队列字节最大（同大小取最久未消费）的未关闭连接。
func (h *Hub) largestQueueConn() *Conn {
	h.mu.RLock()
	conns := make([]*Conn, 0, len(h.conns))
	for conn := range h.conns {
		conns = append(conns, conn)
	}
	h.mu.RUnlock()

	var (
		victim      *Conn
		victimBytes int64
		victimLast  time.Time
	)
	for _, conn := range conns {
		conn.mu.Lock()
		queuedBytes := conn.queueBytes
		lastDequeue := conn.lastDequeue
		open := conn.state == stateOpen && !conn.unregistered
		conn.mu.Unlock()
		if !open || queuedBytes <= 0 {
			continue
		}
		if victim == nil || queuedBytes > victimBytes ||
			(queuedBytes == victimBytes && lastDequeue.Before(victimLast)) {
			victim = conn
			victimBytes = queuedBytes
			victimLast = lastDequeue
		}
	}
	return victim
}

// connState 是单连接状态机：open → closing → closed（S3 §3.5）。
type connState int

const (
	// stateOpen 表示可入队、可握手写。
	stateOpen connState = iota
	// stateClosing 表示已停止入队，closed 帧排队等待刷出。
	stateClosing
	// stateClosed 表示已终止（写者退出/强制结束）。
	stateClosed
)

// queuedFrame 是队列中的一帧（共享只读字节 + 字节数 + 水位元数据）。
type queuedFrame struct {
	data           []byte
	class          FrameClass
	conversationID string
	seq            int64
	size           int64
	// enqueuedAt 是入队时刻（仅排障埋点开启时非零，用于计算「入队→出队」等待）。
	enqueuedAt time.Time
}

// Conn 是单条 SSE 连接：有界队列、水位、关闭状态与写循环。
type Conn struct {
	hub       *Hub
	id        uint64
	principal Principal
	agents    map[string]struct{}

	ctx    context.Context
	cancel context.CancelFunc
	sink   Sink
	done   chan struct{}

	mu            sync.Mutex
	state         connState
	closeReason   ClosedReason
	queue         []queuedFrame
	queueBytes    int64
	watermark     map[string]int64
	writerStarted bool
	unregistered  bool
	lastDequeue   time.Time
	lastEnqueue   time.Time

	notify         chan struct{}
	closeOnce      sync.Once
	unregisterOnce sync.Once
}

// ID 返回连接自增 ID（全局唯一，用于路由排除与日志）。
func (c *Conn) ID() uint64 { return c.id }

// Context 返回连接上下文（父为 HTTP 请求 ctx；注销时取消，可用于中断补发查询）。
func (c *Conn) Context() context.Context { return c.ctx }

// Done 在连接注销（索引移除、writer 退出）后关闭；handler 用它等待写权释放。
func (c *Conn) Done() <-chan struct{} { return c.done }

// Principal 返回连接身份副本。
func (c *Conn) Principal() Principal {
	principal := c.principal
	if len(principal.Agents) > 0 {
		principal.Agents = append([]string(nil), principal.Agents...)
	}
	return principal
}

// AccountID 返回连接所属账号。
func (c *Conn) AccountID() string { return c.principal.AccountID }

// DeviceID 返回连接绑定设备。
func (c *Conn) DeviceID() string { return c.principal.DeviceID }

// Role 返回连接类别。
func (c *Conn) Role() Role { return c.principal.Role }

// HarnessID 返回 harness ID（app 连接为空串）。
func (c *Conn) HarnessID() string { return c.principal.HarnessID }

// CloseReason 返回已记录的关闭原因（未关闭为空串）。
func (c *Conn) CloseReason() ClosedReason {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closeReason
}

// QueueFrames 返回当前队列帧数（测试/指标用）。
func (c *Conn) QueueFrames() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.queue)
}

// QueueBytes 返回当前队列字节数（测试/指标用）。
func (c *Conn) QueueBytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.queueBytes
}

// WriteHandshake 是握手阶段（writer 启动前）唯一允许的写入口，由 handler goroutine 串行调用。
// 连接正在关闭/已移交写权/已注销时返回错误，handler 应转 AbortHandshake 收尾。
func (c *Conn) WriteHandshake(frameBytes []byte) error {
	c.mu.Lock()
	if c.writerStarted {
		c.mu.Unlock()
		return ErrWriterHandedOff
	}
	if c.unregistered {
		c.mu.Unlock()
		return ErrConnClosed
	}
	if c.state != stateOpen {
		c.mu.Unlock()
		return ErrConnClosing
	}
	c.mu.Unlock()
	if len(frameBytes) == 0 {
		return nil
	}
	if err := c.writeFrameBytes(frameBytes); err != nil {
		return fmt.Errorf("sse: 握手写失败（conn=%d）: %w", c.id, err)
	}
	return nil
}

// Handoff 把写权移交给唯一 writer goroutine（补发完成、state{replay_complete} 写完后的交接点）。
// 之后 handler 只能等待 Done，不得再写。
func (c *Conn) Handoff() error {
	c.mu.Lock()
	if c.unregistered {
		c.mu.Unlock()
		return ErrConnClosed
	}
	if c.writerStarted {
		c.mu.Unlock()
		return ErrWriterHandedOff
	}
	c.writerStarted = true
	c.mu.Unlock()
	go c.writeLoop()
	return nil
}

// Close 幂等关闭连接（S3 §3.5：标记关闭 → 清队列 → 入队 closed 帧 → writer 写完 end）。
// closed 帧保证排在最后一条（清空积压，客户端按 reason 重连补拉）。
func (c *Conn) Close(reason ClosedReason) {
	if !reason.Valid() {
		c.hub.log.Error("sse: Close 收到非法 closed.reason，按 server_shutdown 处理",
			"reason", string(reason), "conn_id", c.id)
		reason = ClosedServerShutdown
	}
	c.closeOnce.Do(func() {
		frame, err := NewClosedFrame(reason, nil)
		if err != nil {
			c.hub.log.Error("sse: 构造 closed 帧失败", "conn_id", c.id, "err", err)
			return
		}
		encoded, err := EncodeFrame(frame)
		if err != nil {
			c.hub.log.Error("sse: 编码 closed 帧失败", "conn_id", c.id, "err", err)
			return
		}
		c.mu.Lock()
		if c.unregistered || c.state != stateOpen {
			c.mu.Unlock()
			return
		}
		c.state = stateClosing
		c.closeReason = reason
		released := c.clearQueueLocked()
		size := int64(len(encoded))
		c.queue = append(c.queue, queuedFrame{data: encoded, class: ClassReliable, size: size})
		c.queueBytes = size
		c.mu.Unlock()

		if released > 0 {
			c.hub.globalBytes.Add(-released)
		}
		c.hub.globalBytes.Add(size)
		c.hub.metrics.closedFrames.Add(1)
		c.signal()
	})
}

// AbortHandshake 在握手失败/被关闭时由 handler 调用：写权仍在 handler，若已有排队的 closed 帧
// 则尽力直写后注销；正常写失败等场景直接断流（不发 closed，S3 §12.2）。
func (c *Conn) AbortHandshake() {
	c.mu.Lock()
	if c.writerStarted || c.unregistered {
		c.mu.Unlock()
		return
	}
	closing := c.state == stateClosing
	pending := make([][]byte, 0, len(c.queue))
	for _, frame := range c.queue {
		pending = append(pending, frame.data)
	}
	released := c.clearQueueLocked()
	c.state = stateClosed
	c.mu.Unlock()
	if released > 0 {
		c.hub.globalBytes.Add(-released)
	}
	if closing {
		for _, data := range pending {
			if err := c.writeFrameBytes(data); err != nil {
				break
			}
		}
	}
	c.hub.Unregister(c)
}

// endQuietly 静默结束连接（harness 重连重叠替换旧连接）：不推 closed 帧、丢弃积压。
func (c *Conn) endQuietly() {
	c.mu.Lock()
	if c.unregistered || c.state == stateClosed {
		c.mu.Unlock()
		return
	}
	c.state = stateClosed
	released := c.clearQueueLocked()
	c.mu.Unlock()
	if released > 0 {
		c.hub.globalBytes.Add(-released)
	}
	c.cancel()
	c.signal()
}

// advanceWatermark 推进某会话的已发水位（补发直写后调用，供实时帧去重）。
func (c *Conn) advanceWatermark(conversationID string, seq int64) {
	if conversationID == "" || seq <= 0 {
		return
	}
	c.mu.Lock()
	if seq > c.watermark[conversationID] {
		c.watermark[conversationID] = seq
	}
	c.mu.Unlock()
}

// ownsAgent 判断 agent 是否由本 harness 承载（去自回声过滤用）。
func (c *Conn) ownsAgent(agentID string) bool {
	if agentID == "" {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.agents[agentID]
	return ok
}

// agentsCopy 返回承载 agent 集合的副本（内部自行加锁；索引重建时使用）。
func (c *Conn) agentsCopy() map[string]struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	agents := make(map[string]struct{}, len(c.agents))
	for agentID := range c.agents {
		agents[agentID] = struct{}{}
	}
	return agents
}

// signal 非阻塞唤醒 writer（通知通道容量 1，合并重复唤醒）。
func (c *Conn) signal() {
	select {
	case c.notify <- struct{}{}:
	default:
	}
}

// writeFrameBytes 是唯一真正写 Sink 的实现：每次写设置 deadline、写完 flush（S3 §3.4）。
// 排障埋点开启时额外记录 SetWriteDeadline / Write / Flush 分段耗时（生产默认分支不变）。
func (c *Conn) writeFrameBytes(data []byte) error {
	if c.hub.dbg == nil {
		if err := c.sink.SetWriteDeadline(c.hub.now().Add(c.hub.cfg.WriteTimeout)); err != nil {
			return err
		}
		if _, err := c.sink.Write(data); err != nil {
			return err
		}
		return c.sink.Flush()
	}
	deadlineStart := c.hub.now()
	if err := c.sink.SetWriteDeadline(c.hub.now().Add(c.hub.cfg.WriteTimeout)); err != nil {
		return err
	}
	writeStart := c.hub.now()
	if _, err := c.sink.Write(data); err != nil {
		return err
	}
	flushStart := c.hub.now()
	flushErr := c.sink.Flush()
	c.recordWriteStages(writeStart.Sub(deadlineStart), flushStart.Sub(writeStart),
		c.hub.now().Sub(flushStart), len(data))
	return flushErr
}

// enqueue 把已编码帧非阻塞入队（S3 §3.3）；返回 false 表示未入队（已关闭/丢帧/慢消费者）。
// 不持 Hub.mu；持 Conn.mu 只做内存操作，绝不持锁写 socket。
func (c *Conn) enqueue(data []byte, class FrameClass, conversationID string, seq int64) bool {
	limits := c.hub.cfg.Queue
	size := int64(len(data))
	dropAbove := int(float64(limits.MaxFrames) * limits.DropWatermark)
	if dropAbove <= 0 {
		dropAbove = 1
	}

	c.mu.Lock()
	if c.unregistered || c.state != stateOpen {
		c.mu.Unlock()
		c.hub.metrics.droppedReliable.Add(1)
		return false
	}
	overWatermark := len(c.queue)+1 > dropAbove ||
		c.queueBytes+size > int64(float64(limits.MaxBytes)*limits.DropWatermark)
	if class == ClassEphemeral {
		if overWatermark || len(c.queue)+1 > limits.MaxFrames || c.queueBytes+size > limits.MaxBytes {
			c.mu.Unlock()
			c.hub.metrics.droppedEphemeral.Add(1)
			return false
		}
	} else if len(c.queue)+1 > limits.MaxFrames || c.queueBytes+size > limits.MaxBytes {
		// 硬上限：先丢可丢帧（E 类）腾空间；腾不出 → 判慢消费者（S3 §3.3）。
		c.dropEphemeralLocked()
		if len(c.queue)+1 > limits.MaxFrames || c.queueBytes+size > limits.MaxBytes {
			c.mu.Unlock()
			c.hub.metrics.droppedReliable.Add(1)
			c.hub.metrics.slowConsumers.Add(1)
			c.Close(ClosedSlowConsumer)
			return false
		}
	}
	c.queue = append(c.queue, queuedFrame{
		data: data, class: class, conversationID: conversationID, seq: seq, size: size,
		enqueuedAt: c.recordEnqueue(),
	})
	c.queueBytes += size
	c.lastEnqueue = c.hub.now()
	c.mu.Unlock()

	c.hub.metrics.publishedFrames.Add(1)
	c.hub.globalBytes.Add(size)
	c.hub.enforceGlobalBudget()
	c.signal()
	return true
}

// dropEphemeralLocked 丢弃队列中的全部 E 类帧（调用方持 c.mu），返回释放的字节数。
func (c *Conn) dropEphemeralLocked() int64 {
	if len(c.queue) == 0 {
		return 0
	}
	kept := c.queue[:0]
	var droppedBytes int64
	dropped := int64(0)
	for _, frame := range c.queue {
		if frame.class == ClassEphemeral {
			droppedBytes += frame.size
			dropped++
			continue
		}
		kept = append(kept, frame)
	}
	c.queue = kept
	c.queueBytes -= droppedBytes
	if dropped > 0 {
		c.hub.metrics.droppedEphemeral.Add(dropped)
	}
	if droppedBytes > 0 {
		c.hub.globalBytes.Add(-droppedBytes)
	}
	return droppedBytes
}

// clearQueueLocked 清空队列并返回释放字节数（调用方负责从全局预算扣减）。
func (c *Conn) clearQueueLocked() int64 {
	released := c.queueBytes
	c.queue = nil
	c.queueBytes = 0
	return released
}

// writeLoop 是 Handoff 之后唯一的写者：先刷队列，再在空闲时写心跳；关闭时刷完 closed 帧退出。
func (c *Conn) writeLoop() {
	defer c.hub.Unregister(c)
	ticker := time.NewTicker(c.hub.cfg.HeartbeatInterval)
	defer ticker.Stop()

	for {
		c.mu.Lock()
		unregistered := c.unregistered
		state := c.state
		queued := len(c.queue) > 0
		c.mu.Unlock()
		if unregistered {
			return
		}
		if state == stateClosed {
			return
		}
		if queued {
			if err := c.flushQueue(); err != nil {
				c.hub.log.Debug("sse 写失败，连接断开", "conn_id", c.id, "err", err)
				return
			}
			continue
		}
		if state == stateClosing {
			// closed 帧已刷出，正常终止。
			return
		}
		select {
		case <-c.ctx.Done():
			return
		case <-c.notify:
		case <-ticker.C:
			if err := c.writeFrameBytes([]byte(KeepAliveLine)); err != nil {
				c.hub.log.Debug("sse 心跳写失败，连接断开", "conn_id", c.id, "err", err)
				return
			}
		}
	}
}

// flushQueue 依次出队并写帧；message 帧按会话水位去重（补发已覆盖的实时帧丢弃）。
func (c *Conn) flushQueue() error {
	for {
		c.mu.Lock()
		if len(c.queue) == 0 {
			c.mu.Unlock()
			return nil
		}
		frame := c.queue[0]
		c.queue = c.queue[1:]
		if len(c.queue) == 0 {
			c.queue = nil
		} else if len(c.queue)*2 < cap(c.queue) {
			compacted := make([]queuedFrame, len(c.queue))
			copy(compacted, c.queue)
			c.queue = compacted
		}
		c.queueBytes -= frame.size
		c.lastDequeue = c.hub.now()
		stale := frame.seq > 0 && frame.seq <= c.watermark[frame.conversationID]
		remaining := len(c.queue)
		c.mu.Unlock()

		// 排障埋点：入队→出队等待（nil 时零开销）。
		c.recordQueueWait(frame.enqueuedAt, remaining, frame.class)

		if frame.size > 0 {
			c.hub.globalBytes.Add(-frame.size)
		}
		if stale {
			c.hub.metrics.droppedStale.Add(1)
			continue
		}
		if err := c.writeFrameBytes(frame.data); err != nil {
			return err
		}
		if frame.seq > 0 {
			c.advanceWatermark(frame.conversationID, frame.seq)
		}
	}
}

// deviceIndexKey 是 byDevice 的复合键：deviceId 由号段全局分配，加 accountId 前缀防御脏数据。
func deviceIndexKey(accountID, deviceID string) string {
	return accountID + "\x00" + deviceID
}

// indexAdd 把连接加入索引集合。
func indexAdd(index map[string]map[*Conn]struct{}, key string, conn *Conn) {
	if key == "" {
		return
	}
	set := index[key]
	if set == nil {
		set = make(map[*Conn]struct{})
		index[key] = set
	}
	set[conn] = struct{}{}
}

// indexRemove 从索引集合移除连接，集合清空时删除键。
func indexRemove(index map[string]map[*Conn]struct{}, key string, conn *Conn) {
	set := index[key]
	if set == nil {
		return
	}
	delete(set, conn)
	if len(set) == 0 {
		delete(index, key)
	}
}

// decrementCounter 递减计数并清理归零键。
func decrementCounter(counter map[string]int, key string) {
	if current := counter[key]; current > 1 {
		counter[key] = current - 1
		return
	}
	delete(counter, key)
}

// connSet 把连接集合转成切片（目标快照）。
func connSet(set map[*Conn]struct{}) []*Conn {
	conns := make([]*Conn, 0, len(set))
	for conn := range set {
		conns = append(conns, conn)
	}
	return conns
}

// connSetKeys 把字符串集合转成切片。
func connSetKeys(set map[string]struct{}) []string {
	values := make([]string, 0, len(set))
	for value := range set {
		values = append(values, value)
	}
	return values
}
