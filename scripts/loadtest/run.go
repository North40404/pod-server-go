// 本文件实现 `loadtest run`：对运行中的 pod-server 做 N 条 SSE 长连接 + 定速消息压测。
//
// 测量口径：
//   - 建连耗时 = 发起 GET /stream 到收到响应头（header）与收到首帧 hello（hello）两个时点；
//   - HTTP 发送耗时 = POST /conversations/{id}/messages 的整轮往返（写路径 + 响应）；
//   - SSE 端到端延迟 = 消息 POST 发出 → 同一账号/设备的 /stream 收到对应 message 帧。
//     同一会话内发送串行、SSE 帧顺序与 seq 一致，因此按 FIFO 配对（发送开始时刻 ↔ 帧到达时刻），
//     不需要在协议体里塞测试专用字段（不改业务代码、不污染消息内容）。
//
// 不做的事：不改服务端代码、不写正式 dataDir、不联网；所有并发与速率都是客户端参数。
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// runResultVersion 是 result.json 的格式版本。
const runResultVersion = 1

// runConfigOut 是写进结果 JSON 的运行参数（便于报告引用与复现）。
type runConfigOut struct {
	Connections        int     `json:"connections"`
	AccountsInSeed     int     `json:"accountsInSeed"`
	DurationSec        float64 `json:"durationSec"`
	RatePerConn        float64 `json:"ratePerConnPerSec"`
	TargetAggregateQPS float64 `json:"targetAggregateQps"`
	WarmupSec          float64 `json:"warmupSec"`
	ConnectConcurrency int     `json:"connectConcurrency"`
}

// phaseOffsets 记录各阶段相对时间序列起点（run 开始）的秒偏移，便于报告裁剪“发送窗口”。
type phaseOffsets struct {
	ConnectStartSec float64 `json:"connectStartSec"`
	SendStartSec    float64 `json:"sendStartSec"`
	SendEndSec      float64 `json:"sendEndSec"`
}

// connectSummary 是建连阶段汇总。
type connectSummary struct {
	Attempted     int64            `json:"attempted"`
	HeaderOK      int64            `json:"headerOk"`
	HelloOK       int64            `json:"helloOk"`
	Failed        int64            `json:"failed"`
	HeaderLatency metric           `json:"headerLatency"`
	HelloLatency  metric           `json:"helloLatency"`
	Errors        map[string]int64 `json:"errors"`
}

// sseSummary 是 SSE 读侧汇总。
type sseSummary struct {
	MessageFrames           int64            `json:"messageFrames"`
	OtherFrames             int64            `json:"otherFrames"`
	ClosedFrames            int64            `json:"closedFrames"`
	ClosedReasons           map[string]int64 `json:"closedReasons"`
	ReadErrors              int64            `json:"readErrors"`
	UnexpectedDisconnects   int64            `json:"unexpectedDisconnects"`
	MismatchedConversations int64            `json:"mismatchedConversations"`
	E2ELatency              metric           `json:"e2eLatency"`
	E2EHistogram            []histBucket     `json:"e2eHistogram"`
}

// sendSummary 是消息发送汇总。
type sendSummary struct {
	Attempted        int64            `json:"attempted"`
	OK               int64            `json:"ok"`
	Failed           int64            `json:"failed"`
	Status429        int64            `json:"status429"`
	StatusByCode     map[string]int64 `json:"statusByCode"`
	Latency          metric           `json:"latency"`
	LatencyHistogram []histBucket     `json:"latencyHistogram"`
	// Duplicates 是服务端按幂等键判重（duplicate=true，未产生新消息/新帧）的发送数；正常应恒为 0。
	Duplicates int64 `json:"duplicates"`
	// SeqDrifts 是 POST 响应 message.seq 与本地发送序号不一致的次数（正常应恒为 0）。
	SeqDrifts int64 `json:"seqDrifts"`
}

// connDiag 是单条连接的延迟诊断（定位「长尾集中在少数连接还是全局」）。
type connDiag struct {
	Index   int     `json:"index"`
	Account string  `json:"account"`
	Frames  int64   `json:"frames"`
	Late100 int64   `json:"late100ms"`
	Late1s  int64   `json:"late1000ms"`
	MaxMs   float64 `json:"maxMs"`
}

// latencyDiagnostics 是长尾归因摘要。
type latencyDiagnostics struct {
	ConnectionsWithLate100ms int        `json:"connectionsWithLate100ms"`
	ConnectionsWithLate1s    int        `json:"connectionsWithLate1000ms"`
	TotalLate1s              int64      `json:"totalLate1000ms"`
	TopSlowConnections       []connDiag `json:"topSlowConnections"`
	// SlowPairs 是 >100ms 配对的诊断样本（最多 slowPairLimit 条）：把端到端延迟拆成
	// 「发送→服务端提交（serverAt）→客户端读到」两段，用于区分服务端推送延迟与客户端读取延迟。
	SlowPairs        []slowPair `json:"slowPairs"`
	SlowPairsDropped int64      `json:"slowPairsDropped"`
}

// pairingSummary 是 FIFO 配对的对账信息（不为 0 说明有帧/请求未配上或有错位，需要看丢帧或超时）。
type pairingSummary struct {
	UnmatchedArrivals int64 `json:"unmatchedArrivals"`
	UnmatchedStarts   int64 `json:"unmatchedStarts"`
	// Mismatched 是 FIFO 错位的配对数（arrival.seq 与发送序号不相等）；错位延迟不计入分位。
	Mismatched int64 `json:"mismatched"`
}

// runResult 是 `loadtest run` 输出的完整 JSON。
type runResult struct {
	Version      int                `json:"version"`
	StartedAt    string             `json:"startedAt"`
	FinishedAt   string             `json:"finishedAt"`
	BaseURL      string             `json:"baseUrl"`
	SeedFile     string             `json:"seedFile"`
	Config       runConfigOut       `json:"config"`
	Phases       phaseOffsets       `json:"phases"`
	Connect      connectSummary     `json:"connect"`
	SSE          sseSummary         `json:"sse"`
	Send         sendSummary        `json:"send"`
	Pairing      pairingSummary     `json:"pairing"`
	LatencyDiag  latencyDiagnostics `json:"latencyDiagnostics"`
	AliveAtStop  int64              `json:"aliveAtStop"`
	WallClockSec float64            `json:"wallClockSec"`
	SendPhaseSec float64            `json:"sendPhaseSec"`
	ServerInfo   json.RawMessage    `json:"serverInfo,omitempty"`
	ServerReadyz json.RawMessage    `json:"serverReadyz,omitempty"`
	Series       []seriesPoint      `json:"series"`
}

// pendingStart 是一次已发出的消息发送（等待对应 SSE 帧）。
// 用 time.Time 而不是 UnixNano：Go 的 time.Time.Sub 走单调时钟，避免系统时钟校准（NTP 步进）
// 污染端到端延迟测量；counter 是该连接内的发送序号，用于校验 FIFO 配对不对位。
type pendingStart struct {
	at      time.Time
	counter int64
	// respondedAt 是 POST 响应读完时刻（用于把端到端延迟拆成「提交前」与「提交后」两段）。
	respondedAt time.Time
}

// pendingArrival 是一条已到达的 SSE message 帧（等待对应发送）。
type pendingArrival struct {
	at  time.Time
	seq int64
	// serverAt 是帧内 message.at（服务端提交时间毫秒）；同机时钟可比，用于区分
	// 「服务端/网络投递延迟」与「客户端测量错位」。
	serverAt int64
}

// slowPair 是一对端到端延迟 >100ms 的样本（用于长尾归因，最多保留 slowPairLimit 条）。
// 各时间戳都可直接跨进程比较（同一台机器、同一墙钟），用于把延迟拆段定位：
//   - sendToServerCommitMs = message.at(服务端提交毫秒) - 发送开始：写库/入站排队段；
//   - serverCommitToArrivalMs = 客户端读到帧 - message.at：服务端推送 + 网络 + 客户端读取段；
//   - postResponseMs = POST 往返：确认响应侧没有长尾。
type slowPair struct {
	ConnIndex            int     `json:"connIndex"`
	Account              string  `json:"account"`
	E2EMs                float64 `json:"e2eMs"`
	ArrivalMinusAtMs     float64 `json:"arrivalMinusServerAtMs"`
	SentEpochMs          int64   `json:"sentEpochMs"`
	ServerAtMs           int64   `json:"serverAtMs"`
	ArrivalEpochMs       int64   `json:"arrivalEpochMs"`
	SendToServerCommitMs float64 `json:"sendToServerCommitMs"`
	PostResponseMs       float64 `json:"postResponseMs"`
	// RespondedBeforeArrival 表示 POST 响应先于 SSE 帧到达（正常应为 true；false 说明帧先到）。
	RespondedBeforeArrival bool `json:"respondedBeforeArrival"`
}

// streamConn 是单条 SSE 连接的状态：FIFO 配对队列 + 可取消句柄。
type streamConn struct {
	index     int
	account   seedAccount
	mu        sync.Mutex
	arrivals  []pendingArrival // SSE message 帧到达（最早在前）
	starts    []pendingStart   // 对应消息的 POST 发起（最早在前）
	connected atomic.Bool
	cancel    context.CancelFunc

	// 连接级延迟诊断（用于定位「只有部分连接出现长尾」的瓶颈）。
	frames   atomic.Int64
	late100  atomic.Int64
	late1000 atomic.Int64
	maxNs    atomic.Int64
}

// recordLatency 更新连接级延迟诊断计数（原子；maxNs 用 CAS 保持单调）。
func (c *streamConn) recordLatency(nanoseconds int64) {
	c.frames.Add(1)
	if nanoseconds >= int64(100*time.Millisecond) {
		c.late100.Add(1)
	}
	if nanoseconds >= int64(time.Second) {
		c.late1000.Add(1)
	}
	for {
		max := c.maxNs.Load()
		if nanoseconds <= max || c.maxNs.CompareAndSwap(max, nanoseconds) {
			return
		}
	}
}

// diag 返回连接级诊断快照。
func (c *streamConn) diag() connDiag {
	return connDiag{
		Index:   c.index,
		Account: c.account.AccountID,
		Frames:  c.frames.Load(),
		Late100: c.late100.Load(),
		Late1s:  c.late1000.Load(),
		MaxMs:   float64(c.maxNs.Load()) / float64(time.Millisecond),
	}
}

// noteStart 记录一次发送开始；若已收到对应 SSE 帧则立即配对出延迟。
func (c *streamConn) noteStart(start pendingStart, stats *loadStats) {
	c.mu.Lock()
	if len(c.arrivals) > 0 {
		arrival := c.arrivals[0]
		c.arrivals = c.arrivals[1:]
		c.mu.Unlock()
		if arrival.seq != start.counter {
			stats.pairingMismatches.Add(1) // FIFO 错位：该对延迟不可信，不计入分位
			return
		}
		c.recordPair(arrival, start, stats)
		return
	}
	c.starts = append(c.starts, start)
	c.mu.Unlock()
}

// noteArrival 记录一次 SSE message 帧到达；若已有等待中的发送则立即配对。
func (c *streamConn) noteArrival(arrival pendingArrival, stats *loadStats) {
	c.mu.Lock()
	if len(c.starts) > 0 {
		start := c.starts[0]
		c.starts = c.starts[1:]
		c.mu.Unlock()
		if arrival.seq != start.counter {
			stats.pairingMismatches.Add(1) // FIFO 错位：该对延迟不可信，不计入分位
			return
		}
		c.recordPair(arrival, start, stats)
		return
	}
	c.arrivals = append(c.arrivals, arrival)
	c.mu.Unlock()
}

// recordPair 记录一对发送/到达的端到端延迟与连接级诊断。
func (c *streamConn) recordPair(arrival pendingArrival, start pendingStart, stats *loadStats) {
	latency := int64(arrival.at.Sub(start.at))
	c.recordLatency(latency)
	stats.sseLatencies.add(latency)
	late100 := latency >= int64(100*time.Millisecond)
	late1s := latency >= int64(time.Second)
	stats.series.markLatency(arrival.at, late100, late1s)
	if !late100 {
		return
	}
	serverToArrivalMs := float64(arrival.at.UnixNano())/float64(time.Millisecond) - float64(arrival.serverAt)
	sendToServerMs := float64(arrival.serverAt) - float64(start.at.UnixNano())/float64(time.Millisecond)
	postMs := 0.0
	respondedBeforeArrival := false
	if !start.respondedAt.IsZero() {
		postMs = float64(start.respondedAt.Sub(start.at)) / float64(time.Millisecond)
		respondedBeforeArrival = start.respondedAt.Before(arrival.at)
	}
	stats.recordSlowPair(slowPair{
		ConnIndex:              c.index,
		Account:                c.account.AccountID,
		E2EMs:                  float64(latency) / float64(time.Millisecond),
		ArrivalMinusAtMs:       serverToArrivalMs,
		SentEpochMs:            start.at.UnixMilli(),
		ServerAtMs:             arrival.serverAt,
		ArrivalEpochMs:         arrival.at.UnixMilli(),
		SendToServerCommitMs:   sendToServerMs,
		PostResponseMs:         postMs,
		RespondedBeforeArrival: respondedBeforeArrival,
	})
}

// slowPairLimit 是保留的 >100ms 配对样本上限（超出只计数，不影响分位统计）。
const slowPairLimit = 200

// recordSlowPair 保留最多 slowPairLimit 条长尾样本（超过计 dropped，不影响主统计）。
func (s *loadStats) recordSlowPair(pair slowPair) {
	s.slowMu.Lock()
	defer s.slowMu.Unlock()
	if len(s.slowPairs) >= slowPairLimit {
		s.slowPairsDropped++
		return
	}
	s.slowPairs = append(s.slowPairs, pair)
}

// leftovers 返回压测结束时仍未配对的帧数/发送数。
func (c *streamConn) leftovers() (arrivals, starts int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.arrivals), len(c.starts)
}

// slowPairSnapshot 返回长尾样本副本与丢弃数。
func (s *loadStats) slowPairSnapshot() ([]slowPair, int64) {
	s.slowMu.Lock()
	defer s.slowMu.Unlock()
	pairs := append([]slowPair(nil), s.slowPairs...)
	return pairs, s.slowPairsDropped
}

// loadStats 是运行期聚合容器（计数器原子、延迟/状态码/时间序列加锁）。
type loadStats struct {
	connectAttempts         atomic.Int64
	connectHeaderOK         atomic.Int64
	connectHelloOK          atomic.Int64
	connectFailures         atomic.Int64
	sseReadErrors           atomic.Int64
	sseUnexpectedDisconnect atomic.Int64
	closedFrames            atomic.Int64
	sseMessageFrames        atomic.Int64
	sseOtherFrames          atomic.Int64
	mismatchedConversations atomic.Int64
	pairingMismatches       atomic.Int64
	sendsAttempted          atomic.Int64
	sendsOK                 atomic.Int64
	sendsFailed             atomic.Int64
	sends429                atomic.Int64
	sendsDuplicate          atomic.Int64
	sendSeqDrifts           atomic.Int64

	headerLatencies latencies
	helloLatencies  latencies
	sendLatencies   latencies
	sseLatencies    latencies

	connectErrors statusCounts
	sendStatus    statusCounts
	closedReasons statusCounts

	slowMu           sync.Mutex
	slowPairs        []slowPair
	slowPairsDropped int64

	series *rateSeries
	// trace 是可选原始事件追踪（-trace 指定时非 nil）。
	trace *eventTrace
	// legacyMsgID 启用修复前的低熵 clientMsgId（-legacy-msg-id，仅复现用）。
	legacyMsgID bool
}

// newLoadStats 返回初始化好的统计容器（时间序列以 base 为第 0 秒）。
func newLoadStats(base time.Time) *loadStats {
	return &loadStats{series: newRateSeries(base)}
}

// runCommandOptions 是 `loadtest run` 的完整参数。
type runCommandOptions struct {
	SeedFile           string
	BaseURL            string
	Connections        int
	DurationSec        int
	RatePerConn        float64
	WarmupSec          int
	ConnectConcurrency int
	Out                string
	// Trace 非空时把每条「发送成功」与「SSE 帧到达」的原始事件写入 JSONL（仅排障用）。
	Trace string
	// LegacyMsgID 仅用于复现 P1 尾延迟假象：恢复修复前的低熵 clientMsgId 生成方式
	// （只用 sentAt 的亚 100ms 时间片），1 msg/s 下相邻发送可能重复 → 服务端幂等判重吞帧。
	// 默认 false（正确唯一 ID），正常压测绝不应开启。
	LegacyMsgID bool
}

// runCmd 是 `loadtest run` 的入口。
func runCmd(args []string) int {
	flags := flag.NewFlagSet("run", flag.ContinueOnError)
	options := runCommandOptions{}
	flags.StringVar(&options.SeedFile, "seed", "", "seed.json 路径（seed 子命令产出）")
	flags.StringVar(&options.BaseURL, "base-url", "", "pod-server 基址，如 http://127.0.0.1:18080")
	flags.IntVar(&options.Connections, "connections", 0, "使用前 N 个账号建 SSE 连接（0=seed 全量）")
	flags.IntVar(&options.DurationSec, "duration", 60, "发送阶段持续秒数")
	flags.Float64Var(&options.RatePerConn, "rate", 1.0, "每条连接每秒发送的消息数（聚合 QPS = rate × 连接数）")
	flags.IntVar(&options.WarmupSec, "warmup", 3, "建连完成后的静置秒数（等服务端稳态，再开始计时）")
	flags.IntVar(&options.ConnectConcurrency, "connect-concurrency", 50, "建连并发度")
	flags.StringVar(&options.Out, "out", "", "结果 JSON 输出路径")
	flags.StringVar(&options.Trace, "trace", "", "可选：原始事件 JSONL 输出路径（排障用，默认关闭）")
	flags.BoolVar(&options.LegacyMsgID, "legacy-msg-id", false,
		"仅复现 P1 尾延迟假象：使用修复前的低熵 clientMsgId（默认关闭，正常压测不要开启）")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if options.SeedFile == "" || options.BaseURL == "" || options.Out == "" {
		fmt.Fprintln(os.Stderr, "run: -seed、-base-url、-out 均为必填")
		flags.Usage()
		return 2
	}
	if options.DurationSec <= 0 || options.RatePerConn <= 0 || options.ConnectConcurrency <= 0 {
		fmt.Fprintln(os.Stderr, "run: -duration、-rate、-connect-concurrency 必须为正")
		return 2
	}
	options.BaseURL = strings.TrimRight(options.BaseURL, "/")
	result, err := executeRun(options)
	if err != nil {
		fmt.Fprintf(os.Stderr, "run 失败: %v\n", err)
		return 1
	}
	raw, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "run: 序列化结果失败: %v\n", err)
		return 1
	}
	raw = append(raw, '\n')
	if err := os.WriteFile(options.Out, raw, 0o600); err != nil {
		fmt.Fprintf(os.Stderr, "run: 写入 %s 失败: %v\n", options.Out, err)
		return 1
	}
	printRunSummary(result)
	return 0
}

// executeRun 执行一次完整压测并返回结果（不写文件）。
func executeRun(options runCommandOptions) (*runResult, error) {
	var seed seedFile
	rawSeed, err := os.ReadFile(options.SeedFile)
	if err != nil {
		return nil, fmt.Errorf("读取 seed.json: %w", err)
	}
	if err := json.Unmarshal(rawSeed, &seed); err != nil {
		return nil, fmt.Errorf("解析 seed.json: %w", err)
	}
	if seed.Version != seedVersion {
		return nil, fmt.Errorf("seed.json 版本 %d 与工具版本 %d 不匹配", seed.Version, seedVersion)
	}
	connections := options.Connections
	if connections <= 0 || connections > len(seed.Accounts) {
		connections = len(seed.Accounts)
	}
	if connections <= 0 {
		return nil, fmt.Errorf("seed.json 中没有账号")
	}

	startedAt := time.Now()
	stats := newLoadStats(startedAt)
	stats.legacyMsgID = options.LegacyMsgID
	if options.LegacyMsgID {
		fmt.Fprintln(os.Stderr, "run: 警告——已启用 -legacy-msg-id（复现修复前的尾延迟假象），结果不可用于验收")
	}
	if options.Trace != "" {
		trace, traceErr := newEventTrace(options.Trace)
		if traceErr != nil {
			return nil, fmt.Errorf("创建 -trace 文件: %w", traceErr)
		}
		stats.trace = trace
		defer func() { _ = trace.close() }()
	}
	runCtx, cancelRun := context.WithCancel(context.Background())
	defer cancelRun()

	apiClient := newAPIClient()
	sseClient := newSSEClient()
	serverInfo, serverReadyz := probeServer(options.BaseURL, apiClient)

	conns := make([]*streamConn, connections)
	for index := range conns {
		conns[index] = &streamConn{index: index, account: seed.Accounts[index]}
	}

	// ---- 阶段 1：建连（并发度受限，握手超时由每连接 watchdog 兜底） ----
	connectStart := time.Now()
	const handshakeTimeout = 20 * time.Second
	var handshakeWG sync.WaitGroup
	var readWG sync.WaitGroup
	semaphore := make(chan struct{}, options.ConnectConcurrency)
	for index := range conns {
		handshakeWG.Add(1)
		go func(conn *streamConn) {
			defer handshakeWG.Done()
			semaphore <- struct{}{}
			defer func() { <-semaphore }()
			connectStream(runCtx, sseClient, options.BaseURL, conn, stats, &readWG, handshakeTimeout)
		}(conns[index])
	}
	handshakesDone := make(chan struct{})
	go func() {
		handshakeWG.Wait()
		close(handshakesDone)
	}()
	select {
	case <-handshakesDone:
	case <-time.After(handshakeTimeout + 10*time.Second):
		fmt.Fprintln(os.Stderr, "run: 警告——建连阶段超时，仍继续（失败的连接不计入发送）")
	}

	// ---- 阶段 2：预热静置 ----
	if options.WarmupSec > 0 {
		time.Sleep(time.Duration(options.WarmupSec) * time.Second)
	}

	// ---- 阶段 3：定速发送 ----
	connected := make([]*streamConn, 0, len(conns))
	for _, conn := range conns {
		if conn.connected.Load() {
			connected = append(connected, conn)
		}
	}
	if len(connected) == 0 {
		cancelRun()
		waitGroupWithTimeout(&readWG, 10*time.Second)
		return nil, fmt.Errorf("没有任何 SSE 连接建立成功")
	}
	sendStart := time.Now()
	stopSend := make(chan struct{})
	var sendWG sync.WaitGroup
	for _, conn := range connected {
		sendWG.Add(1)
		go func(c *streamConn) {
			defer sendWG.Done()
			senderLoop(runCtx, stopSend, apiClient, options.BaseURL, c, options.RatePerConn, stats)
		}(conn)
	}
	timer := time.NewTimer(time.Duration(options.DurationSec) * time.Second)
	<-timer.C
	sendEnd := time.Now()
	close(stopSend)
	waitGroupWithTimeout(&sendWG, 15*time.Second)

	// ---- 阶段 4：停流并汇总 ----
	cancelRun()
	waitGroupWithTimeout(&readWG, 15*time.Second)

	var unmatchedArrivals, unmatchedStarts int64
	for _, conn := range conns {
		arrivals, starts := conn.leftovers()
		unmatchedArrivals += int64(arrivals)
		unmatchedStarts += int64(starts)
	}

	// 长尾归因：按连接统计 >100ms / >1s 的配对数，输出最慢的前 20 条连接。
	connectionDiags := make([]connDiag, 0, len(conns))
	for _, conn := range conns {
		connectionDiags = append(connectionDiags, conn.diag())
	}
	sort.Slice(connectionDiags, func(i, j int) bool {
		if connectionDiags[i].Late1s != connectionDiags[j].Late1s {
			return connectionDiags[i].Late1s > connectionDiags[j].Late1s
		}
		return connectionDiags[i].MaxMs > connectionDiags[j].MaxMs
	})
	lateDiag := latencyDiagnostics{TopSlowConnections: []connDiag{}}
	for _, diag := range connectionDiags {
		if diag.Late100 > 0 {
			lateDiag.ConnectionsWithLate100ms++
		}
		if diag.Late1s > 0 {
			lateDiag.ConnectionsWithLate1s++
			lateDiag.TotalLate1s += diag.Late1s
		}
	}
	topCount := len(connectionDiags)
	if topCount > 20 {
		topCount = 20
	}
	lateDiag.TopSlowConnections = append(lateDiag.TopSlowConnections, connectionDiags[:topCount]...)
	lateDiag.SlowPairs, lateDiag.SlowPairsDropped = stats.slowPairSnapshot()

	result := &runResult{
		Version:    runResultVersion,
		StartedAt:  startedAt.UTC().Format(time.RFC3339),
		FinishedAt: time.Now().UTC().Format(time.RFC3339),
		BaseURL:    options.BaseURL,
		SeedFile:   options.SeedFile,
		Config: runConfigOut{
			Connections:        connections,
			AccountsInSeed:     len(seed.Accounts),
			DurationSec:        float64(options.DurationSec),
			RatePerConn:        options.RatePerConn,
			TargetAggregateQPS: options.RatePerConn * float64(connections),
			WarmupSec:          float64(options.WarmupSec),
			ConnectConcurrency: options.ConnectConcurrency,
		},
		Phases: phaseOffsets{
			ConnectStartSec: connectStart.Sub(startedAt).Seconds(),
			SendStartSec:    sendStart.Sub(startedAt).Seconds(),
			SendEndSec:      sendEnd.Sub(startedAt).Seconds(),
		},
		Connect: connectSummary{
			Attempted:     stats.connectAttempts.Load(),
			HeaderOK:      stats.connectHeaderOK.Load(),
			HelloOK:       stats.connectHelloOK.Load(),
			Failed:        stats.connectFailures.Load(),
			HeaderLatency: summarize(stats.headerLatencies.snapshot()),
			HelloLatency:  summarize(stats.helloLatencies.snapshot()),
			Errors:        stats.connectErrors.snapshot(),
		},
		SSE: sseSummary{
			MessageFrames:           stats.sseMessageFrames.Load(),
			OtherFrames:             stats.sseOtherFrames.Load(),
			ClosedFrames:            stats.closedFrames.Load(),
			ClosedReasons:           stats.closedReasons.snapshot(),
			ReadErrors:              stats.sseReadErrors.Load(),
			UnexpectedDisconnects:   stats.sseUnexpectedDisconnect.Load(),
			MismatchedConversations: stats.mismatchedConversations.Load(),
			E2ELatency:              summarize(stats.sseLatencies.snapshot()),
			E2EHistogram:            histogram(stats.sseLatencies.snapshot()),
		},
		Send: sendSummary{
			Attempted:        stats.sendsAttempted.Load(),
			OK:               stats.sendsOK.Load(),
			Failed:           stats.sendsFailed.Load(),
			Status429:        stats.sends429.Load(),
			StatusByCode:     stats.sendStatus.snapshot(),
			Latency:          summarize(stats.sendLatencies.snapshot()),
			LatencyHistogram: histogram(stats.sendLatencies.snapshot()),
			Duplicates:       stats.sendsDuplicate.Load(),
			SeqDrifts:        stats.sendSeqDrifts.Load(),
		},
		Pairing: pairingSummary{
			UnmatchedArrivals: unmatchedArrivals,
			UnmatchedStarts:   unmatchedStarts,
			Mismatched:        stats.pairingMismatches.Load(),
		},
		LatencyDiag:  lateDiag,
		AliveAtStop:  int64(len(connected) - int(stats.sseUnexpectedDisconnect.Load())),
		WallClockSec: time.Since(startedAt).Seconds(),
		SendPhaseSec: sendEnd.Sub(sendStart).Seconds(),
		ServerInfo:   serverInfo,
		ServerReadyz: serverReadyz,
		Series:       stats.series.export(),
	}
	return result, nil
}

// connectStream 建立一条 SSE 连接：握手（响应头 + hello）成功后转到 readFrames 读循环。
func connectStream(runCtx context.Context, client *http.Client, baseURL string, conn *streamConn, stats *loadStats, readWG *sync.WaitGroup, handshakeTimeout time.Duration) {
	stats.connectAttempts.Add(1)
	connCtx, cancel := context.WithCancel(runCtx)
	conn.cancel = cancel
	watchdog := time.AfterFunc(handshakeTimeout, func() {
		if !conn.connected.Load() {
			cancel() // 握手超时：中断请求，read/header 会以错误返回
		}
	})
	defer watchdog.Stop()

	started := time.Now()
	request, err := http.NewRequestWithContext(connCtx, http.MethodGet, baseURL+"/stream", nil)
	if err != nil {
		stats.connectFailures.Add(1)
		stats.connectErrors.add("new_request")
		return
	}
	request.Header.Set("Authorization", "Bearer "+conn.account.Token)
	request.Header.Set("Accept", "text/event-stream")
	response, err := client.Do(request)
	if err != nil {
		stats.connectFailures.Add(1)
		stats.connectErrors.add(classifyError(err))
		return
	}
	stats.connectHeaderOK.Add(1)
	stats.headerLatencies.add(time.Since(started).Nanoseconds())
	if response.StatusCode != http.StatusOK {
		// 非 200：读掉少量 body 便于归因（429 too_many_connections / 401 等），不计入 SSE。
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 2048))
		_ = response.Body.Close()
		stats.connectFailures.Add(1)
		stats.connectErrors.add(fmt.Sprintf("http_%d", response.StatusCode))
		return
	}
	reader := bufio.NewReaderSize(response.Body, 64<<10)
	for {
		line, readErr := reader.ReadString('\n')
		if readErr != nil {
			_ = response.Body.Close()
			stats.connectFailures.Add(1)
			stats.connectErrors.add(classifyError(readErr))
			return
		}
		if !strings.HasPrefix(line, "data: ") {
			continue // 心跳（": keep-alive"）与空行
		}
		envelope, ok := parseFrameEnvelope(line)
		if !ok {
			continue
		}
		switch envelope.Kind {
		case "hello":
			conn.connected.Store(true)
			stats.connectHelloOK.Add(1)
			stats.helloLatencies.add(time.Since(started).Nanoseconds())
			readWG.Add(1)
			go readFrames(connCtx, conn, reader, response.Body, stats, readWG)
			return
		case "closed":
			stats.closedFrames.Add(1)
			stats.closedReasons.add(envelope.Reason)
			_ = response.Body.Close()
			stats.connectFailures.Add(1)
			stats.connectErrors.add("closed_before_hello")
			return
		}
	}
}

// readFrames 是 SSE 读循环：按 FIFO 配对发送/到达时刻并记录延迟与断连。
func readFrames(connCtx context.Context, conn *streamConn, reader *bufio.Reader, body io.ReadCloser, stats *loadStats, readWG *sync.WaitGroup) {
	defer readWG.Done()
	defer func() { _ = body.Close() }()
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			if connCtx.Err() != nil {
				return // 主动停止
			}
			stats.sseReadErrors.Add(1)
			stats.sseUnexpectedDisconnect.Add(1)
			return
		}
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		envelope, ok := parseFrameEnvelope(line)
		if !ok {
			continue
		}
		switch envelope.Kind {
		case "message":
			arrival := time.Now()
			stats.sseMessageFrames.Add(1)
			stats.series.markReceived(arrival)
			if envelope.ConversationID != "" && envelope.ConversationID != conn.account.ConversationID {
				stats.mismatchedConversations.Add(1)
			}
			stats.traceArrival(conn.index, envelope.Message.Seq, envelope.Message.At, arrival.UnixNano())
			conn.noteArrival(pendingArrival{at: arrival, seq: envelope.Message.Seq, serverAt: envelope.Message.At}, stats)
		case "closed":
			stats.closedFrames.Add(1)
			stats.closedReasons.add(envelope.Reason)
			if connCtx.Err() == nil {
				stats.sseUnexpectedDisconnect.Add(1)
			}
			return
		default:
			stats.sseOtherFrames.Add(1)
		}
	}
}

// senderLoop 以固定间隔发送消息；首个发送时刻按间隔随机抖动，避免 500 连接同毫秒齐发。
func senderLoop(ctx context.Context, stop <-chan struct{}, client *http.Client, baseURL string, conn *streamConn, rate float64, stats *loadStats) {
	interval := time.Duration(float64(time.Second) / rate)
	if interval <= 0 {
		interval = time.Millisecond
	}
	offset := time.Duration(rand.Int63n(int64(interval)))
	select {
	case <-time.After(offset):
	case <-stop:
		return
	case <-ctx.Done():
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var counter int64
	for {
		select {
		case <-stop:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			counter++
			sendMessage(ctx, client, baseURL, conn, counter, stats)
		}
	}
}

// clientMessageID 生成每次发送**唯一**的 clientMsgId。
//
// 协议（S3 §6）要求同一 principal 的 clientMsgId 在幂等窗口内唯一；服务端命中幂等键时返回
// duplicate=true 且**不分配 seq、不推送 SSE 帧**。此前的实现只用 sentAt 的亚 100ms 时间片做后缀
// （`ns%100000`、`ns/100000%1000`），发送间隔恰好是 100ms 的整数倍时（1 msg/s 下很常见）两次发送
// 会生成完全相同的 clientMsgId+正文；服务端按协议判重后少推一帧，压测侧 FIFO 配对整体错位一条
// 消息，表现为该连接此后每条消息端到端「慢一个发送间隔」（1 msg/s 时 ≈1000ms）——即 P1 报告里
// 的「~1s 尾延迟」假象。这里把连接内发送序号与纳秒时间戳都纳入 ID，保证唯一。
func clientMessageID(connIndex int, counter int64, sentAt time.Time) string {
	return fmt.Sprintf("lt-%d-%d-%d", connIndex, counter, sentAt.UnixNano())
}

// legacyClientMessageID 是修复前的低熵实现（-legacy-msg-id 仅在复现 P1 尾延迟假象时使用）：
// 后缀只编码 sentAt 的亚 100ms/亚 1ms 时间片，发送间隔恰为 100ms 整数倍时会与上一次发送完全相同。
func legacyClientMessageID(connIndex int, sentAt time.Time) string {
	return fmt.Sprintf("lt-%d-%d-%d", connIndex, sentAt.UnixNano()%100000, sentAt.UnixNano()/100000%1000)
}

// legacyClientMessageBody 是修复前的消息体（正文同样只编码亚 1ms 时间片，bodyHash 会重复）。
func legacyClientMessageBody(clientMsgID string, sentAt time.Time) string {
	return fmt.Sprintf(`{"clientMsgId":%q,"text":"loadtest message %d"}`, clientMsgID, sentAt.UnixNano()%1000000)
}

// clientMessageBody 生成消息体：clientMsgId 与正文都带发送序号，保证两次发送的 bodyHash 不会重合。
func clientMessageBody(clientMsgID string, counter int64) string {
	return fmt.Sprintf(`{"clientMsgId":%q,"text":"loadtest message %d"}`, clientMsgID, counter)
}

// sendMessage 发送一条消息：记录 HTTP 耗时，并把发送开始时刻交给 FIFO 配对（用于 SSE 端到端延迟）。
func sendMessage(ctx context.Context, client *http.Client, baseURL string, conn *streamConn, counter int64, stats *loadStats) {
	if ctx.Err() != nil {
		return
	}
	sentAt := time.Now()
	stats.sendsAttempted.Add(1)
	stats.series.markSent(sentAt)
	clientMsgID := clientMessageID(conn.account.Index, counter, sentAt)
	body := clientMessageBody(clientMsgID, counter)
	if stats.legacyMsgID {
		clientMsgID = legacyClientMessageID(conn.account.Index, sentAt)
		body = legacyClientMessageBody(clientMsgID, sentAt)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost,
		baseURL+"/conversations/"+conn.account.ConversationID+"/messages", strings.NewReader(body))
	if err != nil {
		stats.sendsFailed.Add(1)
		stats.series.markError(time.Now())
		stats.sendStatus.add("new_request")
		return
	}
	request.Header.Set("Authorization", "Bearer "+conn.account.Token)
	request.Header.Set("Content-Type", "application/json")
	response, err := client.Do(request)
	if err != nil {
		stats.sendsFailed.Add(1)
		stats.series.markError(time.Now())
		stats.sendStatus.add(classifyError(err))
		return
	}
	payload, readErr := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	respondedAt := time.Now()
	_ = response.Body.Close()
	latency := time.Since(sentAt).Nanoseconds()
	stats.sendLatencies.add(latency)
	if readErr != nil {
		stats.sendsFailed.Add(1)
		stats.series.markError(time.Now())
		stats.sendStatus.add("read_body")
		return
	}
	statusKey := fmt.Sprintf("%d", response.StatusCode)
	stats.sendStatus.add(statusKey)
	if response.StatusCode != http.StatusOK {
		stats.sendsFailed.Add(1)
		stats.series.markError(time.Now())
		if response.StatusCode == http.StatusTooManyRequests {
			stats.sends429.Add(1)
			_ = payload
		}
		return
	}
	var parsed struct {
		Duplicate bool `json:"duplicate"`
		Message   struct {
			Seq int64 `json:"seq"`
		} `json:"message"`
	}
	if err := json.Unmarshal(payload, &parsed); err != nil || parsed.Message.Seq <= 0 {
		stats.sendsFailed.Add(1)
		stats.sendStatus.add("invalid_response")
		return
	}
	// 幂等命中（duplicate=true）时服务端不会产生新消息/新帧：计入诊断，绝不登记配对（否则 FIFO
	// 会永久错位一条消息，把后续每条消息都测成「慢一个发送间隔」）。
	if parsed.Duplicate {
		stats.sendsDuplicate.Add(1)
		if !stats.legacyMsgID {
			return
		}
		// -legacy-msg-id 复现模式：沿用修复前行为（仍把这次发送登记为「等待一帧」），
		// 用于复现 P1 尾延迟假象；正常压测不会走到这里。
	}
	if parsed.Message.Seq != counter {
		stats.sendSeqDrifts.Add(1)
	}
	stats.sendsOK.Add(1)
	stats.traceSend(conn.index, counter, sentAt.UnixNano(), respondedAt.UnixNano())
	// 用服务端返回的 seq 作为配对键（正常等于本地发送序号；出现漂移时仍能保持 FIFO 正确）。
	// 复现模式沿用本地序号（修复前行为）。
	pairKey := parsed.Message.Seq
	if stats.legacyMsgID {
		pairKey = counter
	}
	conn.noteStart(pendingStart{at: sentAt, counter: pairKey, respondedAt: respondedAt}, stats)
}

// frameEnvelope 是帧判别的最小反序列化目标（只取压测需要的字段）。
type frameEnvelope struct {
	Kind           string `json:"kind"`
	ConversationID string `json:"conversationId"`
	Reason         string `json:"reason"`
	Message        struct {
		Seq int64 `json:"seq"`
		At  int64 `json:"at"` // 服务端提交毫秒（帧内 message.at；用于拆分「提交前/提交后」）
	} `json:"message"`
}

// parseFrameEnvelope 从一行 "data: {...}" 解析帧判别信息。
func parseFrameEnvelope(line string) (frameEnvelope, bool) {
	payload := strings.TrimSuffix(strings.TrimPrefix(line, "data: "), "\n")
	payload = strings.TrimSuffix(payload, "\r")
	var envelope frameEnvelope
	if err := json.Unmarshal([]byte(payload), &envelope); err != nil {
		return frameEnvelope{}, false
	}
	if envelope.Kind == "" {
		return frameEnvelope{}, false
	}
	return envelope, true
}

// classifyError 把网络/读错误归类到稳定字符串（写进 JSON 便于报告归因）。
func classifyError(err error) string {
	if err == nil {
		return "nil"
	}
	text := strings.ToLower(err.Error())
	switch {
	case strings.Contains(text, "timeout") || strings.Contains(text, "deadline exceeded"):
		return "timeout"
	case strings.Contains(text, "refused"):
		return "connection_refused"
	case strings.Contains(text, "reset"):
		return "connection_reset"
	case strings.Contains(text, "eof"):
		return "eof"
	case strings.Contains(text, "context canceled"):
		return "canceled"
	default:
		return "other"
	}
}

// probeServer 读取 /info 与 /readyz（best effort：失败不影响压测，只留空字段）。
func probeServer(baseURL string, client *http.Client) (info, readyz json.RawMessage) {
	probe := func(path string) json.RawMessage {
		request, err := http.NewRequest(http.MethodGet, baseURL+path, nil)
		if err != nil {
			return nil
		}
		response, err := client.Do(request)
		if err != nil {
			return nil
		}
		defer func() { _ = response.Body.Close() }()
		payload, err := io.ReadAll(io.LimitReader(response.Body, 64<<10))
		if err != nil {
			return nil
		}
		return json.RawMessage(payload)
	}
	return probe("/info"), probe("/readyz")
}

// newAPIClient 返回短请求客户端（消息发送/探活）：连接池按连接数放大，保持长连接避免端口耗尽。
func newAPIClient() *http.Client {
	transport := &http.Transport{
		MaxIdleConns:          4096,
		MaxIdleConnsPerHost:   2048,
		MaxConnsPerHost:       2048,
		IdleConnTimeout:       90 * time.Second,
		DisableCompression:    true,
		ForceAttemptHTTP2:     false,
		ResponseHeaderTimeout: 20 * time.Second,
	}
	return &http.Client{Transport: transport, Timeout: 30 * time.Second}
}

// newSSEClient 返回长连接客户端（不设整体 Timeout：SSE 是长流，响应头超时单独设）。
func newSSEClient() *http.Client {
	transport := &http.Transport{
		MaxIdleConns:          0,
		MaxIdleConnsPerHost:   0,
		DisableCompression:    true,
		ForceAttemptHTTP2:     false,
		ResponseHeaderTimeout: 30 * time.Second,
	}
	return &http.Client{Transport: transport}
}

// waitGroupWithTimeout 等待 wg 结束，最多等 timeout；超时返回 false（不 panic，仅告警）。
func waitGroupWithTimeout(wg *sync.WaitGroup, timeout time.Duration) bool {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}

// printRunSummary 把关键数字打到 stdout（run.ps1 的日志里可直接看到）。
func printRunSummary(result *runResult) {
	fmt.Printf("run: 连接 %d/%d（失败 %d；header p50=%.1fms/p99=%.1fms，hello p99=%.1fms）\n",
		result.Connect.HelloOK, result.Connect.Attempted, result.Connect.Failed,
		result.Connect.HeaderLatency.P50Ms, result.Connect.HeaderLatency.P99Ms,
		result.Connect.HelloLatency.P99Ms)
	fmt.Printf("run: 发送 %d（ok %d / failed %d / 429 %d / 幂等重复 %d / seq 漂移 %d），HTTP p50=%.1fms p95=%.1fms p99=%.1fms\n",
		result.Send.Attempted, result.Send.OK, result.Send.Failed, result.Send.Status429,
		result.Send.Duplicates, result.Send.SeqDrifts,
		result.Send.Latency.P50Ms, result.Send.Latency.P95Ms, result.Send.Latency.P99Ms)
	fmt.Printf("run: SSE message 帧 %d，端到端 p50=%.1fms p95=%.1fms p99=%.1fms max=%.1fms（丢配 arrivals=%d starts=%d 错位=%d，断连 %d）\n",
		result.SSE.MessageFrames,
		result.SSE.E2ELatency.P50Ms, result.SSE.E2ELatency.P95Ms, result.SSE.E2ELatency.P99Ms, result.SSE.E2ELatency.MaxMs,
		result.Pairing.UnmatchedArrivals, result.Pairing.UnmatchedStarts, result.Pairing.Mismatched, result.SSE.UnexpectedDisconnects)
	fmt.Printf("run: 长尾连接 %d 条（>100ms %d 条；>1s 配对共 %d 个），最慢连接 max=%.1fms\n",
		result.LatencyDiag.ConnectionsWithLate1s, result.LatencyDiag.ConnectionsWithLate100ms,
		result.LatencyDiag.TotalLate1s, topMaxMs(result.LatencyDiag.TopSlowConnections))
}

// topMaxMs 返回 TopSlowConnections 里最大的延迟（无数据返回 0）。
func topMaxMs(diags []connDiag) float64 {
	var max float64
	for _, diag := range diags {
		if diag.MaxMs > max {
			max = diag.MaxMs
		}
	}
	return max
}
