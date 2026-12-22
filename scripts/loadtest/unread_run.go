// 本文件实现 §loadtest unread-run§：用 seed JSON 中的 N 个 app token 并发出
// GET /conversations?limit=L，测会话列表（未读红点精确 COUNT）的 HTTP 延迟/吞吐。
//
// 负载模型是 closed-loop：concurrency 个 worker，每个 worker 复用自己的
// Authorization: Bearer token 串行反复请求，直到测量时间结束（不新起下一轮）。
// 连接复用标准 net/http Transport；返回体完整读完后才记 latency（与真实客户端相同）。
// 结果只包含聚合数据，不含 seed token。

package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const unreadRunResultVersion = 1

type unreadRunConfigOut struct {
	Concurrency int     `json:"concurrency"`
	Limit       int     `json:"limit"`
	WarmupSec   float64 `json:"warmupSec"`
	DurationSec float64 `json:"durationSec"`
	TimeoutSec  float64 `json:"timeoutSec"`
	DebugURL    string  `json:"debugUrl,omitempty"`
}

type unreadDBPoolSnapshot struct {
	MaxOpenConnections int     `json:"maxOpenConnections"`
	OpenConnections    int     `json:"openConnections"`
	InUse              int     `json:"inUse"`
	Idle               int     `json:"idle"`
	WaitCount          int64   `json:"waitCount"`
	WaitDurationMs     float64 `json:"waitDurationMs"`
	MaxIdleClosed      int64   `json:"maxIdleClosed"`
	MaxIdleTimeClosed  int64   `json:"maxIdleTimeClosed"`
	MaxLifetimeClosed  int64   `json:"maxLifetimeClosed"`
}

type unreadPreflight struct {
	CheckedConversations int    `json:"checkedConversations"`
	ExpectedUnread       int64  `json:"expectedUnread"`
	ExpectedReadSeq      int64  `json:"expectedReadSeq"`
	UnreadMismatches     int    `json:"unreadMismatches"`
	ReadSeqMismatches    int    `json:"readSeqMismatches"`
	LastSeqMismatches    int    `json:"lastSeqMismatches"`
	LastMessageMissing   int    `json:"lastMessageMissing"`
	NextCursorOK         bool   `json:"nextCursorOk"`
	MismatchSample       string `json:"mismatchSample,omitempty"`
}

type unreadSeriesPoint struct {
	Second    int   `json:"second"`
	Requests  int64 `json:"requests"`
	Responses int64 `json:"responses"`
	OK        int64 `json:"ok"`
	Errors    int64 `json:"errors"`
}

type unreadPhaseResult struct {
	Attempts          int64               `json:"attempts"`
	Responses         int64               `json:"responses"`
	OK                int64               `json:"ok"`
	Failed            int64               `json:"failed"`
	Timeouts          int64               `json:"timeouts"`
	StatusCounts      map[string]int64    `json:"statusCounts"`
	ErrorKinds        map[string]int64    `json:"errorKinds"`
	ErrorSamples      []string            `json:"errorSamples,omitempty"`
	Latency           metric              `json:"latency"`
	LatencyOK         metric              `json:"latencyOk"`
	ResponseBytes     int64               `json:"responseBytes"`
	AvgResponseBytes  float64             `json:"avgResponseBytes"`
	ElapsedSec        float64             `json:"elapsedSec"`
	QPS               float64             `json:"qps"`
	OKQPS             float64             `json:"okQps"`
	MinWorkerRequests int64               `json:"minWorkerRequests"`
	MaxWorkerRequests int64               `json:"maxWorkerRequests"`
	Series            []unreadSeriesPoint `json:"series"`
}

type unreadRunResult struct {
	Version            int                   `json:"version"`
	StartedAt          string                `json:"startedAt"`
	FinishedAt         string                `json:"finishedAt"`
	BaseURL            string                `json:"baseUrl"`
	SeedFile           string                `json:"seedFile"`
	Protocol           int                   `json:"protocol"`
	ServerVersion      string                `json:"serverVersion"`
	Seed               unreadSeedConfig      `json:"seed"`
	Config             unreadRunConfigOut    `json:"config"`
	DBPoolBefore       *unreadDBPoolSnapshot `json:"dbPoolBefore,omitempty"`
	DBPoolAfter        *unreadDBPoolSnapshot `json:"dbPoolAfter,omitempty"`
	MeasureStartUnixMs int64                 `json:"measureStartUnixMs"`
	MeasureEndUnixMs   int64                 `json:"measureEndUnixMs"`
	Preflight          unreadPreflight       `json:"preflight"`
	Postflight         unreadPreflight       `json:"postflight"`
	WarmupAttempts     int64                 `json:"warmupAttempts"`
	WarmupErrors       int64                 `json:"warmupErrors"`
	WarmupResponses    int64                 `json:"warmupResponses"`
	WarmupTimeouts     int64                 `json:"warmupTimeouts"`
	WarmupStatusCounts map[string]int64      `json:"warmupStatusCounts,omitempty"`
	WarmupErrorKinds   map[string]int64      `json:"warmupErrorKinds,omitempty"`
	WarmupErrorSamples []string              `json:"warmupErrorSamples,omitempty"`
	WarmupElapsedSec   float64               `json:"warmupElapsedSec"`
	Measure            unreadPhaseResult     `json:"measure"`
}

func unreadRunCmd(args []string) int {
	flags := flag.NewFlagSet("unread-run", flag.ContinueOnError)
	seedPath := flags.String("seed", "", "unread-seed 输出的 seed JSON")
	baseURL := flags.String("base-url", "", "服务端 base URL（只用回环/内网）")
	concurrency := flags.Int("concurrency", 300, "并发 HTTP 客户端数（≤ seed clients）")
	warmupSec := flags.Float64("warmup", 3, "预热秒数（不计入测量）")
	durationSec := flags.Float64("duration", 15, "测量秒数")
	limit := flags.Int("limit", 50, "GET /conversations?limit= 的页大小（协议上限 200）")
	timeout := flags.Duration("timeout", 30*time.Second, "单请求超时")
	debugURL := flags.String("debug-url", "", "可选：排障监听 base URL（如 http://127.0.0.1:6062，用于 /debug/dbpool 前后快照）")
	out := flags.String("out", "", "结果 JSON 输出路径（必填）")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if *seedPath == "" || *baseURL == "" || *out == "" || *concurrency <= 0 || *durationSec <= 0 || *warmupSec < 0 || *limit <= 0 || *limit > 200 || *timeout <= 0 {
		fmt.Fprintln(os.Stderr, "unread-run: -seed、-base-url、-out 必填；concurrency/duration/limit/timeout 必须为正且 limit ≤ 200")
		flags.Usage()
		return 2
	}
	seed, err := loadUnreadSeed(*seedPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "unread-run: %v\n", err)
		return 1
	}
	if *concurrency > len(seed.Clients) {
		fmt.Fprintf(os.Stderr, "unread-run: -concurrency=%d 超过 seed clients=%d\n", *concurrency, len(seed.Clients))
		return 2
	}
	clients := seed.Clients[:*concurrency]
	cfg := unreadRunConfigOut{Concurrency: *concurrency, Limit: *limit, WarmupSec: *warmupSec, DurationSec: *durationSec, TimeoutSec: timeout.Seconds(), DebugURL: strings.TrimRight(*debugURL, "/")}
	res, err := runUnreadLoad(context.Background(), *baseURL, *seedPath, seed, clients, cfg, *timeout)
	if err != nil {
		fmt.Fprintf(os.Stderr, "unread-run: %v\n", err)
		return 1
	}
	raw, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "unread-run: 序列化结果: %v\n", err)
		return 1
	}
	raw = append(raw, '\n')
	if dir := filepath.Dir(*out); dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			fmt.Fprintf(os.Stderr, "unread-run: 创建输出目录: %v\n", err)
			return 1
		}
	}
	if err := os.WriteFile(*out, raw, 0o600); err != nil {
		fmt.Fprintf(os.Stderr, "unread-run: 写入 %s: %v\n", *out, err)
		return 1
	}
	m := res.Measure
	fmt.Printf("unread-run: state=%s concurrency=%d limit=%d attempts=%d ok=%d failed=%d qps=%.1f p50=%.2fms p95=%.2fms p99=%.2fms timeouts=%d → %s\n",
		seed.Config.CursorState, cfg.Concurrency, cfg.Limit, m.Attempts, m.OK, m.Failed, m.QPS, m.Latency.P50Ms, m.Latency.P95Ms, m.Latency.P99Ms, m.Timeouts, *out)
	return 0
}

func loadUnreadSeed(path string) (*unreadSeedFile, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("读取 seed: %w", err)
	}
	var seed unreadSeedFile
	if err := json.Unmarshal(raw, &seed); err != nil {
		return nil, fmt.Errorf("解析 seed JSON: %w", err)
	}
	if seed.Version != unreadSeedVersion || len(seed.Clients) == 0 || seed.Config.ConversationsPerAccount <= 0 || seed.Config.MessagesPerConversation <= 0 ||
		(seed.Config.CursorState != unreadStateAllRead && seed.Config.CursorState != unreadStateManyUnread) {
		return nil, fmt.Errorf("seed 格式/版本不符或缺少客户端/配置（version=%d clients=%d）", seed.Version, len(seed.Clients))
	}
	return &seed, nil
}

// classifyUnreadError 把 transport/deadline 错误归类为可汇总的字符串。
func classifyUnreadError(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "timeout"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	return "network"
}

func unreadEndpoint(baseURL string, limit int) string {
	return strings.TrimRight(baseURL, "/") + "/conversations?limit=" + strconv.Itoa(limit)
}

func runUnreadLoad(ctx context.Context, baseURL, seedPath string, seed *unreadSeedFile, clients []unreadSeedClient, cfg unreadRunConfigOut, timeout time.Duration) (*unreadRunResult, error) {
	baseURL = strings.TrimRight(baseURL, "/")
	transport := &http.Transport{
		Proxy:               nil,
		MaxIdleConns:        cfg.Concurrency * 2,
		MaxIdleConnsPerHost: cfg.Concurrency * 2,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
	}
	client := &http.Client{Transport: transport, Timeout: timeout}
	defer transport.CloseIdleConnections()

	info, err := fetchUnreadServerInfo(ctx, client, baseURL)
	if err != nil {
		return nil, fmt.Errorf("读取 /info: %w", err)
	}
	if info.Protocol != 4 {
		return nil, fmt.Errorf("/info.protocol=%d，期望协议 4", info.Protocol)
	}
	endpoint := unreadEndpoint(baseURL, cfg.Limit)
	pre, err := probeUnreadEndpoint(ctx, client, endpoint, clients[0].Token, seed.Config, cfg.Limit)
	if err != nil {
		return nil, fmt.Errorf("preflight: %w", err)
	}

	startedAt := time.Now().UTC()
	warmupStart := time.Now()
	warmupAttempts := int64(0)
	warmupErrors := int64(0)
	warmupResponses := int64(0)
	warmupTimeouts := int64(0)
	var warmupStatusCounts, warmupErrorKinds map[string]int64
	var warmupErrorSamples []string
	if cfg.WarmupSec > 0 {
		warm := runUnreadPhase(ctx, endpoint, clients, time.Duration(cfg.WarmupSec*float64(time.Second)), client, false)
		warmupAttempts = warm.Attempts
		warmupErrors = warm.Attempts - warm.OK
		warmupResponses = warm.Responses
		warmupTimeouts = warm.Timeouts
		warmupStatusCounts = warm.StatusCounts
		warmupErrorKinds = warm.ErrorKinds
		warmupErrorSamples = warm.ErrorSamples
		_ = warmupStart
	}

	var dbPoolBefore, dbPoolAfter *unreadDBPoolSnapshot
	if cfg.DebugURL != "" {
		dbPoolBefore, err = fetchUnreadDBPool(ctx, client, cfg.DebugURL)
		if err != nil {
			return nil, fmt.Errorf("dbpool before: %w", err)
		}
	}
	phaseStart := time.Now()
	measure := runUnreadPhase(ctx, endpoint, clients, time.Duration(cfg.DurationSec*float64(time.Second)), client, true)
	phaseEnd := time.Now()
	if cfg.DebugURL != "" {
		dbPoolAfter, err = fetchUnreadDBPool(ctx, client, cfg.DebugURL)
		if err != nil {
			return nil, fmt.Errorf("dbpool after: %w", err)
		}
	}
	post, err := probeUnreadEndpoint(ctx, client, endpoint, clients[0].Token, seed.Config, cfg.Limit)
	if err != nil {
		return nil, fmt.Errorf("postflight: %w", err)
	}
	fi := time.Now().UTC()
	return &unreadRunResult{
		Version: unreadRunResultVersion, StartedAt: startedAt.Format(time.RFC3339Nano), FinishedAt: fi.Format(time.RFC3339Nano),
		BaseURL: baseURL, SeedFile: seedPath, Protocol: info.Protocol, ServerVersion: info.Version, Seed: seed.Config, Config: cfg,
		DBPoolBefore: dbPoolBefore, DBPoolAfter: dbPoolAfter,
		MeasureStartUnixMs: phaseStart.UnixMilli(), MeasureEndUnixMs: phaseEnd.UnixMilli(),
		Preflight: pre, Postflight: post,
		WarmupAttempts: warmupAttempts, WarmupErrors: warmupErrors, WarmupResponses: warmupResponses, WarmupTimeouts: warmupTimeouts,
		WarmupStatusCounts: warmupStatusCounts, WarmupErrorKinds: warmupErrorKinds, WarmupErrorSamples: warmupErrorSamples, WarmupElapsedSec: phaseStart.Sub(warmupStart).Seconds(),
		Measure: measure,
	}, nil
}

type unreadServerInfo struct {
	Protocol int    `json:"protocol"`
	Version  string `json:"version"`
	Name     string `json:"name"`
}

func fetchUnreadServerInfo(ctx context.Context, client *http.Client, baseURL string) (unreadServerInfo, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/info", nil)
	if err != nil {
		return unreadServerInfo{}, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return unreadServerInfo{}, err
	}
	defer resp.Body.Close()
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return unreadServerInfo{}, fmt.Errorf("GET /info 状态 %d: %.300s", resp.StatusCode, body)
	}
	if readErr != nil {
		return unreadServerInfo{}, readErr
	}
	var info unreadServerInfo
	if err := json.Unmarshal(body, &info); err != nil {
		return unreadServerInfo{}, err
	}
	return info, nil
}

// fetchUnreadDBPool 读取服务端排障监听（POD_DEBUG_PPROF=1 时的 /debug/dbpool）的 sql.DBStats 快照。
func fetchUnreadDBPool(ctx context.Context, client *http.Client, debugBaseURL string) (*unreadDBPoolSnapshot, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(debugBaseURL, "/")+"/debug/dbpool", nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET /debug/dbpool 状态 %d: %.300s", resp.StatusCode, body)
	}
	var snapshot unreadDBPoolSnapshot
	if err := json.Unmarshal(body, &snapshot); err != nil {
		return nil, fmt.Errorf("解析 /debug/dbpool: %w", err)
	}
	return &snapshot, nil
}

// unreadProbeEnvelope 只解码 preflight 需要的字段，避免在大负载循环里做完整 JSON 解析。
type unreadProbeEnvelope struct {
	OK            bool `json:"ok"`
	Conversations []struct {
		ConversationID string `json:"conversationId"`
		Unread         int64  `json:"unread"`
		ReadSeq        int64  `json:"readSeq"`
		LastSeq        int64  `json:"lastSeq"`
		LastMessage    *struct {
			Seq int64 `json:"seq"`
		} `json:"lastMessage"`
	} `json:"conversations"`
	NextCursor *string `json:"nextCursor"`
}

func probeUnreadEndpoint(ctx context.Context, client *http.Client, endpoint, token string, seed unreadSeedConfig, limit int) (unreadPreflight, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return unreadPreflight{}, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := client.Do(req)
	if err != nil {
		return unreadPreflight{}, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return unreadPreflight{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return unreadPreflight{}, fmt.Errorf("状态 %d: %.300s", resp.StatusCode, body)
	}
	var env unreadProbeEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		return unreadPreflight{}, fmt.Errorf("解析响应: %w", err)
	}
	if !env.OK {
		return unreadPreflight{}, fmt.Errorf("响应 ok=false: %.300s", body)
	}
	expectedCount := seed.ConversationsPerAccount
	if limit < expectedCount {
		expectedCount = limit
	}
	expectedUnread := int64(seed.MessagesPerConversation)
	expectedReadSeq := int64(0)
	if seed.CursorState == unreadStateAllRead {
		expectedUnread = 0
		expectedReadSeq = int64(seed.MessagesPerConversation)
	}
	p := unreadPreflight{CheckedConversations: len(env.Conversations), ExpectedUnread: expectedUnread, ExpectedReadSeq: expectedReadSeq}
	for idx, c := range env.Conversations {
		if c.Unread != expectedUnread {
			p.UnreadMismatches++
			if p.MismatchSample == "" {
				p.MismatchSample = fmt.Sprintf("idx=%d id=%s unread=%d want=%d", idx, c.ConversationID, c.Unread, expectedUnread)
			}
		}
		if c.ReadSeq != expectedReadSeq {
			p.ReadSeqMismatches++
		}
		if c.LastSeq != int64(seed.MessagesPerConversation) {
			p.LastSeqMismatches++
		}
		if c.LastMessage == nil {
			p.LastMessageMissing++
		} else if c.LastMessage.Seq != c.LastSeq {
			p.LastSeqMismatches++
		}
	}
	p.NextCursorOK = (env.NextCursor != nil) == (seed.ConversationsPerAccount > limit)
	if p.CheckedConversations != expectedCount || p.UnreadMismatches != 0 || p.ReadSeqMismatches != 0 || p.LastSeqMismatches != 0 || p.LastMessageMissing != 0 || !p.NextCursorOK {
		return p, fmt.Errorf("预检未通过: conv=%d/%d unreadMismatch=%d readSeqMismatch=%d lastSeqMismatch=%d lastMsgMissing=%d nextCursorOK=%v sample=%s",
			p.CheckedConversations, expectedCount, p.UnreadMismatches, p.ReadSeqMismatches, p.LastSeqMismatches, p.LastMessageMissing, p.NextCursorOK, p.MismatchSample)
	}
	return p, nil
}

type unreadPhaseCollector struct {
	mu           sync.Mutex
	start        time.Time
	attempts     int64
	responses    int64
	ok           int64
	timeouts     int64
	statusCounts map[string]int64
	errorKinds   map[string]int64
	bytes        int64
	latencyAll   []int64
	latencyOK    []int64
	seriesReq    []int64
	seriesResp   []int64
	seriesOK     []int64
	seriesErr    []int64
	errorSamples []string
}

func newUnreadPhaseCollector(start time.Time) *unreadPhaseCollector {
	return &unreadPhaseCollector{start: start, statusCounts: map[string]int64{}, errorKinds: map[string]int64{},
		latencyAll: make([]int64, 0, 1024), latencyOK: make([]int64, 0, 1024)}
}

func (c *unreadPhaseCollector) grow(second int) {
	for len(c.seriesReq) <= second {
		c.seriesReq = append(c.seriesReq, 0)
		c.seriesResp = append(c.seriesResp, 0)
		c.seriesOK = append(c.seriesOK, 0)
		c.seriesErr = append(c.seriesErr, 0)
	}
}

func (c *unreadPhaseCollector) record(attemptAt time.Time, status int, transportErr error, readErr error, n int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.attempts++
	if status != 0 {
		c.responses++
		c.statusCounts[strconv.Itoa(status)]++
	}
	c.bytes += n
	elapsed := time.Since(attemptAt).Nanoseconds()
	c.latencyAll = append(c.latencyAll, elapsed)
	finish := time.Now()
	second := int(finish.Sub(c.start) / time.Second)
	if second < 0 {
		second = 0
	}
	c.grow(second)
	c.seriesReq[second]++
	if status != 0 {
		c.seriesResp[second]++
	}
	kind := classifyUnreadError(transportErr)
	if kind == "" && readErr != nil {
		kind = classifyUnreadError(readErr)
	}
	if kind != "" {
		c.errorKinds[kind]++
		if len(c.errorSamples) < 5 {
			c.errorSamples = append(c.errorSamples, fmt.Sprintf("kind=%s transportErr=%v readErr=%v", kind, transportErr, readErr))
		}
		if kind == "timeout" {
			c.timeouts++
		}
		c.seriesErr[second]++
		return
	}
	if status != http.StatusOK {
		key := fmt.Sprintf("http_%d", status)
		c.errorKinds[key]++
		c.seriesErr[second]++
		return
	}
	c.ok++
	c.latencyOK = append(c.latencyOK, elapsed)
	c.seriesOK[second]++
}

func runUnreadPhase(ctx context.Context, endpoint string, clients []unreadSeedClient, duration time.Duration, client *http.Client, collect bool) unreadPhaseResult {
	start := time.Now()
	deadline := start.Add(duration)
	collector := newUnreadPhaseCollector(start)
	workerAttempts := make([]int64, len(clients))
	var wg sync.WaitGroup
	for idx := range clients {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			token := clients[idx].Token
			var localAttempts int64
			for time.Now().Before(deadline) {
				localAttempts++
				attemptAt := time.Now()
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
				status := 0
				var n int64
				var readErr error
				if err == nil {
					req.Header.Set("Authorization", "Bearer "+token)
					resp, doErr := client.Do(req)
					if doErr != nil {
						err = doErr
					} else {
						status = resp.StatusCode
						n, readErr = io.Copy(io.Discard, resp.Body)
						_ = resp.Body.Close()
					}
				}
				collector.record(attemptAt, status, err, readErr, n)
			}
			workerAttempts[idx] = localAttempts
		}(idx)
	}
	wg.Wait()
	elapsed := time.Since(start)
	if !collect {
		return unreadPhaseResult{Attempts: collector.attempts, Responses: collector.responses, OK: collector.ok, Failed: collector.attempts - collector.ok, Timeouts: collector.timeouts,
			StatusCounts: copyInt64Map(collector.statusCounts), ErrorKinds: copyInt64Map(collector.errorKinds), ErrorSamples: collector.errorSamples, ElapsedSec: elapsed.Seconds()}
	}
	collector.mu.Lock()
	all := append([]int64(nil), collector.latencyAll...)
	okSamples := append([]int64(nil), collector.latencyOK...)
	statuses := copyInt64Map(collector.statusCounts)
	errorKinds := copyInt64Map(collector.errorKinds)
	series := make([]unreadSeriesPoint, len(collector.seriesReq))
	for i := range series {
		series[i] = unreadSeriesPoint{Second: i, Requests: collector.seriesReq[i], Responses: collector.seriesResp[i], OK: collector.seriesOK[i], Errors: collector.seriesErr[i]}
	}
	attempts := collector.attempts
	responses := collector.responses
	ok := collector.ok
	timeouts := collector.timeouts
	readBytes := collector.bytes
	collector.mu.Unlock()
	var minW, maxW int64
	if len(workerAttempts) > 0 {
		minW, maxW = workerAttempts[0], workerAttempts[0]
		for _, n := range workerAttempts[1:] {
			if n < minW {
				minW = n
			}
			if n > maxW {
				maxW = n
			}
		}
	}
	avgBytes := 0.0
	if responses > 0 {
		avgBytes = float64(readBytes) / float64(responses)
	}
	elapsedSec := elapsed.Seconds()
	qps := 0.0
	if elapsedSec > 0 {
		qps = float64(attempts) / elapsedSec
	}
	okQps := 0.0
	if elapsedSec > 0 {
		okQps = float64(ok) / elapsedSec
	}
	return unreadPhaseResult{
		Attempts: attempts, Responses: responses, OK: ok, Failed: attempts - ok, Timeouts: timeouts,
		StatusCounts: statuses, ErrorKinds: errorKinds, ErrorSamples: collector.errorSamples, Latency: summarize(all), LatencyOK: summarize(okSamples),
		ResponseBytes: readBytes, AvgResponseBytes: avgBytes, ElapsedSec: elapsedSec, QPS: qps, OKQPS: okQps,
		MinWorkerRequests: minW, MaxWorkerRequests: maxW, Series: series,
	}
}

func copyInt64Map(in map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
