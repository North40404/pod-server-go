// 本文件是 **默认关闭** 的进程内排障入口：只有设置 POD_DEBUG_PPROF=1 才在独立 loopback
// 端口上注册 /debug/pprof/*（可选 /debug/sse 埋点快照、/debug/goroutines 全量 goroutine dump）。
//
// 为什么不挂在主监听端口：pprof 会暴露堆栈/内存/CPU 细节，不能出现在生产 HTTP 面（S1 §3.5 只
// 暴露协议端点）；独立端口 + 显式环境变量开关，默认进程行为与未引入前完全一致。
//
// 环境变量（全部默认关闭）：
//   - POD_DEBUG_PPROF=1        启用调试监听（默认地址 127.0.0.1:6060）
//   - POD_DEBUG_PPROF_ADDR     覆盖调试监听地址（只应使用 loopback）
//   - POD_DEBUG_BLOCK=1        SetBlockProfileRate（10000 ns 采样，供 block profile）
//   - POD_DEBUG_MUTEX=1        SetMutexProfileFraction(10)（供 mutex profile）
//   - POD_DEBUG_SSE=1          启用 internal/sse 的端到端分段埋点（/debug/sse 输出快照）
package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"runtime"
	"strings"
	"time"

	"pod-server-go/internal/buildinfo"
	"pod-server-go/internal/sse"
)

// debugDefaultAddr 是调试端口的默认监听地址（只绑 loopback）。
const debugDefaultAddr = "127.0.0.1:6060"

// debugEnvEnabled 判断环境变量是否为真值（"1"/"true"/"yes"/"on"，忽略大小写与空白）。
func debugEnvEnabled(name string) bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(name))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

// sseDebugEnabled 返回是否开启 SSE 分段埋点（POD_DEBUG_SSE=1）。
func sseDebugEnabled() bool { return debugEnvEnabled("POD_DEBUG_SSE") }

// newDebugMux 构造调试端点的路由（不监听；便于单测直接 httptest）。
func newDebugMux(hub *sse.Hub, logger *slog.Logger) *http.ServeMux {
	mux := http.NewServeMux()
	// 标准库 pprof：Profile 支持 ?seconds=，Index 支持 ?debug=1|2（2 = goroutine 全量堆栈）。
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

	// /debug/sse：SSE Hub 指标 + 尾延迟分段埋点快照（未开启埋点时 debug 段为零值）。
	mux.HandleFunc("/debug/sse", func(w http.ResponseWriter, _ *http.Request) {
		var debugStats sse.DebugStats
		if hub != nil {
			debugStats = hub.DebugStats()
		}
		payload := map[string]any{
			"version": buildinfo.Version,
			"commit":  buildinfo.Commit,
			"go":      runtime.Version(),
			"now":     time.Now().UTC().Format(time.RFC3339Nano),
			"hub":     hubStats(hub),
			"debug":   debugStats,
			"runtime": runtimeSnapshot(),
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		encoder := json.NewEncoder(w)
		encoder.SetIndent("", "  ")
		if err := encoder.Encode(payload); err != nil {
			logger.Debug("调试 /debug/sse 输出失败", "err", err)
		}
	})

	// /debug/goroutines：全量 goroutine 堆栈（默认上限 8 MiB，可用 ?bytes= 调整）。
	mux.HandleFunc("/debug/goroutines", func(w http.ResponseWriter, _ *http.Request) {
		buffer := make([]byte, 8<<20)
		written := runtime.Stack(buffer, true)
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write(buffer[:written])
	})
	return mux
}

// hubStats 返回 Hub 指标快照（hub 为 nil 时返回空对象）。
func hubStats(hub *sse.Hub) any {
	if hub == nil {
		return map[string]any{}
	}
	return hub.Stats()
}

// runtimeSnapshot 返回最小的运行时快照（goroutine 数、堆、GC 次数）。
func runtimeSnapshot() map[string]any {
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	return map[string]any{
		"goroutines":      runtime.NumGoroutine(),
		"gomaxprocs":      runtime.GOMAXPROCS(0),
		"heap_alloc_mb":   float64(memory.HeapAlloc) / (1 << 20),
		"heap_sys_mb":     float64(memory.HeapSys) / (1 << 20),
		"num_gc":          memory.NumGC,
		"gc_pause_max_ms": float64(memory.PauseNs[(memory.NumGC+255)%256]) / float64(time.Millisecond),
	}
}

// startDebugServer 在 POD_DEBUG_PPROF=1 时启动独立调试监听；返回幂等关闭函数。
// 默认（未设置环境变量）直接返回空操作，进程不新增监听、不改变任何生产行为。
func startDebugServer(hub *sse.Hub, logger *slog.Logger) func() {
	noop := func() {}
	if !debugEnvEnabled("POD_DEBUG_PPROF") {
		return noop
	}
	if debugEnvEnabled("POD_DEBUG_BLOCK") {
		runtime.SetBlockProfileRate(10_000) // 采样 10µs 以上的阻塞事件
	}
	if debugEnvEnabled("POD_DEBUG_MUTEX") {
		runtime.SetMutexProfileFraction(10)
	}
	addr := strings.TrimSpace(os.Getenv("POD_DEBUG_PPROF_ADDR"))
	if addr == "" {
		addr = debugDefaultAddr
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		logger.Warn("调试 pprof 监听失败（已跳过，不影响服务）", "addr", addr, "err", err)
		return noop
	}
	server := &http.Server{
		Handler:           newDebugMux(hub, logger),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if serveErr := server.Serve(listener); serveErr != nil && serveErr != http.ErrServerClosed {
			logger.Warn("调试 pprof 监听异常退出", "err", serveErr)
		}
	}()
	logger.Warn("调试 pprof 已启用（仅排障用，生产不得开启）",
		"addr", listener.Addr().String(), "sse_debug", sseDebugEnabled())
	return func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if closeErr := server.Shutdown(shutdownCtx); closeErr != nil {
			logger.Debug("关闭调试 pprof 监听失败", "err", closeErr)
		}
	}
}
