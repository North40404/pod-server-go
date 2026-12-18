// 本文件覆盖默认关闭的调试入口：环境变量开关解析、/debug/sse 与 /debug/pprof/* 路由，
// 以及未开启时 startDebugServer 不做任何监听（生产默认行为不变）。
package main

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
)

// testLogger 返回丢弃日志（测试不打印调试告警）。
func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// TestDebugEnvEnabled 覆盖真值解析（1/true/yes/on 及空白、大小写）。
func TestDebugEnvEnabled(t *testing.T) {
	cases := map[string]bool{
		"1": true, "true": true, "TRUE": true, "yes": true, "on": true, " 1 ": true,
		"": false, "0": false, "false": false, "no": false, "2": false,
	}
	for value, want := range cases {
		t.Setenv("POD_DEBUG_PPROF", value)
		if got := debugEnvEnabled("POD_DEBUG_PPROF"); got != want {
			t.Fatalf("POD_DEBUG_PPROF=%q: got %v want %v", value, got, want)
		}
	}
}

// TestStartDebugServerDisabledByDefault 确认未设置环境变量时不监听、返回可安全调用的空操作。
func TestStartDebugServerDisabledByDefault(t *testing.T) {
	t.Setenv("POD_DEBUG_PPROF", "")
	stop := startDebugServer(nil, testLogger())
	if stop == nil {
		t.Fatal("startDebugServer 应返回非 nil 关闭函数")
	}
	stop() // 幂等：不 panic
	stop()
}

// TestDebugMuxSSEEndpoint 确认 /debug/sse 返回 JSON 且包含 hub/debug/runtime 段（hub 为 nil 也不 panic）。
func TestDebugMuxSSEEndpoint(t *testing.T) {
	mux := newDebugMux(nil, testLogger())
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/debug/sse", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("/debug/sse 状态码=%d，期望 200", recorder.Code)
	}
	var payload map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatalf("/debug/sse 不是合法 JSON: %v", err)
	}
	for _, key := range []string{"version", "go", "hub", "debug", "runtime"} {
		if _, ok := payload[key]; !ok {
			t.Fatalf("/debug/sse 缺少字段 %q: %v", key, payload)
		}
	}
	debugStats, ok := payload["debug"].(map[string]any)
	if !ok || len(debugStats) == 0 {
		t.Fatalf("/debug/sse 的 debug 段应为埋点快照: %v", payload["debug"])
	}
}

// TestDebugMuxPprofAndGoroutines 确认 pprof 索引与 goroutine dump 路由可用。
func TestDebugMuxPprofAndGoroutines(t *testing.T) {
	mux := newDebugMux(nil, testLogger())
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("/debug/pprof/ 状态码=%d，期望 200", recorder.Code)
	}
	goroutineRecorder := httptest.NewRecorder()
	mux.ServeHTTP(goroutineRecorder, httptest.NewRequest(http.MethodGet, "/debug/goroutines", nil))
	if goroutineRecorder.Code != http.StatusOK || goroutineRecorder.Body.Len() == 0 {
		t.Fatalf("/debug/goroutines 应返回堆栈文本（code=%d len=%d）",
			goroutineRecorder.Code, goroutineRecorder.Body.Len())
	}
}
