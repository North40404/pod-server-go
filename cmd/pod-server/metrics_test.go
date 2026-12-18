// /metrics 与 SQLite 版本核对的单测（1.0.0 收尾，r-storage 建议）：
//   - MetricsText 输出字段名/格式稳定（Prometheus 文本可解析、必需指标齐全）；
//   - /metrics 端点已注册且公开、provider 缺失时不注册；
//   - 启动期版本核对与 /readyz db 检查 detail 暴露 sqlite 版本。
package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"pod-server-go/internal/api"
	"pod-server-go/internal/buildinfo"
	"pod-server-go/internal/config"
	"pod-server-go/internal/sse"
	"pod-server-go/internal/store"
)

// requiredMetricNames 是 /metrics 必须稳定输出的指标名（看板/告警契约）。
var requiredMetricNames = []string{
	"sqlite_version_info",
	"sqlite_version_ok",
	"sqlite_tx_total",
	"sqlite_tx_wait_ms",
	"sqlite_busy_retries_total",
	"wal_bytes",
	"db_bytes",
	"sse_connections",
	"sse_app_connections",
	"sse_harness_connections",
	"sse_queued_bytes",
	"sse_published_frames_total",
	"sse_dropped_ephemeral_total",
	"sse_dropped_reliable_total",
	"sse_dropped_stale_total",
	"sse_slow_consumers_total",
	"sse_closed_frames_total",
	"sse_replay_truncated_total",
}

// openMetricsTestDB 在临时目录建库并迁移，测试结束关闭（与 main 装配同一套 store 语义）。
func openMetricsTestDB(t *testing.T) *store.DB {
	t.Helper()
	db, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatalf("Open store: %v", err)
	}
	if err := db.Setup(context.Background()); err != nil {
		_ = db.Close()
		t.Fatalf("Setup store: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close store: %v", err)
		}
	})
	return db
}

// parseMetricsExposition 把 Prometheus 文本解析为「指标名 → 样本值文本」。
// 只接受合法的 `name[labels] value` 行；# HELP/# TYPE 行跳过；重复名视为错误。
func parseMetricsExposition(t *testing.T, text string) map[string]string {
	t.Helper()
	samples := make(map[string]string)
	for _, line := range strings.Split(text, "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.ContainsRune(line, '\r') {
			t.Fatalf("指标行含 CR：%q", line)
		}
		fields := strings.Fields(line)
		if len(fields) != 2 {
			t.Fatalf("指标行应为「名字 值」两段：%q", line)
		}
		name := fields[0]
		if index := strings.IndexByte(name, '{'); index >= 0 {
			name = name[:index]
		}
		if _, exists := samples[name]; exists {
			t.Fatalf("指标 %q 重复输出", name)
		}
		if _, err := strconv.ParseInt(fields[1], 10, 64); err != nil {
			t.Fatalf("指标 %q 的值 %q 不是整数：%v", name, fields[1], err)
		}
		samples[name] = fields[1]
	}
	return samples
}

// TestMetricsTextStableFields 校验 /metrics 文本格式与必需字段（回填 README 的监控字段说明）。
func TestMetricsTextStableFields(t *testing.T) {
	db := openMetricsTestDB(t)
	hub := sse.New(sse.Config{Logger: testLogger()})
	provider := newServerMetrics(db, hub, "3.46.0", false)

	text, err := provider.MetricsText(context.Background())
	if err != nil {
		t.Fatalf("MetricsText: %v", err)
	}
	samples := parseMetricsExposition(t, text)
	for _, name := range requiredMetricNames {
		if _, exists := samples[name]; !exists {
			t.Fatalf("缺少必需指标 %q；实际指标 %v", name, samples)
		}
	}
	if !strings.Contains(text, "# TYPE sqlite_tx_total counter") {
		t.Fatal("sqlite_tx_total 应声明为 counter")
	}
	if !strings.Contains(text, "# TYPE sse_connections gauge") {
		t.Fatal("sse_connections 应声明为 gauge")
	}

	// 版本信息行：标签固定且与 store.MinSQLiteVersion 同源；低版本 ok=false + sqlite_version_ok 0。
	wantVersionLine := `sqlite_version_info{version="3.46.0",min_required="` +
		store.MinSQLiteVersion + `",ok="false"} 1`
	if !strings.Contains(text, wantVersionLine) {
		t.Fatalf("版本信息行不符，期望包含 %q", wantVersionLine)
	}
	if samples["sqlite_version_ok"] != "0" {
		t.Fatalf("低版本时 sqlite_version_ok 应为 0，实际 %q", samples["sqlite_version_ok"])
	}

	// 计数与 store 快照一致（Setup 迁移也走 WithinTx，不断言绝对值）。
	if got, want := samples["sqlite_tx_total"], strconv.FormatInt(db.Metrics().TxTotal, 10); got != want {
		t.Fatalf("sqlite_tx_total = %q，store 快照 %q", got, want)
	}
	if samples["sse_connections"] != "0" {
		t.Fatalf("无连接时 sse_connections 应为 0，实际 %q", samples["sse_connections"])
	}
}

// TestMetricsEndpoint 校验 /metrics 端点：公开、text/plain exposition、绕过鉴权也不 401。
func TestMetricsEndpoint(t *testing.T) {
	db := openMetricsTestDB(t)
	hub := sse.New(sse.Config{Logger: testLogger()})
	server, err := api.New(api.Options{
		Config:  config.Default(),
		Build:   buildinfo.Current(),
		Logger:  testLogger(),
		Metrics: newServerMetrics(db, hub, "3.46.0", false),
	})
	if err != nil {
		t.Fatalf("api.New: %v", err)
	}

	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("/metrics 状态码 = %d，期望 200；body=%s", recorder.Code, recorder.Body.String())
	}
	if contentType := recorder.Header().Get("Content-Type"); contentType != "text/plain; version=0.0.4; charset=utf-8" {
		t.Fatalf("/metrics Content-Type = %q", contentType)
	}
	if cacheControl := recorder.Header().Get("Cache-Control"); cacheControl != "no-store" {
		t.Fatalf("/metrics Cache-Control = %q，期望 no-store", cacheControl)
	}
	for _, name := range requiredMetricNames {
		if !strings.Contains(recorder.Body.String(), name) {
			t.Fatalf("/metrics 响应缺少指标 %q", name)
		}
	}

	// 根路径的 endpoints 列表应包含已装配的 /metrics（未装配时不列，见下一个用例）。
	rootRecorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(rootRecorder, httptest.NewRequest(http.MethodGet, "/", nil))
	if !strings.Contains(rootRecorder.Body.String(), `"/metrics"`) {
		t.Fatalf("根路径 endpoints 应包含 /metrics，body=%s", rootRecorder.Body.String())
	}
}

// TestMetricsEndpointAbsentWithoutProvider 确认未注入 provider 时不注册 /metrics（P1-A 单测形态）。
func TestMetricsEndpointAbsentWithoutProvider(t *testing.T) {
	server, err := api.New(api.Options{
		Config: config.Default(),
		Build:  buildinfo.Current(),
		Logger: testLogger(),
	})
	if err != nil {
		t.Fatalf("api.New: %v", err)
	}
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("未注入 provider 时 /metrics 状态码 = %d，期望 404", recorder.Code)
	}
	if !strings.Contains(recorder.Body.String(), "not_found") {
		t.Fatalf("未注入 provider 时应落 404 not_found 信封，body=%s", recorder.Body.String())
	}
	rootRecorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(rootRecorder, httptest.NewRequest(http.MethodGet, "/", nil))
	if strings.Contains(rootRecorder.Body.String(), "/metrics") {
		t.Fatalf("未注入 provider 时根路径不应列出 /metrics，body=%s", rootRecorder.Body.String())
	}
}

// TestCheckSQLiteVersion 校验启动期版本核对：返回驱动实际版本，且达标判定与 store 同源。
func TestCheckSQLiteVersion(t *testing.T) {
	db := openMetricsTestDB(t)
	version, ok := checkSQLiteVersion(context.Background(), db, testLogger())
	if version == "" {
		t.Fatal("启动期应能读到 SQLite 版本")
	}
	if want := store.SQLiteVersionAtLeast(version); ok != want {
		t.Fatalf("checkSQLiteVersion(%q) ok = %v，期望 %v", version, ok, want)
	}
	// nil DB 不应 panic（防御路径）。
	if version, ok := checkSQLiteVersion(context.Background(), nil, testLogger()); version != "" || ok {
		t.Fatalf("nil DB 应返回 (\"\", false)，实际 (%q, %v)", version, ok)
	}
}

// TestReadinessExposesSQLiteVersion 校验 /readyz 的 db 检查 detail 暴露 sqlite 版本（不泄漏路径）。
func TestReadinessExposesSQLiteVersion(t *testing.T) {
	cfg := config.Default()
	cfg.DataDir = t.TempDir()
	db := openMetricsTestDB(t)
	hub := sse.New(sse.Config{Logger: testLogger()})

	readiness := newReadiness(cfg, db, hub, "3.46.0", false)
	checks := readiness.Checks(context.Background())
	var dbCheck *api.Check
	for index := range checks {
		if checks[index].Name == "db" {
			dbCheck = &checks[index]
			break
		}
	}
	if dbCheck == nil {
		t.Fatal("/readyz 缺少 db 检查项")
	}
	if !dbCheck.OK {
		t.Fatalf("db 检查应通过：%+v", *dbCheck)
	}
	if !strings.Contains(dbCheck.Detail, "sqlite=3.46.0") {
		t.Fatalf("db.detail 应包含 sqlite 版本，实际 %q", dbCheck.Detail)
	}
	if !strings.Contains(dbCheck.Detail, "低于建议") {
		t.Fatalf("低于建议版本时 db.detail 应带升级提示，实际 %q", dbCheck.Detail)
	}
	for _, leak := range []string{cfg.DataDir, "pod-server.sqlite", "token"} {
		if strings.Contains(dbCheck.Detail, leak) {
			t.Fatalf("db.detail 不得泄漏 %q：%q", leak, dbCheck.Detail)
		}
	}

	// 达标版本：detail 只有版本、无升级提示。
	okReadiness := newReadiness(cfg, db, hub, "3.51.3", true)
	okChecks := okReadiness.Checks(context.Background())
	for _, check := range okChecks {
		if check.Name != "db" {
			continue
		}
		if check.Detail != "sqlite=3.51.3" {
			t.Fatalf("达标版本 db.detail = %q，期望 sqlite=3.51.3", check.Detail)
		}
	}
}

// TestMetricsTextNilInputs 校验 nil store/hub 时渲染不 panic（排障/延迟装配防御）。
func TestMetricsTextNilInputs(t *testing.T) {
	provider := newServerMetrics(nil, nil, "", false)
	text, err := provider.MetricsText(context.Background())
	if err != nil {
		t.Fatalf("MetricsText(nil): %v", err)
	}
	samples := parseMetricsExposition(t, text)
	if samples["sqlite_version_ok"] != "0" || samples["sqlite_tx_total"] != "0" {
		t.Fatalf("nil 输入应输出零值指标，实际 %v", samples)
	}
	if !strings.Contains(text, `version="unknown"`) {
		t.Fatalf("版本缺失时应输出 unknown，text=%s", text)
	}

	// 时间无关：固定输入渲染两次结果一致（字段顺序稳定）。
	again, err := provider.MetricsText(context.Background())
	if err != nil || again != text {
		t.Fatalf("同一输入两次渲染应一致：err=%v", err)
	}
}
