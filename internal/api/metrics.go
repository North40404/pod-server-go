// 本文件实现只读运维指标端点 GET /metrics（1.0.0 收尾的存储/SSE 可观测性出口）。
//
// 设计：
//   - 输出 Prometheus 文本 exposition 格式（text/plain; version=0.0.4），不引入任何监控/序列化依赖；
//   - 指标内容由 main 聚合后注入（MetricsProvider）：api 不 import store（S1 §6.2 分层），也不读文件；
//   - 只读、无副作用：一次请求只做原子读取与文件 stat（由 provider 实现），不写库、不改变任何状态；
//   - 公开端点（与 /healthz、/readyz 同组），建议部署时只对本机/内网暴露；不带鉴权、无协议语义。
package api

import (
	"context"
	"io"
	"net/http"
)

// MetricsProvider 是 /metrics 的只读文本提供者（Prometheus 文本格式）。
// 由 main 装配（聚合 store 与 sse 指标）；未注入时不注册 /metrics 路由。
type MetricsProvider interface {
	// MetricsText 返回一次完整的 Prometheus 文本 exposition；error 时 handler 返回 500 internal。
	MetricsText(ctx context.Context) (string, error)
}

// metricsContentType 是 Prometheus 文本 exposition 的标准 Content-Type。
const metricsContentType = "text/plain; version=0.0.4; charset=utf-8"

// handleMetrics 输出指标文本；采集失败按通用 500 internal 信封返回（内部原因只进日志）。
func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if s.metrics == nil {
		// 防御：未注入 provider 时路由不会注册，这里只兜底 404（不暴露内部状态）。
		s.handleNotFound(w, r)
		return
	}
	text, err := s.metrics.MetricsText(r.Context())
	if err != nil {
		s.log.Warn("采集指标失败", "request_id", requestIDFrom(r), "err", err)
		s.writeFailure(w, r, http.StatusInternalServerError, CodeInternal, "服务器内部错误", nil)
		return
	}
	w.Header().Set("Content-Type", metricsContentType)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	if _, err := io.WriteString(w, text); err != nil {
		// 客户端提前断开属正常现象：只记 debug，不污染访问日志与告警。
		s.log.Debug("指标响应写入失败（客户端可能已断开）", "request_id", requestIDFrom(r), "err", err)
	}
}
