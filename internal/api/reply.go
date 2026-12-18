// 本文件是信封与 JSON 输出的唯一实现：所有成功/失败响应都必须经这里写出（协议 §1.2）。
package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
)

// ErrorDetails 是失败信封的可选 details 对象；字段严格取自草案 §1.2 白名单。
// 数值用指针以区分「未输出」与「值为 0」；客户端必须容忍详情缺失与未知键。
type ErrorDetails struct {
	// Field 是触发错误的请求字段/头名（如 invalid_request 的字段定位）。
	Field string `json:"field,omitempty"`
	// Reason 是机读原因（snake_case，如 expired/deleted/attachment_in_use）。
	Reason string `json:"reason,omitempty"`
	// Resource 是资源类型（account/conversation/message/attachment/drive_file/folder/agent/harness）。
	Resource string `json:"resource,omitempty"`
	// Scope 是配额/限流域（attachments/drive/login/upload）。
	Scope string `json:"scope,omitempty"`
	// LimitBytes 是触发上限的字节数。
	LimitBytes *int64 `json:"limitBytes,omitempty"`
	// UsedBytes 是当前已用字节数。
	UsedBytes *int64 `json:"usedBytes,omitempty"`
	// QuotaBytes 是配额字节数。
	QuotaBytes *int64 `json:"quotaBytes,omitempty"`
	// RetryAfterMs 是建议重试等待毫秒（仅 429/503，且同时带 Retry-After 头）。
	RetryAfterMs *int64 `json:"retryAfterMs,omitempty"`
	// CurrentHarnessID 是 409 agent_already_attached 的当前承载 harness（草案 §8.4
	// 「body 带 currentHarnessId」；仅该码输出）。
	CurrentHarnessID string `json:"currentHarnessId,omitempty"`
}

// failureResponse 是失败信封：{ok:false, code, message, details?}（草案 §1.2）。
type failureResponse struct {
	OK      bool          `json:"ok"`
	Code    string        `json:"code"`
	Message string        `json:"message"`
	Details *ErrorDetails `json:"details,omitempty"`
}

// writeJSON 统一输出 JSON：UTF-8 + camelCase + no-store（动态响应不经中间层缓存）。
// 失败信封与成功信封都由本函数落盘，保证 Content-Type 与状态码行为一致。
func (s *Server) writeJSON(w http.ResponseWriter, r *http.Request, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		// 客户端提前断开属正常现象：只记 debug，不污染访问日志与告警。
		s.log.Debug("响应写入失败（客户端可能已断开）", "request_id", requestIDFrom(r), "err", err)
	}
}

// writeFailure 输出失败信封，并按草案 §1.2 为 429/503 补 Retry-After 秒头。
func (s *Server) writeFailure(w http.ResponseWriter, r *http.Request, status int, code, message string, details *ErrorDetails) {
	if details != nil && details.RetryAfterMs != nil {
		if status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable {
			w.Header().Set("Retry-After", retryAfterSeconds(*details.RetryAfterMs))
		}
	}
	s.writeJSON(w, r, status, failureResponse{OK: false, Code: code, Message: message, Details: details})
}

// WriteError 是错误映射层的执行端（S1 §8）：
// 能识别 *Error 就按其状态/code/details 输出；其它错误一律 500 internal，且原因只写日志、不回显给客户端。
// Batch 2 的 domain 错误适配层应把领域错误包装成 *Error 后再交给本函数。
func (s *Server) WriteError(w http.ResponseWriter, r *http.Request, err error) {
	var apiErr *Error
	if errors.As(err, &apiErr) {
		status := apiErr.Status
		if status == 0 {
			status = StatusForCode(apiErr.Code)
		}
		if apiErr.Err != nil {
			s.log.Error("请求处理失败", "request_id", requestIDFrom(r), "code", apiErr.Code, "err", apiErr.Err)
		}
		s.writeFailure(w, r, status, apiErr.Code, apiErr.Message, apiErr.Details)
		return
	}
	s.log.Error("请求处理发生未预期错误", "request_id", requestIDFrom(r), "err", err)
	s.writeFailure(w, r, http.StatusInternalServerError, CodeInternal, "服务器内部错误", nil)
}

// retryAfterSeconds 把毫秒换算成 Retry-After 的秒数（向上取整，最小 1）。
func retryAfterSeconds(milliseconds int64) string {
	seconds := (milliseconds + 999) / 1000
	if seconds < 1 {
		seconds = 1
	}
	return strconv.FormatInt(seconds, 10)
}
