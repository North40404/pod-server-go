// 本文件是错误映射层的「代码/状态码」一半：typed error 与 §1.5 权威矩阵的 Go 副本。
package api

import (
	"fmt"
	"net/http"
)

// 通用错误码（草案 §1.5）。域内错误码由 Batch 2 各域用 NewError/StatusForCode 使用。
const (
	// CodeInternal 表示未预期异常，对外不暴露内部细节。
	CodeInternal = "internal"
	// CodeNotFound 是未知路由与「不存在或不可见」资源的通用码（文件域另带 details.resource/reason）。
	CodeNotFound = "not_found"
	// CodeUnavailable 是 503 维护中/DB 忙/只读/未就绪（/readyz 503 同码）。
	CodeUnavailable = "unavailable"
)

// Error 是可映射为协议失败信封的 API 错误：HTTP 状态 + snake_case code + 中文用户文案 + 可选 details。
//
// 三段式映射（S1 §8）：domain 返回 typed error → api 用 WriteError 统一输出
// {ok:false,code,message[,details]} → 未预期错误由 recover 中间件兜底。
// 同一 code 只允许对应一个状态码（草案 §1.5/§1.6）；构造时由 StatusForCode 保证。
type Error struct {
	// Status 是 HTTP 状态码；构造器会按 code 自动填好。
	Status int
	// Code 是协议错误码（snake_case）。
	Code string
	// Message 是给用户看的中文文案。
	Message string
	// Details 是可选机读细节（白名单字段）。
	Details *ErrorDetails
	// Err 是底层原因，只进日志、不回给客户端。
	Err error
}

// Error 实现 error 接口，便于用 errors.As 识别 *Error。
func (e *Error) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("%s (%d): %s: %v", e.Code, e.Status, e.Message, e.Err)
	}
	return fmt.Sprintf("%s (%d): %s", e.Code, e.Status, e.Message)
}

// Unwrap 暴露底层原因，便于日志与 errors.Is/As。
func (e *Error) Unwrap() error {
	return e.Err
}

// NewError 按草案 §1.5 矩阵推导状态码，构造 API 错误。
func NewError(code, message string) *Error {
	return &Error{Status: StatusForCode(code), Code: code, Message: message}
}

// WrapError 构造带底层原因的 API 错误；原因只进日志，不回给客户端。
func WrapError(code, message string, cause error) *Error {
	return &Error{Status: StatusForCode(code), Code: code, Message: message, Err: cause}
}

// InternalError 把未预期错误包装为对外 500 internal（不暴露内部细节，S1 §8 安全要求）。
func InternalError(cause error) *Error {
	return &Error{
		Status:  http.StatusInternalServerError,
		Code:    CodeInternal,
		Message: "服务器内部错误",
		Err:     cause,
	}
}

// WithDetails 附加 details 并返回自身，便于链式构造。
func (e *Error) WithDetails(details *ErrorDetails) *Error {
	e.Details = details
	return e
}

// StatusForCode 返回草案 §1.5 权威矩阵中 code 对应的 HTTP 状态码；
// 未登记的 code 一律按 500 internal 处理（新增 code 必须先回填矩阵，§1.6）。
func StatusForCode(code string) int {
	if status, ok := statusByCode[code]; ok {
		return status
	}
	return http.StatusInternalServerError
}

// statusByCode 是草案 §1.5 全量 (status, code) 矩阵的 Go 侧副本：同一 code 只允许一个状态码。
// 维护规则（§1.6）：新增 code 必须同时更新协议矩阵与 fixtures，禁止一个 code 两个状态。
var statusByCode = buildStatusByCode()

// buildStatusByCode 按状态码分组展开矩阵，避免同一 code 在不同分组间重复登记。
func buildStatusByCode() map[string]int {
	codesByStatus := map[int][]string{
		http.StatusBadRequest: {
			// 认证（§1.5 认证域 400；账号系统 v0.3 删除 invalid_username）
			"invalid_json", "invalid_password", "invalid_nickname",
			"invalid_pubkey", "invalid_signature", "invalid_device_name",
			"invalid_pairing_code", "invalid_confirm",
			"invalid_proof", "invalid_recovery_pubkey", "invalid_roles",
			"cannot_purge_current_device",
			// 社交（§1.5 社交域 400）
			"invalid_account_id", "self_relation", "invalid_message", "invalid_direction",
			"invalid_privacy_setting", "invalid_cursor", "invalid_limit",
			// 会话（§1.5 会话域 400）
			"invalid_conversation_id", "invalid_type", "invalid_peer",
			"empty_message", "text_too_long", "invalid_attachments", "invalid_mentions",
			"invalid_reply", "missing_client_msg_id", "invalid_client_msg_id",
			// 分页（§1.5 分页 400）
			"invalid_seq", "invalid_since",
			// 群（§1.5 群 400）
			"invalid_group_name", "invalid_avatar", "invalid_member", "invalid_invitee",
			"invalid_role", "invalid_rules", "invalid_join_policy", "invalid_visibility",
			"invalid_grant", "too_many_mentions",
			// harness（§1.5 harness 400）
			"invalid_harness_type", "invalid_harness_name", "invalid_capabilities",
			"invalid_agent_name", "missing_agent", "harness_not_registered",
			// 文件（§1.5 文件 400）
			"invalid_request",
		},
		http.StatusUnauthorized: {
			"invalid_credentials", "challenge_expired", "invalid_token", "device_mismatch",
		},
		http.StatusForbidden: {
			"forbidden_role", "account_banned", "device_revoked",
			"forbidden_device",
			"registration_closed", "invalid_invite_code",
			"dm_not_allowed",
			"not_member", "conversation_read_only",
			"agent_visibility_denied", "agent_grant_denied",
			"not_group_owner", "not_group_admin", "cannot_remove_owner", "agent_invite_disabled",
			"invite_not_allowed", "join_policy_closed",
			"forbidden_visibility", "forbidden_owner",
		},
		http.StatusNotFound: {
			"device_not_found", "device_request_not_found",
			"target_unavailable", "request_not_found", "not_friends",
			"conversation_not_found", "agent_not_found",
			"group_not_found", "member_not_found", "invite_not_found",
			"harness_not_found",
			"not_found",
		},
		http.StatusConflict: {
			"device_limit_reached", "device_already_registered",
			"device_not_revoked",
			"device_request_already_resolved", "device_request_exists",
			"already_friends", "relation_blocked", "friend_request_exists",
			"request_not_pending", "friend_limit_reached", "blocked_limit_reached",
			"idempotency_conflict",
			"already_member", "member_limit_exceeded", "agent_limit_exceeded",
			"limit_below_current", "owner_cannot_leave", "invite_already_decided",
			"agent_already_attached", "agent_not_attached",
			"too_many_harnesses", "agent_limit_reached",
			"conflict",
		},
		http.StatusRequestEntityTooLarge: {
			"payload_too_large", "too_large", "quota_exceeded",
		},
		http.StatusTooManyRequests: {
			"too_many_attempts", "too_many_friend_requests", "request_cooldown",
			"rate_limited", "too_many_connections", "too_many_requests",
		},
		http.StatusInternalServerError: {CodeInternal},
		http.StatusServiceUnavailable:  {CodeUnavailable},
		http.StatusInsufficientStorage: {"storage_full"},
	}

	table := make(map[string]int, 128)
	for status, codes := range codesByStatus {
		for _, code := range codes {
			table[code] = status
		}
	}
	return table
}
