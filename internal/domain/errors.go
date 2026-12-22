package domain

import (
	"errors"
	"fmt"
)

// 本文件是领域错误与协议错误码的唯一定义处（草案 §1.5 的会话/消息子集）。
// api 层用 api.NewError(code, message) 把 *Error 映射为失败信封；同一 code 只对应一个状态码
// 由 api 侧的 statusByCode 矩阵保证（草案 §1.5/§1.6），本包不感知 HTTP。

// 协议错误码（草案 §1.5；snake_case，禁止一个 code 两个状态）。
const (
	// CodeInvalidToken 表示 token 缺失/失效/被替换/过期（401 全 API 通用；auth 域主用）。
	CodeInvalidToken = "invalid_token"
	// CodeInternal 是未预期异常（500），对外不暴露细节。
	CodeInternal = "internal"
	// CodeInvalidJSON 表示请求体 JSON 解析失败（400）。
	CodeInvalidJSON = "invalid_json"
	// CodePayloadTooLarge 表示请求体超过 1 MiB（413）。
	CodePayloadTooLarge = "payload_too_large"
	// CodeNotFound 是「资源不存在或不可见」的通用 404 码（草案 §1.5 通用行；
	// 文件域带 details.resource/reason 区分，如消息附件引用不存在的 fileId）。
	CodeNotFound = "not_found"
	// CodeInvalidRequest 表示请求字段/类型/枚举非法（400）。
	CodeInvalidRequest = "invalid_request"

	// 会话域（草案 §1.5 会话/分页）。
	CodeInvalidConversationID = "invalid_conversation_id"
	CodeInvalidType           = "invalid_type"
	CodeInvalidPeer           = "invalid_peer"
	CodeEmptyMessage          = "empty_message"
	CodeTextTooLong           = "text_too_long"
	CodeInvalidAttachments    = "invalid_attachments"
	CodeInvalidMentions       = "invalid_mentions"
	CodeTooManyMentions       = "too_many_mentions"
	CodeInvalidReply          = "invalid_reply"
	CodeMissingClientMsgID    = "missing_client_msg_id"
	CodeInvalidClientMsgID    = "invalid_client_msg_id"
	CodeInvalidSeq            = "invalid_seq"
	CodeInvalidLimit          = "invalid_limit"
	CodeInvalidCursor         = "invalid_cursor"
	CodeIdempotencyConflict   = "idempotency_conflict"
	CodeConversationNotFound  = "conversation_not_found"
	CodeNotMember             = "not_member"
	CodeConversationReadOnly  = "conversation_read_only"
	CodeForbiddenRole         = "forbidden_role"
	CodeRateLimited           = "rate_limited"

	// 社交域（R1 仅在 dm_user 占位拒绝时使用；好友判定归 R2/02）。
	CodeDMNotAllowed = "dm_not_allowed"

	// 群聊一期（group-chat-contract v1 §6）。
	CodeInvalidGroupName    = "invalid_group_name"
	CodeInvalidMember       = "invalid_member"
	CodeNotGroupOwner       = "not_group_owner"
	CodeGroupNotFound       = "group_not_found"
	CodeAlreadyMember       = "already_member"
	CodeMemberLimitExceeded = "member_limit_exceeded"
	CodeAgentInviteDisabled = "agent_invite_disabled"
	CodeCannotRemoveOwner   = "cannot_remove_owner"

	// agent/harness 域（草案 §1.5）。
	CodeAgentNotFound         = "agent_not_found"
	CodeAgentVisibilityDenied = "agent_visibility_denied"
	CodeAgentGrantDenied      = "agent_grant_denied"
	CodeAgentNotAttached      = "agent_not_attached"
	CodeMissingAgent          = "missing_agent"
	// P5 接入域补充码（草案 §1.5 harness 域；同一 code 只对应一个状态）。
	CodeInvalidHarnessType   = "invalid_harness_type"
	CodeInvalidHarnessName   = "invalid_harness_name"
	CodeInvalidCapabilities  = "invalid_capabilities"
	CodeInvalidAgentName     = "invalid_agent_name"
	CodeInvalidVisibility    = "invalid_visibility"
	CodeInvalidAvatar        = "invalid_avatar"
	CodeHarnessNotFound      = "harness_not_found"
	CodeHarnessNotRegistered = "harness_not_registered"
	CodeForbiddenOwner       = "forbidden_owner"
	CodeAgentAlreadyAttached = "agent_already_attached"
	CodeTooManyHarnesses     = "too_many_harnesses"
	CodeAgentLimitReached    = "agent_limit_reached"
	CodeTooManyRequests      = "too_many_requests"

	// 文件域（仅在消息附件绑定冲突时使用，草案 §1.5/§9.2）。
	CodeConflict = "conflict"
)

// Error 是可映射为协议失败信封的领域错误：
//
//	Code     → 草案 §1.5 的 snake_case code（api 据此推导 HTTP 状态）
//	Message  → 中文用户文案（不回显内部细节）
//	Field/Reason/Resource/Scope/CurrentHarnessID → details 白名单字段（草案 §1.2，可选）
//	RetryAfterMs → 仅 429/503 使用（同时带 Retry-After 头）
//	Cause    → 底层原因，只进日志
type Error struct {
	Code     string
	Message  string
	Field    string
	Reason   string
	Resource string
	Scope    string
	// CurrentHarnessID 是 409 agent_already_attached 的 details.currentHarnessId
	//（草案 §8.4「body 带 currentHarnessId」；其余错误码不输出该字段）。
	CurrentHarnessID string
	RetryAfterMs     *int64
	Cause            error
}

// Error 实现 error 接口。
func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Cause != nil {
		return fmt.Sprintf("%s: %s: %v", e.Code, e.Message, e.Cause)
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// Unwrap 暴露底层原因，便于日志与 errors.Is/As。
func (e *Error) Unwrap() error { return e.Cause }

// NewError 构造领域错误；Code 必须是 errors.go 常量之一（新增码须同时回填草案矩阵与 fixtures）。
func NewError(code, message string) *Error {
	return &Error{Code: code, Message: message}
}

// WithField 附加 details.field 并返回自身（链式构造）。
func (e *Error) WithField(field string) *Error {
	e.Field = field
	return e
}

// WithReason 附加 details.reason 并返回自身。
func (e *Error) WithReason(reason string) *Error {
	e.Reason = reason
	return e
}

// WithResource 附加 details.resource 并返回自身。
func (e *Error) WithResource(resource string) *Error {
	e.Resource = resource
	return e
}

// WithRetryAfter 附加 details.retryAfterMs（仅 429/503）并返回自身。
func (e *Error) WithRetryAfter(milliseconds int64) *Error {
	if milliseconds < 0 {
		milliseconds = 0
	}
	e.RetryAfterMs = &milliseconds
	return e
}

// WithCurrentHarnessID 附加 details.currentHarnessId（仅 409 agent_already_attached）并返回自身。
func (e *Error) WithCurrentHarnessID(harnessID string) *Error {
	e.CurrentHarnessID = harnessID
	return e
}

// WithCause 附加底层原因（只进日志）并返回自身。
func (e *Error) WithCause(cause error) *Error {
	e.Cause = cause
	return e
}

// CodeOf 返回错误链上的协议 code；非 *Error 返回空串。
func CodeOf(err error) string {
	var domainErr *Error
	if errors.As(err, &domainErr) {
		return domainErr.Code
	}
	return ""
}

// 仓储端口（ports.go）用下列哨兵错误表达「查询未命中 / 幂等冲突 / 附件状态冲突」，
// 由 store 实现包装返回、由领域服务用 errors.Is 判定后映射为 *Error。
var (
	// ErrNotFound 表示按唯一键/主键查询未命中（domain 侧映射 404 族）。
	ErrNotFound = errors.New("domain: 记录不存在")
	// ErrIdempotencyConflict 表示同幂等域但会话或 body_hash 不同（映射 409 idempotency_conflict）。
	ErrIdempotencyConflict = errors.New("domain: 幂等键冲突")
	// ErrAttachmentConflict 表示聊天附件已被绑定（映射 409 conflict，reason=attachment_already_used）。
	ErrAttachmentConflict = errors.New("domain: 附件状态冲突")
)

// 常用错误构造器：把「重复出现 + 固定文案」的场景集中在这里，避免各服务文案漂移。

// ErrConversationNotFound 是全部会话内操作的统一 404（B13；不区分不存在/不可见/非成员）。
func ErrConversationNotFound() *Error {
	return NewError(CodeConversationNotFound, "会话不存在或不可见")
}

// ErrNotMember 仅用于 harness 以 asAgentId 指定「未 attach 或非本会话成员」的 agent（B13 特例）。
func ErrNotMember() *Error {
	return NewError(CodeNotMember, "发送身份不是该会话成员")
}

// ErrForbiddenRole 表示 token 角色与端点不匹配（app/harness 互斥）。
func ErrForbiddenRole() *Error {
	return NewError(CodeForbiddenRole, "当前身份不允许该操作")
}

// ErrInvalidConversationID 表示路径会话 ID 非法。
func ErrInvalidConversationID() *Error {
	return NewError(CodeInvalidConversationID, "会话 ID 非法").WithField("conversationId")
}

// ErrInvalidSeq 表示 seq 锚/回执 seq 非法。
func ErrInvalidSeq() *Error {
	return NewError(CodeInvalidSeq, "seq 非法").WithField("seq")
}

// ErrInvalidLimit 表示分页 limit 非法。
func ErrInvalidLimit() *Error {
	return NewError(CodeInvalidLimit, "limit 非法").WithField("limit")
}

// ErrInvalidCursor 表示分页游标不可解码或与查询域不匹配。
func ErrInvalidCursor() *Error {
	return NewError(CodeInvalidCursor, "cursor 非法").WithField("cursor")
}

// ErrRateLimited 构造 429（带 details.retryAfterMs，草案 §1.2/N2）。
func ErrRateLimited(retryAfterMs int64) *Error {
	return NewError(CodeRateLimited, "操作过于频繁，请稍后再试").WithRetryAfter(retryAfterMs)
}

// ErrInternal 把未预期错误包装为 500 internal（原因只进日志）。
func ErrInternal(cause error) *Error {
	return NewError(CodeInternal, "服务器内部错误").WithCause(cause)
}

// ---- 群聊一期错误构造器（group-chat-contract v1 §6） ----

// ErrGroupNotFound 是群不存在/已解散/调用者非成员的统一 404（不泄露群存在性）。
func ErrGroupNotFound() *Error {
	return NewError(CodeGroupNotFound, "群不存在或不可见")
}

// ErrInvalidGroupName 表示群名 trim 后为空、超 40 码点或含控制字符。
func ErrInvalidGroupName() *Error {
	return NewError(CodeInvalidGroupName, "群名需为 1–40 个字符且不能含控制字符").WithField("name")
}

// ErrInvalidMember 表示 agent 不存在/不属于调用者/已删除或成员参数非法。
func ErrInvalidMember() *Error {
	return NewError(CodeInvalidMember, "成员参数非法").WithField("agentId")
}

// ErrNotGroupOwner 表示调用者是群成员但不是 owner。
func ErrNotGroupOwner() *Error {
	return NewError(CodeNotGroupOwner, "只有群主可以执行该操作")
}

// ErrAlreadyMember 表示 agent 已是该群活跃成员。
func ErrAlreadyMember() *Error {
	return NewError(CodeAlreadyMember, "该成员已在群中")
}

// ErrMemberLimitExceeded 表示群成员（account+agent 合计）超过本群上限或服务端硬上限。
func ErrMemberLimitExceeded() *Error {
	return NewError(CodeMemberLimitExceeded, "群成员数量已达上限")
}

// ErrAgentInviteDisabled 表示群设置关闭了 agent 邀请。
func ErrAgentInviteDisabled() *Error {
	return NewError(CodeAgentInviteDisabled, "该群已关闭 agent 邀请")
}

// ErrCannotRemoveOwner 表示 owner 不可被移除（只能解散）。
func ErrCannotRemoveOwner() *Error {
	return NewError(CodeCannotRemoveOwner, "群主不可被移除")
}

// ---- P5 接入域（harness / agent）错误构造器：固定文案集中在此，避免各 handler 漂移。 ----

// ErrInvalidHarnessType 表示 type 不在 dsh|other（400）。
func ErrInvalidHarnessType() *Error {
	return NewError(CodeInvalidHarnessType, "harness 类型只支持 dsh 或 other").WithField("type")
}

// ErrInvalidHarnessName 表示 name trim 后不在 1–64 字符（400）。
func ErrInvalidHarnessName() *Error {
	return NewError(CodeInvalidHarnessName, "harness 名称需为 1–64 个字符").WithField("name")
}

// ErrInvalidCapabilities 表示 capabilities 类型/范围非法或 JSON 超过 4 KiB（400）。
func ErrInvalidCapabilities() *Error {
	return NewError(CodeInvalidCapabilities, "harness 能力对象非法").WithField("capabilities")
}

// ErrInvalidAgentName 表示 name trim 后不在 1–32 字符（400）。
func ErrInvalidAgentName() *Error {
	return NewError(CodeInvalidAgentName, "agent 名称需为 1–32 个字符").WithField("name")
}

// ErrInvalidVisibility 表示 visibility 不在 private|friends|group（400）。
func ErrInvalidVisibility() *Error {
	return NewError(CodeInvalidVisibility, "agent 可见性非法").WithField("visibility")
}

// ErrInvalidAvatar 表示头像格式/大小不符（400）。
func ErrInvalidAvatar() *Error {
	return NewError(CodeInvalidAvatar, "头像格式不正确").WithField("avatar")
}

// ErrHarnessNotFound 表示 harnessId 不存在或已删除（404，不泄露存在性）。
func ErrHarnessNotFound() *Error {
	return NewError(CodeHarnessNotFound, "harness 不存在").WithResource("harness")
}

// ErrHarnessNotRegistered 表示设备尚无 harness（400；SSE 建连/发送前置）。
func ErrHarnessNotRegistered() *Error {
	return NewError(CodeHarnessNotRegistered, "设备尚未注册 harness")
}

// ErrForbiddenOwner 表示资源不属于本账号（403）。
func ErrForbiddenOwner() *Error {
	return NewError(CodeForbiddenOwner, "无权访问该资源")
}

// ErrAgentAlreadyAttached 表示 agent 已被其它 harness 独占（409，带 details.currentHarnessId）。
func ErrAgentAlreadyAttached(currentHarnessID string) *Error {
	return NewError(CodeAgentAlreadyAttached, "agent 已被其它 harness 承载").
		WithCurrentHarnessID(currentHarnessID)
}

// ErrTooManyHarnesses 表示账号 harness 数超限（409）。
func ErrTooManyHarnesses() *Error {
	return NewError(CodeTooManyHarnesses, "harness 数量已达上限")
}

// ErrAgentLimitReached 表示账号 agent 数超限（409）。
func ErrAgentLimitReached() *Error {
	return NewError(CodeAgentLimitReached, "agent 数量已达上限")
}

// ErrTooManyRequests 表示心跳过频（429，带 details.retryAfterMs）。
func ErrTooManyRequests(retryAfterMs int64) *Error {
	if retryAfterMs < 1 {
		retryAfterMs = 1
	}
	return NewError(CodeTooManyRequests, "请求过于频繁，请稍后再试").WithRetryAfter(retryAfterMs)
}

// ErrAttachmentNotFound 表示消息引用的附件不存在/不可见（404 not_found；06 §4.2/§4.7：
// 不存在/非属主/已删除/已过期统一 404，不泄露存在性；reason 为 expired|deleted|missing）。
func ErrAttachmentNotFound(reason string) *Error {
	return NewError(CodeNotFound, "附件不存在或不可用").WithResource("attachment").WithReason(reason)
}

// ErrDriveFileNotFound 表示消息引用的网盘文件不存在/不可见（404 not_found）。
func ErrDriveFileNotFound(reason string) *Error {
	return NewError(CodeNotFound, "网盘文件不存在或不可用").WithResource("drive_file").WithReason(reason)
}
