// 本文件是 files 包的域错误类型：只描述语义与机读原因，不携带 HTTP 状态码；
// 状态码映射由 internal/api/files_handlers.go 统一做（草案 §1.5）。
package files

import (
	"errors"
	"fmt"
)

// 域错误哨兵，供 errors.Is 判定（handler 用它把域错误映射成协议错误码）。
var (
	// ErrNotFound 表示附件不存在、已过期、已删除或不可见（统一 404 not_found）。
	ErrNotFound = errors.New("files: 附件不存在")
	// ErrQuotaExceeded 表示账号附件配额不足（413 quota_exceeded）。
	ErrQuotaExceeded = errors.New("files: 账号附件配额不足")
	// ErrTooLarge 表示超过单文件上限（413 too_large）。
	ErrTooLarge = errors.New("files: 超过单文件上限")
	// ErrConflict 表示状态冲突（409 conflict，如附件已绑定/已在使用）。
	ErrConflict = errors.New("files: 附件状态冲突")
	// ErrInvalidRequest 表示请求参数/头非法（400 invalid_request）。
	ErrInvalidRequest = errors.New("files: 请求不合法")
)

// 资源类型（details.resource 取值，草案 §1.2 白名单）。
const (
	// ResourceAttachment 是聊天附件资源类型。
	ResourceAttachment = "attachment"
)

// 机读原因（details.reason，snake_case；草案 §1.2/§9.2）。
const (
	// ReasonExpired 表示 pending 附件 TTL 到期。
	ReasonExpired = "expired"
	// ReasonDeleted 表示行已标记删除或字节已被清理。
	ReasonDeleted = "deleted"
	// ReasonMissing 表示从未存在或不可见（跨账号一律按此返回，防枚举）。
	ReasonMissing = "missing"

	// ReasonAttachmentInUse 表示 attached 附件不能取消上传（409）。
	ReasonAttachmentInUse = "attachment_in_use"
	// ReasonAttachmentAlreadyUsed 表示 pending 附件已被其它消息绑定（409）。
	ReasonAttachmentAlreadyUsed = "attachment_already_used"
	// ReasonUploadIDReuse 表示同一个 X-Upload-Id 被不同请求内容复用，或该 key 对应的
	// 上传已绑定/消耗（409 conflict）。
	ReasonUploadIDReuse = "upload_id_reuse"
	// ReasonInvalidUploadID 表示 X-Upload-Id 非 1–64 [A-Za-z0-9_-]。
	ReasonInvalidUploadID = "invalid_upload_id"
	// ReasonDuplicateUploadIDHeader 表示 X-Upload-Id 出现多次。
	ReasonDuplicateUploadIDHeader = "duplicate_upload_id_header"

	// ReasonMissingFileName 表示缺少 X-File-Name 头。
	ReasonMissingFileName = "missing_file_name"
	// ReasonDuplicateFileNameHeader 表示 X-File-Name 出现多次。
	ReasonDuplicateFileNameHeader = "duplicate_file_name_header"
	// ReasonHeaderTooLong 表示请求头值超长（>2 KiB）。
	ReasonHeaderTooLong = "header_too_long"
	// ReasonContentLengthRequired 表示缺少 Content-Length（chunked 不接受）。
	ReasonContentLengthRequired = "content_length_required"
	// ReasonContentLengthMismatch 表示实收字节数与声明值不一致。
	ReasonContentLengthMismatch = "content_length_mismatch"
	// ReasonMissingOwner 表示未取到鉴权主体（应由鉴权中间件先挡）。
	ReasonMissingOwner = "missing_owner"

	// ReasonInvalidAttachmentKind 表示附件引用 kind 非法。
	ReasonInvalidAttachmentKind = "invalid_attachment_kind"
	// ReasonInvalidAttachmentID 表示附件 id 非 32 位小写 hex。
	ReasonInvalidAttachmentID = "invalid_attachment_id"
	// ReasonDuplicateAttachment 表示同一条消息内重复引用同一附件。
	ReasonDuplicateAttachment = "duplicate_attachment"
	// ReasonTooManyAttachments 表示单条消息附件数超过上限（默认 10）。
	ReasonTooManyAttachments = "too_many_attachments"
	// ReasonInvalidDuration 表示语音时长 durationMs 非法。
	ReasonInvalidDuration = "invalid_duration"
	// ReasonInvalidPosition 表示 message_attachments.position 非法（0..9）。
	ReasonInvalidPosition = "invalid_position"
	// ReasonInvalidScope 表示 POST /attachments/cleanup 的 scope 不是三个冻结枚举之一。
	ReasonInvalidScope = "invalid_scope"
)

// NotFoundError 表示附件不存在/过期/删除/不可见。
type NotFoundError struct {
	// Resource 是资源类型（固定 attachment）。
	Resource string
	// Reason 是机读原因：expired / deleted / missing。
	Reason string
}

// Error 实现 error 接口。
func (e *NotFoundError) Error() string {
	return fmt.Sprintf("files: %s 不存在（reason=%s）", e.Resource, e.Reason)
}

// Unwrap 暴露哨兵，支持 errors.Is(err, ErrNotFound)。
func (e *NotFoundError) Unwrap() error { return ErrNotFound }

// QuotaError 表示账号附件配额不足。
type QuotaError struct {
	// Scope 是配额域（固定 attachments）。
	Scope string
	// UsedBytes 是当前已用字节。
	UsedBytes int64
	// QuotaBytes 是账号配额字节。
	QuotaBytes int64
}

// Error 实现 error 接口。
func (e *QuotaError) Error() string {
	return fmt.Sprintf("files: 附件配额不足（已用 %d / 配额 %d）", e.UsedBytes, e.QuotaBytes)
}

// Unwrap 暴露哨兵，支持 errors.Is(err, ErrQuotaExceeded)。
func (e *QuotaError) Unwrap() error { return ErrQuotaExceeded }

// TooLargeError 表示超过单文件上限。
type TooLargeError struct {
	// LimitBytes 是触发的单文件上限。
	LimitBytes int64
}

// Error 实现 error 接口。
func (e *TooLargeError) Error() string {
	return fmt.Sprintf("files: 文件超过单文件上限 %d 字节", e.LimitBytes)
}

// Unwrap 暴露哨兵，支持 errors.Is(err, ErrTooLarge)。
func (e *TooLargeError) Unwrap() error { return ErrTooLarge }

// ConflictError 表示附件状态冲突（409）。
type ConflictError struct {
	// Reason 是机读原因：attachment_in_use / attachment_already_used。
	Reason string
}

// Error 实现 error 接口。
func (e *ConflictError) Error() string {
	return "files: 附件状态冲突（reason=" + e.Reason + "）"
}

// Unwrap 暴露哨兵，支持 errors.Is(err, ErrConflict)。
func (e *ConflictError) Unwrap() error { return ErrConflict }

// InvalidRequestError 表示请求参数/头非法（400）。
type InvalidRequestError struct {
	// Field 是触发错误的字段/头名（可空）。
	Field string
	// Reason 是机读原因（snake_case）。
	Reason string
}

// Error 实现 error 接口。
func (e *InvalidRequestError) Error() string {
	if e.Field == "" {
		return "files: 请求不合法（reason=" + e.Reason + "）"
	}
	return "files: 请求不合法（field=" + e.Field + " reason=" + e.Reason + "）"
}

// Unwrap 暴露哨兵，支持 errors.Is(err, ErrInvalidRequest)。
func (e *InvalidRequestError) Unwrap() error { return ErrInvalidRequest }

// notFound 是构造 NotFoundError 的便捷函数。
func notFound(reason string) *NotFoundError {
	return &NotFoundError{Resource: ResourceAttachment, Reason: reason}
}
