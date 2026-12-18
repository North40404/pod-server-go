// 本文件是 drive 包的域错误类型：只描述语义与机读原因，不携带 HTTP 状态码；
// 状态码映射由 internal/api/files_handlers.go 统一做（草案 §1.5）。
package drive

import (
	"errors"
	"fmt"
)

// 域错误哨兵，供 errors.Is 判定。
var (
	// ErrNotFound 表示文件/文件夹不存在或不可见（404 not_found）。
	ErrNotFound = errors.New("drive: 资源不存在")
	// ErrQuotaExceeded 表示账号网盘配额不足（413 quota_exceeded）。
	ErrQuotaExceeded = errors.New("drive: 账号网盘配额不足")
	// ErrTooLarge 表示超过单文件上限（413 too_large）。
	ErrTooLarge = errors.New("drive: 超过网盘单文件上限")
	// ErrConflict 表示状态冲突（409 conflict）。
	ErrConflict = errors.New("drive: 状态冲突")
	// ErrInvalidRequest 表示请求参数非法（400 invalid_request）。
	ErrInvalidRequest = errors.New("drive: 请求不合法")
	// ErrInvalidCursor 表示分页游标不可解码或与查询域不匹配（400 invalid_cursor）。
	ErrInvalidCursor = errors.New("drive: 分页游标不合法")
	// ErrInvalidLimit 表示列表 limit 非法（400 invalid_limit）。
	ErrInvalidLimit = errors.New("drive: 列表 limit 不合法")
	// ErrSourceNotFound 由 AttachmentOpener 实现返回：源聊天附件不存在/已过期/已删除。
	ErrSourceNotFound = errors.New("drive: 源聊天附件不存在")
)

// 资源类型（details.resource 白名单取值）。
const (
	// ResourceFile 是网盘文件资源类型。
	ResourceFile = "drive_file"
	// ResourceFolder 是网盘文件夹资源类型。
	ResourceFolder = "folder"
	// ResourceAttachment 是聊天附件资源类型（import 源）。
	ResourceAttachment = "attachment"
)

// 机读原因（details.reason，snake_case）。
const (
	// ReasonExpired 表示资源已过期。
	ReasonExpired = "expired"
	// ReasonDeleted 表示资源已被删除。
	ReasonDeleted = "deleted"
	// ReasonMissing 表示从未存在或不可见。
	ReasonMissing = "missing"

	// ReasonInvalidName 表示文件夹/文件名非法。
	ReasonInvalidName = "invalid_name"
	// ReasonInvalidMode 表示删除文件夹 mode 非法。
	ReasonInvalidMode = "invalid_mode"
	// ReasonFolderCycle 表示移动文件夹成环。
	ReasonFolderCycle = "folder_cycle"
	// ReasonMissingFileName 表示缺少 X-File-Name 头。
	ReasonMissingFileName = "missing_file_name"
	// ReasonDuplicateFileNameHeader 表示 X-File-Name 出现多次。
	ReasonDuplicateFileNameHeader = "duplicate_file_name_header"
	// ReasonHeaderTooLong 表示请求头值超长（>2 KiB）。
	ReasonHeaderTooLong = "header_too_long"
	// ReasonContentLengthRequired 表示缺少 Content-Length（chunked 不接受）。
	ReasonContentLengthRequired = "content_length_required"
	// ReasonContentLengthMismatch 表示实收字节与声明值不一致。
	ReasonContentLengthMismatch = "content_length_mismatch"
	// ReasonCursorScopeMismatch 表示游标与当前查询域不匹配。
	ReasonCursorScopeMismatch = "cursor_scope_mismatch"
	// ReasonInvalidLimit 表示 limit 越界/非整数。
	ReasonInvalidLimit = "invalid_limit"
	// ReasonMissingOwner 表示未取到鉴权主体（应由鉴权中间件先挡）。
	ReasonMissingOwner = "missing_owner"
	// ReasonInvalidAccountID 表示账号 id 不能安全用于磁盘目录。
	ReasonInvalidAccountID = "invalid_account_id"
	// ReasonInvalidPosition 表示 message_attachments.position 非法（0..9）。
	ReasonInvalidPosition = "invalid_position"
	// ReasonInvalidAttachmentID 表示聊天附件 id 形状非法。
	ReasonInvalidAttachmentID = "invalid_attachment_id"
	// ReasonInvalidUploaderRole 表示 uploaderRole 非法。
	ReasonInvalidUploaderRole = "invalid_uploader_role"
)

// NotFoundError 表示文件/文件夹不存在或不可见。
type NotFoundError struct {
	// Resource 是资源类型：drive_file / folder / attachment。
	Resource string
	// Reason 是机读原因：expired / deleted / missing。
	Reason string
}

// Error 实现 error 接口。
func (e *NotFoundError) Error() string {
	return fmt.Sprintf("drive: %s 不存在（reason=%s）", e.Resource, e.Reason)
}

// Unwrap 暴露哨兵，支持 errors.Is(err, ErrNotFound)。
func (e *NotFoundError) Unwrap() error { return ErrNotFound }

// QuotaError 表示账号网盘配额不足。
type QuotaError struct {
	// Scope 是配额域（固定 drive）。
	Scope string
	// UsedBytes 是当前已用字节。
	UsedBytes int64
	// QuotaBytes 是账号配额字节。
	QuotaBytes int64
}

// Error 实现 error 接口。
func (e *QuotaError) Error() string {
	return fmt.Sprintf("drive: 网盘配额不足（已用 %d / 配额 %d）", e.UsedBytes, e.QuotaBytes)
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
	return fmt.Sprintf("drive: 文件超过网盘单文件上限 %d 字节", e.LimitBytes)
}

// Unwrap 暴露哨兵，支持 errors.Is(err, ErrTooLarge)。
func (e *TooLargeError) Unwrap() error { return ErrTooLarge }

// ConflictError 表示状态冲突（409）。
type ConflictError struct {
	// Reason 是机读原因。
	Reason string
}

// Error 实现 error 接口。
func (e *ConflictError) Error() string { return "drive: 状态冲突（reason=" + e.Reason + "）" }

// Unwrap 暴露哨兵，支持 errors.Is(err, ErrConflict)。
func (e *ConflictError) Unwrap() error { return ErrConflict }

// InvalidRequestError 表示请求参数非法（400）。
type InvalidRequestError struct {
	// Field 是触发错误的字段/头名（可空）。
	Field string
	// Reason 是机读原因。
	Reason string
}

// Error 实现 error 接口。
func (e *InvalidRequestError) Error() string {
	if e.Field == "" {
		return "drive: 请求不合法（reason=" + e.Reason + "）"
	}
	return "drive: 请求不合法（field=" + e.Field + " reason=" + e.Reason + "）"
}

// Unwrap 暴露哨兵，支持 errors.Is(err, ErrInvalidRequest)。
func (e *InvalidRequestError) Unwrap() error { return ErrInvalidRequest }

// InvalidCursorError 表示分页游标不可解码或与查询域不匹配（400 invalid_cursor）。
type InvalidCursorError struct {
	// Reason 是机读原因：cursor_scope_mismatch 等。
	Reason string
}

// Error 实现 error 接口。
func (e *InvalidCursorError) Error() string {
	return "drive: 分页游标不合法（reason=" + e.Reason + "）"
}

// Unwrap 暴露哨兵，支持 errors.Is(err, ErrInvalidCursor)。
func (e *InvalidCursorError) Unwrap() error { return ErrInvalidCursor }

// InvalidLimitError 表示列表 limit 非法（400 invalid_limit）。
type InvalidLimitError struct {
	// Max 是允许的最大 limit。
	Max int
}

// Error 实现 error 接口。
func (e *InvalidLimitError) Error() string {
	return fmt.Sprintf("drive: limit 必须是 1–%d 的整数", e.Max)
}

// Unwrap 暴露哨兵，支持 errors.Is(err, ErrInvalidLimit)。
func (e *InvalidLimitError) Unwrap() error { return ErrInvalidLimit }

// notFound 是构造 NotFoundError 的便捷函数。
func notFound(resource, reason string) *NotFoundError {
	return &NotFoundError{Resource: resource, Reason: reason}
}
