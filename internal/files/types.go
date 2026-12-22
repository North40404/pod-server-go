// 本文件是聊天附件域的对外数据类型（与协议草案 §9.2 的 AttachmentFile/Usage/
// AttachmentRef/MessageAttachment 一一对应；JSON 编解码由 internal/api 的 DTO 层负责，
// 本包结构体不带 json tag，避免协议字段名散落到 domain）。
package files

import "io"

// 附件状态（协议 AttachmentStatus：pending | attached）。
const (
	// StatusPending 表示已上传、尚未被消息绑定（storage_area='buffer'）。
	StatusPending = "pending"
	// StatusAttached 表示已被消息绑定（storage_area='permanent'）。
	StatusAttached = "attached"
)

// 附件引用 kind（协议 AttachmentRef.kind：chat | drive）。
const (
	// KindChat 指聊天附件（files 表）。
	KindChat = "chat"
	// KindDrive 指网盘文件分享（drive_files 表）。
	KindDrive = "drive"
)

// 配额域（details.scope 取值）。
const (
	// ScopeAttachments 是聊天附件配额域。
	ScopeAttachments = "attachments"
)

// 单条消息附件数默认上限（草案 §9.4）。
const DefaultMaxAttachmentsPerMessage = 10

// MaxDurationMS 是语音附件 durationMs 的上限（草案 §9.2：0–600000）。
const MaxDurationMS int64 = 600000

// Attachment 是 files 表一行（协议 AttachmentFile）的域视图。
// 状态映射（S2 §4.4）：StorageArea='buffer' ↔ pending；'permanent' ↔ attached。
type Attachment struct {
	// ID 是 32 位小写 hex（16 随机字节，不透明）。
	ID string
	// OwnerAccountID 是属主账号 id（u{n}）。
	OwnerAccountID string
	// Name 是服务端清洗后的显示名（永不参与磁盘路径）。
	Name string
	// Size 是实际接收字节数（配额求和依据）。
	Size int64
	// MIME 是扩展名白名单推导的存储 mime。
	MIME string
	// DurationMS 是语音时长毫秒；非语音为 nil。
	DurationMS *int64
	// Status 是 pending / attached。
	Status string
	// CreatedAt 是创建时间（UTC 毫秒）。
	CreatedAt int64
	// ExpiresAt 是 pending 的 TTL 到期时刻；attached 为 nil。
	ExpiresAt *int64
	// DeletedAt 是 GC 标记删除时刻（nil = 存活）。
	DeletedAt *int64
	// UploadID / UploadFingerprint 是上传幂等内部列（不是协议字段；无 X-Upload-Id 时为空）。
	// 只由 store 读写，用于 (owner_account_id, upload_id) 唯一查找与载荷冲突判定。
	UploadID          string
	UploadFingerprint string
}

// Usage 是协议 Usage：账号附件字节用量与文件数。
type Usage struct {
	// UsedBytes 是 pending+attached 字节之和（不含网盘）。
	UsedBytes int64
	// QuotaBytes 是账号附件配额字节。
	QuotaBytes int64
	// FileCount 是存活附件行数。
	FileCount int64
}

// Ref 是发送消息请求里的附件引用（协议 AttachmentRef）。
// 客户端只提交引用，name/size/mime 等元信息由服务端回填（草案 §9.2）。
type Ref struct {
	// Kind 是 chat 或 drive。
	Kind string
	// ID 是 32 位小写 hex 文件 id。
	ID string
	// DurationMS 是语音时长毫秒（仅 chat 可选，0–600000）。
	DurationMS *int64
}

// MessageAttachment 是消息 DTO 中的附件（协议 MessageAttachment，服务端回填）。
type MessageAttachment struct {
	// Kind 是 chat 或 drive。
	Kind string
	// ID 是文件 id。
	ID string
	// Name 是附件显示名。
	Name string
	// Size 是字节数。
	Size int64
	// MIME 是存储 mime。
	MIME string
	// DurationMS 是语音时长毫秒（可选）。
	DurationMS *int64
}

// UploadInput 是一次聊天附件上传的服务端入参。
type UploadInput struct {
	// OwnerAccountID 是 token 所属账号（鉴权中间件产出）。
	OwnerAccountID string
	// RawFileName 是 X-File-Name 头的原始值（UTF-8 percent-encoding，本包解码一次）。
	RawFileName string
	// ContentLength 必须是请求的 Content-Length（<0 表示 chunked，按 400 拒绝）。
	ContentLength int64
	// Body 是裸字节流（非 multipart）；本包按 ContentLength 精确读取。
	Body io.Reader
	// UploadID 是可选 X-Upload-Id（1–64 [A-Za-z0-9_-]）；为空表示旧客户端无幂等键。
	UploadID string
}

// Download 是一次已授权的附件下载：字节路径与对外元信息。
type Download struct {
	// Attachment 是授权通过的附件行。
	Attachment *Attachment
	// Path 是 dataDir/files/<id> 的绝对路径。
	Path string
	// Size 是磁盘上的实际字节数（用于 Content-Length；与 Attachment.Size 不一致时记告警）。
	Size int64
}
