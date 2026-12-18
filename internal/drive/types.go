// 本文件是网盘域的对外数据类型（与协议草案 §9.3 的 DriveFile/DriveFolder/DriveList/Usage
// 一一对应；JSON 编解码由 internal/api 的 DTO 层负责，本包结构体不带 json tag）。
package drive

import (
	"context"
	"io"
)

// 上传者角色（协议 uploaderRole：app | harness；v4 无 bridge）。
const (
	// UploaderRoleApp 表示账号设备（app token）上传。
	UploaderRoleApp = "app"
	// UploaderRoleHarness 表示 harness 上传（uploader 记 agent 或退化为账号）。
	UploaderRoleHarness = "harness"
)

// 删除文件夹模式（协议 DELETE /drive/folders/{id}?mode=）。
const (
	// ModeMove 把直属文件移根、子文件夹挂上级，只删文件夹本身（默认）。
	ModeMove = "move"
	// ModePurge 删除整棵子树及其文件。
	ModePurge = "purge"
)

// 协议常量（草案 §9.3/§9.4）。
const (
	// DefaultFileMaxBytes 是网盘单文件上限默认值 100 MiB。
	DefaultFileMaxBytes int64 = 100 << 20
	// DefaultQuotaBytes 是账号网盘配额默认值 1 GiB。
	DefaultQuotaBytes int64 = 1 << 30
	// DefaultListLimit 是列表条数默认值 50。
	DefaultListLimit = 50
	// MaxListLimit 是列表条数上限 200。
	MaxListLimit = 200
	// MaxFolderNameRunes 是文件夹名上限（1–100 字符）。
	MaxFolderNameRunes = 100
	// KindDrive 是 message_attachments.kind 的网盘分享取值。
	KindDrive = "drive"
	// ScopeDrive 是配额 details.scope 的网盘取值。
	ScopeDrive = "drive"
)

// File 是 drive_files 表一行的域视图（协议 DriveFile）。
type File struct {
	// ID 是 32 位小写 hex（与聊天附件同形状、不同命名空间）。
	ID string
	// AccountID 是盘主账号 id（u{n}）。
	AccountID string
	// FolderID 是所属文件夹；nil = 根。
	FolderID *string
	// Name 是显示名（可重名；永不参与磁盘路径）。
	Name string
	// MIME 是扩展名白名单推导的存储 mime。
	MIME string
	// Size 是字节数（配额求和依据）。
	Size int64
	// Uploader 是 accountId（app）或 agentId（harness）。
	Uploader string
	// UploaderRole 是 app / harness。
	UploaderRole string
	// CreatedAt 是创建时间（UTC 毫秒）。
	CreatedAt int64
	// UpdatedAt 是最后修改时间（UTC 毫秒）。
	UpdatedAt int64
}

// Folder 是 drive_folders 表一行的域视图（协议 DriveFolder；fileCount 在视图层可选）。
type Folder struct {
	// ID 是 32 位小写 hex。
	ID string
	// AccountID 是盘主账号 id。
	AccountID string
	// Name 是显示名（1–100 字符，可重名）。
	Name string
	// ParentID 是父文件夹；nil = 根。
	ParentID *string
	// CreatedAt 是创建时间（UTC 毫秒）。
	CreatedAt int64
}

// FolderWithCount 是带直属文件数的文件夹视图（列表中 folders[] 与当前 folder 回显用）。
type FolderWithCount struct {
	// Folder 是文件夹本体。
	Folder Folder
	// FileCount 是直属文件数。
	FileCount int64
}

// Usage 是协议 Usage：账号网盘字节用量与文件数。
type Usage struct {
	// UsedBytes 是 SUM(size)（全盘，不含聊天附件）。
	UsedBytes int64
	// QuotaBytes 是账号网盘配额字节。
	QuotaBytes int64
	// FileCount 是全盘文件行数。
	FileCount int64
}

// List 是一次网盘列表查询的结果（协议 DriveList）。
type List struct {
	// Folder 是当前文件夹（根为 nil）。
	Folder *FolderWithCount
	// Folders 是当前层全部文件夹（q 搜索时为空）。
	Folders []FolderWithCount
	// Files 是本页文件（createdAt DESC, id DESC）。
	Files []File
	// Usage 是该盘实时用量。
	Usage Usage
	// NextCursor 是下一页游标；空串表示没有更多。
	NextCursor string
}

// ListQuery 是列表查询入参（folder 空=根；q 非空=全盘按名搜索且忽略 folder）。
type ListQuery struct {
	// AccountID 是盘主账号。
	AccountID string
	// FolderID 是当前文件夹；nil = 根。
	FolderID *string
	// Query 是文件名搜索词（参数化 LIKE，%/_/\ 已转义由 store 实现负责）。
	Query string
	// Limit 是本页条数（1–MaxListLimit；0 = 默认值）。
	Limit int
	// Cursor 是不透明分页游标（空 = 第一页）。
	Cursor string
}

// UploadInput 是一次网盘上传的服务端入参。
type UploadInput struct {
	// AccountID 是盘主账号（token 所属账号）。
	AccountID string
	// RawFileName 是 X-File-Name 原始值（percent-encoding，本包解码一次）。
	RawFileName string
	// FolderID 是目标文件夹；nil = 根。
	FolderID *string
	// UploaderID 是 app=账号 / harness=agent 的 id。
	UploaderID string
	// UploaderRole 是 app / harness。
	UploaderRole string
	// ContentLength 必须是请求 Content-Length（<0 表示 chunked，按 400 拒绝）。
	ContentLength int64
	// Body 是裸字节流。
	Body io.Reader
}

// ImportInput 是「聊天附件存网盘」入参（草案 §9.3）。
type ImportInput struct {
	// AccountID 是盘主账号（必须同时是源附件属主）。
	AccountID string
	// SourceAttachmentID 是源聊天附件 id。
	SourceAttachmentID string
	// FolderID 是目标文件夹；nil = 根。
	FolderID *string
	// UploaderID/UploaderRole 同 UploadInput。
	UploaderID   string
	UploaderRole string
}

// FilePatch 是文件改名/移动补丁（只处理 Set 的字段；FolderIDSet 且 FolderID=nil 表示移到根）。
type FilePatch struct {
	// Name 非 nil 表示改名。
	Name *string
	// FolderIDSet 表示请求显式提交了 folderId 字段。
	FolderIDSet bool
	// FolderID 是目标文件夹；nil = 根。
	FolderID *string
}

// FolderPatch 是文件夹改名/移动补丁（语义同 FilePatch）。
type FolderPatch struct {
	// Name 非 nil 表示改名。
	Name *string
	// ParentIDSet 表示请求显式提交了 parentId 字段。
	ParentIDSet bool
	// ParentID 是目标父文件夹；nil = 根。
	ParentID *string
}

// DeleteFolderResult 是删除文件夹的响应载荷。
type DeleteFolderResult struct {
	// ID 是被删文件夹 id。
	ID string
	// Mode 是实际使用的 mode。
	Mode string
	// MovedFiles 是 mode=move 时移根的文件数。
	MovedFiles int64
	// DeletedFiles 是 mode=purge 时删除的文件数。
	DeletedFiles int64
	// Usage 是删除后的最新用量。
	Usage Usage
}

// Download 是一次已授权的网盘下载。
type Download struct {
	// File 是授权通过的文件行。
	File *File
	// Path 是 dataDir/drive/<accountId>/<id> 的绝对路径。
	Path string
	// Size 是磁盘实际字节数（Content-Length 用）。
	Size int64
}

// ChatAttachment 是 import 源聊天附件的最小元信息（由 AttachmentOpener 提供）。
type ChatAttachment struct {
	// ID 是源聊天附件 id。
	ID string
	// Name 是源附件显示名。
	Name string
	// MIME 是源附件存储 mime。
	MIME string
	// Size 是源附件字节数。
	Size int64
	// CreatedAt 是源附件创建时间。
	CreatedAt int64
}

// AttachmentOpener 由 api 层用 files.Service 适配注入（drive 不直接依赖 files 域服务）：
// 只允许打开本账号的聊天附件（pending/attached 均可且字节仍在）；
// 源不存在/已过期/已删除时实现方必须返回 ErrSourceNotFound（其余错误按内部错误处理）。
type AttachmentOpener interface {
	// OpenChatAttachment 打开源附件字节；调用方负责 Close。
	OpenChatAttachment(ctx context.Context, accountID, attachmentID string) (ChatAttachment, io.ReadCloser, error)
}
