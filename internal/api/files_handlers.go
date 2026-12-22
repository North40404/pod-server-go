// 本文件是文件域（聊天附件 + 网盘）的 HTTP handler 集合（草案 §9/§1.5、P6 分册端点表）。
//
// # 边界与装配
//
//   - 本文件只新增 handler 与 DTO 映射，不注册路由、不修改 internal/api 其它文件；
//     路由由 Batch 2 集成任务在 api.New 中统一挂载（建议挂法见下）。
//   - 依赖全部通过 FilesDeps 注入（store 实现在 internal/store 适配、config/logger 由 main 装配）；
//     handler 不读配置/环境变量，不直接拼 SQL。
//   - 响应信封复用 api.writeJSON / api.WriteError；错误一律先映射为 *api.Error
//     （NewError 按草案 §1.5 矩阵推导状态码，details 只输出白名单字段）。
//
// # 路由（不进本文件注册，供集成任务照抄）
//
//	mux.Handle("POST /attachments", http.HandlerFunc(handlers.AttachmentUpload))
//	mux.Handle("GET /attachments/usage", http.HandlerFunc(handlers.AttachmentUsage)) // 必须早于/更精确于 {id}
//	mux.Handle("GET /attachments/{id}", http.HandlerFunc(handlers.AttachmentDownload))
//	mux.Handle("DELETE /attachments/{id}", http.HandlerFunc(handlers.AttachmentDelete))
//	mux.Handle("GET /attachments/cleanup-preview", handlers.AttachmentCleanupPreview) // app-only，HTTP 层另行套 appOnly
//	mux.Handle("POST /attachments/cleanup", handlers.AttachmentCleanup)            // app-only
//	mux.Handle("GET /drive", http.HandlerFunc(handlers.DriveList))
//	mux.Handle("GET /drive/usage", http.HandlerFunc(handlers.DriveUsage))
//	mux.Handle("POST /drive/folders", http.HandlerFunc(handlers.DriveCreateFolder))
//	mux.Handle("PATCH /drive/folders/{id}", http.HandlerFunc(handlers.DriveUpdateFolder))
//	mux.Handle("DELETE /drive/folders/{id}", http.HandlerFunc(handlers.DriveDeleteFolder))
//	mux.Handle("POST /drive/files", http.HandlerFunc(handlers.DriveUploadFile))
//	mux.Handle("GET /drive/files/{id}", http.HandlerFunc(handlers.DriveDownloadFile))
//	mux.Handle("PATCH /drive/files/{id}", http.HandlerFunc(handlers.DriveUpdateFile))
//	mux.Handle("DELETE /drive/files/{id}", http.HandlerFunc(handlers.DriveDeleteFile))
//	mux.Handle("POST /drive/import", http.HandlerFunc(handlers.DriveImport))
//
// 装配示例（集成任务）：
//
//	source := api.NewChatAttachmentSource(filesService) // files.Service → drive.AttachmentOpener
//	driveService, _ := drive.NewService(drive.Config{DataDir: cfg.DataDir, ...}, driveRepo, source)
//	filesService, _ := files.NewService(files.Config{DataDir: cfg.DataDir, ...}, filesRepo)
//	handlers := api.NewFilesHandlers(server, api.FilesDeps{
//	    Files: filesService, Drive: driveService, Config: cfg, Logger: logger,
//	    Principal: func(r *http.Request) (api.FilesPrincipal, bool) { /* 从 auth 中间件取主体 */ },
//	})
//
// 下载响应头（草案 §9.1/§9.2 冻结）：Content-Type=存储 mime、Content-Length=实际字节、
// Content-Disposition RFC 5987 清洗名、Cache-Control: private, no-store、Accept-Ranges: none、
// X-Content-Type-Options: nosniff；不支持 Range/206/HEAD（忽略 Range 整传 200）。
// 下载凭证只认 Authorization 头（?token= 由鉴权中间件按未认证处理）。
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"pod-server-go/internal/config"
	"pod-server-go/internal/drive"
	"pod-server-go/internal/files"
)

// filesJSONBodyLimit 是文件域 JSON 请求体上限（草案 §1.3：JSON body 超限 413 payload_too_large）。
const filesJSONBodyLimit int64 = 1 << 20

// 文件域请求头名（CORS 白名单已在 middleware.go 声明 X-File-Name / X-Folder-Id / X-Upload-Id）。
const (
	filesHeaderFileName = "X-File-Name"
	filesHeaderUploadID = "X-Upload-Id"
	driveHeaderFolderID = "X-Folder-Id"
)

// FilesPrincipal 是文件域端点需要的鉴权主体；由 auth 中间件/集成任务解析后注入。
type FilesPrincipal struct {
	// AccountID 是 token 所属账号（u{n}）。
	AccountID string
	// DeviceID 是 token 绑定设备（d{n}；可选）。
	DeviceID string
	// Role 是 app | harness。
	Role string
	// AgentID 是 harness token 承载的 agent（可选）。
	AgentID string
}

// FilesDeps 是文件域 handler 的只读依赖，全部由 main/集成任务装配。
type FilesDeps struct {
	// Files 是聊天附件服务（上传/下载/取消/用量）。
	Files *files.Service
	// Drive 是网盘服务（列表/文件夹/文件/上传/下载/import）。
	Drive *drive.Service
	// Config 是生效配置（只读；本文件目前只在装配层使用，保留给后续限流/水位扩展）。
	Config config.Config
	// Logger 是结构化日志；nil 用 slog.Default()。
	Logger *slog.Logger
	// Now 是时钟注入点；nil 用 time.Now。
	Now func() time.Time
	// UploadLimiter 是 per-account 上传限流器（30/min + 并发2；attachments 与 drive 共享桶）。nil 时
	// NewFilesHandlers 用 Now 创建默认限流器；多 handler 实例共用桶可注入同一指针。
	UploadLimiter *UploadLimiter
	// Principal 从请求解析鉴权主体（由 auth 中间件注入；nil 或返回 false 一律 401 invalid_token）。
	Principal func(r *http.Request) (FilesPrincipal, bool)
}

// FilesHandlers 是文件域 handler 集合；并发安全（writeJSON/writeError 无状态，服务与 uploadLimiter 并发安全）。
type FilesHandlers struct {
	deps       FilesDeps
	log        *slog.Logger
	now        func() time.Time
	writeJSON  func(w http.ResponseWriter, r *http.Request, status int, payload any)
	writeError func(w http.ResponseWriter, r *http.Request, err error)
	// uploadLimiter 是本 handler 使用的上传限流器（NewFilesHandlers 必填；nil-safe 由 handler 防御）。
	uploadLimiter *UploadLimiter
}

// NewFilesHandlers 构造文件域 handler；server 可为 nil（用内置的兜底 JSON 写出器，便于单测）。
func NewFilesHandlers(server *Server, deps FilesDeps) *FilesHandlers {
	handlers := &FilesHandlers{deps: deps, log: deps.Logger, now: deps.Now}
	if handlers.log == nil {
		handlers.log = slog.Default()
	}
	if handlers.now == nil {
		handlers.now = time.Now
	}
	if server != nil {
		handlers.writeJSON = server.writeJSON
		handlers.writeError = server.WriteError
	} else {
		handlers.writeJSON = filesFallbackJSON
		handlers.writeError = filesFallbackError
	}
	// 默认在 handler 内创建一个默认限流器（30/min、并发2），attachments 与 drive 上传共享同一实例；
	// 多实例要共享桶时由 FilesDeps.UploadLimiter 注入同一个指针。时钟与 handler 的 Now 对齐。
	if deps.UploadLimiter != nil {
		handlers.uploadLimiter = deps.UploadLimiter
	} else {
		handlers.uploadLimiter = NewUploadLimiter(handlers.now)
	}
	return handlers
}

// NewChatAttachmentSource 把聊天附件服务适配为网盘 import 的源（drive.AttachmentOpener）。
// 源附件不存在/过期/删除统一映射为 drive.ErrSourceNotFound（网盘侧再映射 404 attachment）。
func NewChatAttachmentSource(service *files.Service) drive.AttachmentOpener {
	return &chatAttachmentSource{service: service}
}

// Routes 返回文件域 pattern→handler 映射（本文件不注册路由；集成任务逐个 mux.Handle）。
//
// 注意：GET /attachments/usage、GET /attachments/cleanup-preview 与 GET /attachments/{id} 的
// 静态段/通配段不冲突——Go 1.22 ServeMux 按「更具体模式优先」匹配，与注册顺序无关。
// 两个 cleanup 路由是 app-only：router.go 在 authMiddleware 内另外单独套 appOnly（不能只依赖本表）。
func (h *FilesHandlers) Routes() map[string]http.Handler {
	return map[string]http.Handler{
		"POST /attachments":          http.HandlerFunc(h.AttachmentUpload),
		"GET /attachments/usage":     http.HandlerFunc(h.AttachmentUsage),
		filesRouteCleanupPreview:     http.HandlerFunc(h.AttachmentCleanupPreview),
		filesRouteCleanup:            http.HandlerFunc(h.AttachmentCleanup),
		"GET /attachments/{id}":      http.HandlerFunc(h.AttachmentDownload),
		"DELETE /attachments/{id}":   http.HandlerFunc(h.AttachmentDelete),
		"GET /drive":                 http.HandlerFunc(h.DriveList),
		"GET /drive/usage":           http.HandlerFunc(h.DriveUsage),
		"POST /drive/folders":        http.HandlerFunc(h.DriveCreateFolder),
		"PATCH /drive/folders/{id}":  http.HandlerFunc(h.DriveUpdateFolder),
		"DELETE /drive/folders/{id}": http.HandlerFunc(h.DriveDeleteFolder),
		"POST /drive/files":          http.HandlerFunc(h.DriveUploadFile),
		"GET /drive/files/{id}":      http.HandlerFunc(h.DriveDownloadFile),
		"PATCH /drive/files/{id}":    http.HandlerFunc(h.DriveUpdateFile),
		"DELETE /drive/files/{id}":   http.HandlerFunc(h.DriveDeleteFile),
		"POST /drive/import":         http.HandlerFunc(h.DriveImport),
	}
}

// chatAttachmentSource 是 drive.AttachmentOpener 的适配器。
type chatAttachmentSource struct {
	service *files.Service
}

// OpenChatAttachment 实现 drive.AttachmentOpener。
func (s *chatAttachmentSource) OpenChatAttachment(
	ctx context.Context, accountID, attachmentID string,
) (drive.ChatAttachment, io.ReadCloser, error) {
	if s.service == nil {
		return drive.ChatAttachment{}, nil, errors.New("api: 聊天附件服务未注入")
	}
	attachment, reader, err := s.service.OpenChatAttachment(ctx, accountID, attachmentID)
	if err != nil {
		if errors.Is(err, files.ErrNotFound) {
			return drive.ChatAttachment{}, nil, drive.ErrSourceNotFound
		}
		return drive.ChatAttachment{}, nil, err
	}
	return drive.ChatAttachment{
		ID:        attachment.ID,
		Name:      attachment.Name,
		MIME:      attachment.MIME,
		Size:      attachment.Size,
		CreatedAt: attachment.CreatedAt,
	}, reader, nil
}

// ---------------------------------------------------------------------------
// 请求解析与响应 DTO
// ---------------------------------------------------------------------------

// filesAttachmentView 是协议 AttachmentFile（草案 §9.2）。
type filesAttachmentView struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Size      int64  `json:"size"`
	MIME      string `json:"mime"`
	Status    string `json:"status"`
	CreatedAt int64  `json:"createdAt"`
	ExpiresAt *int64 `json:"expiresAt"`
}

// filesUsageView 是协议 Usage（草案 §9.2，附件与网盘同形）。
type filesUsageView struct {
	UsedBytes  int64 `json:"usedBytes"`
	QuotaBytes int64 `json:"quotaBytes"`
	FileCount  int64 `json:"fileCount"`
}

// filesUploadResponse 是 POST /attachments 成功响应（草案 §9.2：内联 file+usage）。
type filesUploadResponse struct {
	OK    bool                `json:"ok"`
	File  filesAttachmentView `json:"file"`
	Usage filesUsageView      `json:"usage"`
}

// filesUsageResponse 是 GET /attachments/usage（与 GET /drive/usage 共用形状）。
type filesUsageResponse struct {
	OK    bool           `json:"ok"`
	Usage filesUsageView `json:"usage"`
}

// filesOKResponse 是 {ok:true} 最小成功响应（取消上传等）。
type filesOKResponse struct {
	OK bool `json:"ok"`
}

// driveUploaderView 是协议 Uploader（kind account|agent）。
type driveUploaderView struct {
	Kind string `json:"kind"`
	ID   string `json:"id"`
}

// driveFileView 是协议 DriveFile（草案 §9.3）。
type driveFileView struct {
	ID           string            `json:"id"`
	Name         string            `json:"name"`
	MIME         string            `json:"mime"`
	Size         int64             `json:"size"`
	FolderID     *string           `json:"folderId"`
	Uploader     driveUploaderView `json:"uploader"`
	UploaderRole string            `json:"uploaderRole"`
	CreatedAt    int64             `json:"createdAt"`
	UpdatedAt    int64             `json:"updatedAt"`
}

// driveFolderView 是协议 DriveFolder（fileCount 仅列表/回显时出现）。
type driveFolderView struct {
	ID        string  `json:"id"`
	Name      string  `json:"name"`
	ParentID  *string `json:"parentId"`
	CreatedAt int64   `json:"createdAt"`
	FileCount *int64  `json:"fileCount,omitempty"`
}

// driveListView 是 GET /drive 成功响应（协议 DriveList）。
type driveListView struct {
	OK         bool              `json:"ok"`
	Folder     *driveFolderView  `json:"folder"`
	Folders    []driveFolderView `json:"folders"`
	Files      []driveFileView   `json:"files"`
	Usage      filesUsageView    `json:"usage"`
	NextCursor *string           `json:"nextCursor"`
}

// driveFileResponse 是上传/改名移动/import 的成功响应（file+usage）。
type driveFileResponse struct {
	OK    bool           `json:"ok"`
	File  driveFileView  `json:"file"`
	Usage filesUsageView `json:"usage"`
}

// driveFilePatchResponse 是 PATCH /drive/files/{id} 的成功响应（只需 file）。
type driveFilePatchResponse struct {
	OK   bool          `json:"ok"`
	File driveFileView `json:"file"`
}

// driveFolderResponse 是文件夹创建/改名的成功响应。
type driveFolderResponse struct {
	OK     bool            `json:"ok"`
	Folder driveFolderView `json:"folder"`
}

// driveFolderDeleteResponse 是 DELETE /drive/folders/{id} 的成功响应。
type driveFolderDeleteResponse struct {
	OK           bool           `json:"ok"`
	ID           string         `json:"id"`
	Mode         string         `json:"mode"`
	MovedFiles   int64          `json:"movedFiles"`
	DeletedFiles int64          `json:"deletedFiles"`
	Usage        filesUsageView `json:"usage"`
}

// driveFileDeleteResponse 是 DELETE /drive/files/{id} 的成功响应。
type driveFileDeleteResponse struct {
	OK bool   `json:"ok"`
	ID string `json:"id"`
}

// filesFallbackFailure 是 server 为 nil 时的失败信封（与 reply.go 保持一致）。
type filesFallbackFailure struct {
	OK      bool          `json:"ok"`
	Code    string        `json:"code"`
	Message string        `json:"message"`
	Details *ErrorDetails `json:"details,omitempty"`
}

// filesFallbackJSON 是 server 为 nil 时的 JSON 写出兜底（单测用）。
func filesFallbackJSON(w http.ResponseWriter, _ *http.Request, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

// filesFallbackError 是 server 为 nil 时的错误写出兜底（单测用）。
func filesFallbackError(w http.ResponseWriter, r *http.Request, err error) {
	var apiErr *Error
	if !errors.As(err, &apiErr) {
		apiErr = InternalError(err)
	}
	status := apiErr.Status
	if status == 0 {
		status = StatusForCode(apiErr.Code)
	}
	filesFallbackJSON(w, r, status, filesFallbackFailure{
		OK:      false,
		Code:    apiErr.Code,
		Message: apiErr.Message,
		Details: apiErr.Details,
	})
}

// filesAttachmentViewOf 把域附件映射为协议视图。
func filesAttachmentViewOf(attachment *files.Attachment) filesAttachmentView {
	view := filesAttachmentView{
		ID:        attachment.ID,
		Name:      attachment.Name,
		Size:      attachment.Size,
		MIME:      attachment.MIME,
		Status:    attachment.Status,
		CreatedAt: attachment.CreatedAt,
		ExpiresAt: attachment.ExpiresAt,
	}
	return view
}

// filesUsageViewOf 把域用量映射为协议视图。
func filesUsageViewOf(usage files.Usage) filesUsageView {
	return filesUsageView{
		UsedBytes:  usage.UsedBytes,
		QuotaBytes: usage.QuotaBytes,
		FileCount:  usage.FileCount,
	}
}

// driveUsageViewOf 把网盘用量映射为协议视图。
func driveUsageViewOf(usage drive.Usage) filesUsageView {
	return filesUsageView{
		UsedBytes:  usage.UsedBytes,
		QuotaBytes: usage.QuotaBytes,
		FileCount:  usage.FileCount,
	}
}

// driveUploaderOf 把上传者角色映射为协议 Uploader（app→account，harness→agent）。
func driveUploaderOf(file drive.File) driveUploaderView {
	kind := "account"
	if file.UploaderRole == drive.UploaderRoleHarness {
		kind = "agent"
	}
	return driveUploaderView{Kind: kind, ID: file.Uploader}
}

// driveFileViewOf 把域文件映射为协议视图。
func driveFileViewOf(file drive.File) driveFileView {
	return driveFileView{
		ID:           file.ID,
		Name:         file.Name,
		MIME:         file.MIME,
		Size:         file.Size,
		FolderID:     file.FolderID,
		Uploader:     driveUploaderOf(file),
		UploaderRole: file.UploaderRole,
		CreatedAt:    file.CreatedAt,
		UpdatedAt:    file.UpdatedAt,
	}
}

// driveFolderViewOf 把域文件夹映射为协议视图；withCount 控制是否输出 fileCount。
func driveFolderViewOf(folder drive.FolderWithCount, withCount bool) driveFolderView {
	view := driveFolderView{
		ID:        folder.Folder.ID,
		Name:      folder.Folder.Name,
		ParentID:  folder.Folder.ParentID,
		CreatedAt: folder.Folder.CreatedAt,
	}
	if withCount {
		count := folder.FileCount
		view.FileCount = &count
	}
	return view
}

// driveListViewOf 把域列表映射为协议 DriveList。
func driveListViewOf(list *drive.List) driveListView {
	view := driveListView{
		OK:      true,
		Folders: make([]driveFolderView, 0, len(list.Folders)),
		Files:   make([]driveFileView, 0, len(list.Files)),
		Usage:   driveUsageViewOf(list.Usage),
	}
	for _, folder := range list.Folders {
		view.Folders = append(view.Folders, driveFolderViewOf(folder, true))
	}
	for _, file := range list.Files {
		view.Files = append(view.Files, driveFileViewOf(file))
	}
	if list.Folder != nil {
		folder := driveFolderViewOf(*list.Folder, true)
		view.Folder = &folder
	}
	if list.NextCursor != "" {
		cursor := list.NextCursor
		view.NextCursor = &cursor
	}
	return view
}

// ---------------------------------------------------------------------------
// 通用请求/响应助手
// ---------------------------------------------------------------------------

// principal 取当前请求的鉴权主体；未认证返回 false。
func (h *FilesHandlers) principal(r *http.Request) (FilesPrincipal, bool) {
	if h.deps.Principal == nil {
		return FilesPrincipal{}, false
	}
	principal, ok := h.deps.Principal(r)
	if !ok || strings.TrimSpace(principal.AccountID) == "" {
		return FilesPrincipal{}, false
	}
	if strings.TrimSpace(principal.Role) == "" {
		principal.Role = "app"
	}
	return principal, true
}

// unauthorized 构造 401 invalid_token（草案 §1.5）。
func filesUnauthorized() *Error {
	return NewError("invalid_token", "登录状态无效或已过期")
}

// requireFiles/requireDrive 检查服务是否已注入；未注入按 500 internal 处理（不静默成功）。
func (h *FilesHandlers) requireFiles(w http.ResponseWriter, r *http.Request) bool {
	if h.deps.Files != nil {
		return true
	}
	h.writeError(w, r, InternalError(errors.New("api: files.Service 未注入")))
	return false
}

// requireDrive 检查网盘服务是否已注入。
func (h *FilesHandlers) requireDrive(w http.ResponseWriter, r *http.Request) bool {
	if h.deps.Drive != nil {
		return true
	}
	h.writeError(w, r, InternalError(errors.New("api: drive.Service 未注入")))
	return false
}

// filesSingleHeader 读取唯一请求头值：缺失返回 found=false；重复/超长返回 400。
func filesSingleHeader(r *http.Request, name, duplicateReason string) (string, bool, *Error) {
	values := r.Header.Values(name)
	if len(values) == 0 {
		return "", false, nil
	}
	if len(values) > 1 {
		return "", false, filesInvalidRequest(name, duplicateReason, "请求头重复")
	}
	if len(values[0]) > 2048 {
		return "", false, filesInvalidRequest(name, "header_too_long", "请求头过长")
	}
	return strings.TrimSpace(values[0]), true, nil
}

// filesInvalidRequest 构造 400 invalid_request（details.field/reason 按草案 §1.2）。
func filesInvalidRequest(field, reason, message string) *Error {
	details := &ErrorDetails{Reason: reason}
	if field != "" {
		details.Field = field
	}
	return NewError("invalid_request", message).WithDetails(details)
}

// filesDecodeJSON 解析 JSON 请求体（上限 1 MiB；超限 → 413 payload_too_large）。
func (h *FilesHandlers) filesDecodeJSON(w http.ResponseWriter, r *http.Request, target any) *Error {
	if r.Body == nil {
		return filesInvalidRequest("body", "missing_body", "请求体不能为空")
	}
	limited := http.MaxBytesReader(w, r.Body, filesJSONBodyLimit)
	if err := json.NewDecoder(limited).Decode(target); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			return NewError("payload_too_large", "请求体超过 1 MiB")
		}
		return filesInvalidRequest("body", "invalid_json", "请求体不是合法 JSON")
	}
	return nil
}

// filesDecodeJSONObject 解析 JSON 对象（用于需要区分「字段缺失 / 显式 null」的 PATCH）。
func (h *FilesHandlers) filesDecodeJSONObject(w http.ResponseWriter, r *http.Request) (map[string]json.RawMessage, *Error) {
	var body map[string]json.RawMessage
	if apiErr := h.filesDecodeJSON(w, r, &body); apiErr != nil {
		return nil, apiErr
	}
	if body == nil {
		body = map[string]json.RawMessage{}
	}
	return body, nil
}

// filesStringField 读取对象里的字符串字段：缺失返回 set=false。
func filesStringField(body map[string]json.RawMessage, key string) (string, bool, *Error) {
	raw, ok := body[key]
	if !ok {
		return "", false, nil
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return "", false, filesInvalidRequest(key, "invalid_type", "字段类型不正确")
	}
	return value, true, nil
}

// filesNullableStringField 读取对象里的可空字符串字段：缺失 set=false；null 返回 (nil,true)。
func filesNullableStringField(body map[string]json.RawMessage, key string) (*string, bool, *Error) {
	raw, ok := body[key]
	if !ok {
		return nil, false, nil
	}
	if strings.TrimSpace(string(raw)) == "null" {
		return nil, true, nil
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return nil, false, filesInvalidRequest(key, "invalid_type", "字段类型不正确")
	}
	return &value, true, nil
}

// filesLimitParam 解析 ?limit=；缺省返回 0（由服务使用默认值），非整数/≤0 → 400 invalid_limit
// （草案 §1.5 分页行；显式 limit=0 也是非法，不能静默回落到默认值）。
func (h *FilesHandlers) filesLimitParam(r *http.Request) (int, *Error) {
	raw := strings.TrimSpace(r.URL.Query().Get("limit"))
	if raw == "" {
		return 0, nil
	}
	limit, err := strconv.Atoi(raw)
	if err != nil || limit < 1 {
		return 0, NewError("invalid_limit", "limit 必须是 1–200 的整数")
	}
	return limit, nil
}

// filesUploader 从主体推导网盘上传者（app→账号；harness→agent，缺 agent 时退化为账号）。
func filesUploader(principal FilesPrincipal) (uploaderID, role string) {
	role = strings.ToLower(strings.TrimSpace(principal.Role))
	if role != "harness" {
		role = "app"
	}
	uploaderID = strings.TrimSpace(principal.AccountID)
	if role == "harness" {
		if agentID := strings.TrimSpace(principal.AgentID); agentID != "" {
			uploaderID = agentID
		}
	}
	return uploaderID, role
}

// ---------------------------------------------------------------------------
// 错误映射（域错误 → 草案 §1.5 协议错误）
// ---------------------------------------------------------------------------

// filesAPIError 把 files 域错误映射为 *Error（quota_exceeded/too_large/not_found/conflict/invalid_request）。
func filesAPIError(err error) *Error {
	var quota *files.QuotaError
	if errors.As(err, &quota) {
		used, total := quota.UsedBytes, quota.QuotaBytes
		scope := quota.Scope
		if scope == "" {
			scope = files.ScopeAttachments
		}
		return NewError("quota_exceeded", "账号附件空间不足").WithDetails(&ErrorDetails{
			Scope:      scope,
			UsedBytes:  &used,
			QuotaBytes: &total,
		})
	}
	var tooLarge *files.TooLargeError
	if errors.As(err, &tooLarge) {
		limit := tooLarge.LimitBytes
		return NewError("too_large", "文件超过单文件上限").WithDetails(&ErrorDetails{LimitBytes: &limit})
	}
	var notFoundErr *files.NotFoundError
	if errors.As(err, &notFoundErr) {
		return filesNotFoundAPIError(notFoundErr.Resource, notFoundErr.Reason)
	}
	var conflict *files.ConflictError
	if errors.As(err, &conflict) {
		return NewError("conflict", filesConflictMessage(conflict.Reason)).WithDetails(
			&ErrorDetails{Reason: conflict.Reason})
	}
	var invalid *files.InvalidRequestError
	if errors.As(err, &invalid) {
		return filesInvalidRequest(invalid.Field, invalid.Reason, "请求参数不合法")
	}
	return InternalError(err)
}

// driveAPIError 把 drive 域错误映射为 *Error。
func driveAPIError(err error) *Error {
	var quota *drive.QuotaError
	if errors.As(err, &quota) {
		used, total := quota.UsedBytes, quota.QuotaBytes
		scope := quota.Scope
		if scope == "" {
			scope = drive.ScopeDrive
		}
		return NewError("quota_exceeded", "账号网盘空间不足").WithDetails(&ErrorDetails{
			Scope:      scope,
			UsedBytes:  &used,
			QuotaBytes: &total,
		})
	}
	var tooLarge *drive.TooLargeError
	if errors.As(err, &tooLarge) {
		limit := tooLarge.LimitBytes
		return NewError("too_large", "文件超过网盘单文件上限").WithDetails(&ErrorDetails{LimitBytes: &limit})
	}
	var notFoundErr *drive.NotFoundError
	if errors.As(err, &notFoundErr) {
		return filesNotFoundAPIError(notFoundErr.Resource, notFoundErr.Reason)
	}
	var cursorErr *drive.InvalidCursorError
	if errors.As(err, &cursorErr) {
		return NewError("invalid_cursor", "分页游标不合法，请从第一页重查").WithDetails(
			&ErrorDetails{Reason: cursorErr.Reason})
	}
	var limitErr *drive.InvalidLimitError
	if errors.As(err, &limitErr) {
		return NewError("invalid_limit", fmt.Sprintf("limit 必须是 1–%d 的整数", limitErr.Max))
	}
	var conflict *drive.ConflictError
	if errors.As(err, &conflict) {
		return NewError("conflict", "网盘状态冲突").WithDetails(&ErrorDetails{Reason: conflict.Reason})
	}
	var invalid *drive.InvalidRequestError
	if errors.As(err, &invalid) {
		return filesInvalidRequest(invalid.Field, invalid.Reason, "请求参数不合法")
	}
	return InternalError(err)
}

// filesNotFoundAPIError 构造 404 not_found（details.resource/reason 按草案 §1.2 白名单）。
func filesNotFoundAPIError(resource, reason string) *Error {
	if reason == "" {
		reason = "missing"
	}
	details := &ErrorDetails{Resource: resource, Reason: reason}
	message := "资源不存在或已不可用"
	switch reason {
	case "expired":
		message = "资源已过期"
	case "deleted":
		message = "资源已被删除"
	}
	return NewError("not_found", message).WithDetails(details)
}

// filesConflictMessage 把附件冲突原因转成中文用户文案。
func filesConflictMessage(reason string) string {
	switch reason {
	case files.ReasonAttachmentInUse:
		return "附件已被消息引用，不能取消"
	case files.ReasonAttachmentAlreadyUsed:
		return "附件已被其它消息使用"
	case files.ReasonUploadIDReuse:
		return "上传幂等键已用于不同上传或该上传已失效"
	default:
		return "附件状态冲突"
	}
}

// ---------------------------------------------------------------------------
// 下载响应
// ---------------------------------------------------------------------------

// filesWriteDownload 输出附件/网盘文件字节（无 Range/206/HEAD；草案 §9.1 冻结）。
// 打开失败发生在状态码写出前：未知错误 500 internal（不泄露内部细节）；
// 传输中断只记 debug（客户端断开属正常）。
func (h *FilesHandlers) filesWriteDownload(
	w http.ResponseWriter, r *http.Request,
	name, mime, blobPath string,
	size int64,
) {
	file, err := os.Open(blobPath)
	if err != nil {
		h.log.Error("打开下载文件失败", "request_id", requestIDFrom(r), "path", blobPath, "err", err)
		h.writeError(w, r, InternalError(err))
		return
	}
	defer func() { _ = file.Close() }()

	w.Header().Set("Content-Type", mime)
	w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	w.Header().Set("Content-Disposition", filesContentDisposition(name))
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("Accept-Ranges", "none")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	if _, copyErr := io.Copy(w, file); copyErr != nil {
		h.log.Debug("下载传输中断（客户端可能已断开）", "request_id", requestIDFrom(r), "err", copyErr)
	}
}

// filesContentDisposition 构造 RFC 5987 下载文件名头（草案 §9.1）。
func filesContentDisposition(name string) string {
	return "attachment; filename*=UTF-8''" + filesEncodeRFC5987(name)
}

// filesEncodeRFC5987 对文件名做 RFC 5987 percent-encoding（attr-char 原样，其余 %XX）。
func filesEncodeRFC5987(value string) string {
	var builder strings.Builder
	builder.Grow(len(value) * 2)
	for index := 0; index < len(value); index++ {
		char := value[index]
		switch {
		case char >= 'a' && char <= 'z',
			char >= 'A' && char <= 'Z',
			char >= '0' && char <= '9',
			char == '!', char == '#', char == '$', char == '&', char == '+', char == '-',
			char == '.', char == '^', char == '_', char == '`', char == '|', char == '~':
			builder.WriteByte(char)
		default:
			builder.WriteString(fmt.Sprintf("%%%02X", char))
		}
	}
	return builder.String()
}

// ---------------------------------------------------------------------------
// 聊天附件端点（草案 §9.2、P6 分册 §4）
// ---------------------------------------------------------------------------

// AttachmentUpload 是 POST /attachments：裸字节上传聊天附件（X-File-Name/Content-Length 必填）。
func (h *FilesHandlers) AttachmentUpload(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(r)
	if !ok {
		h.writeError(w, r, filesUnauthorized())
		return
	}
	if !h.requireFiles(w, r) {
		return
	}
	if h.uploadLimiter != nil {
		lease, denial := h.uploadLimiter.acquire(principal.AccountID)
		if denial != nil {
			h.writeError(w, r, uploadLimitError(denial))
			return
		}
		defer lease.Release()
	}
	fileName, found, apiErr := filesSingleHeader(r, filesHeaderFileName, files.ReasonDuplicateFileNameHeader)
	if apiErr != nil {
		h.writeError(w, r, apiErr)
		return
	}
	if !found {
		h.writeError(w, r, filesInvalidRequest(filesHeaderFileName, files.ReasonMissingFileName, "缺少文件名"))
		return
	}
	uploadID, uploadIDFound, uploadIDErr := filesSingleHeader(r, filesHeaderUploadID, files.ReasonDuplicateUploadIDHeader)
	if uploadIDErr != nil {
		h.writeError(w, r, uploadIDErr)
		return
	}
	if uploadIDFound && !files.ValidUploadID(uploadID) {
		h.writeError(w, r, filesInvalidRequest(filesHeaderUploadID, files.ReasonInvalidUploadID, "X-Upload-Id 不合法"))
		return
	}

	attachment, usage, err := h.deps.Files.Upload(r.Context(), files.UploadInput{
		OwnerAccountID: principal.AccountID,
		RawFileName:    fileName,
		ContentLength:  r.ContentLength,
		Body:           r.Body,
		UploadID:       uploadID,
	})
	if err != nil {
		h.writeError(w, r, filesAPIError(err))
		return
	}
	h.writeJSON(w, r, http.StatusOK, filesUploadResponse{
		OK:    true,
		File:  filesAttachmentViewOf(attachment),
		Usage: filesUsageViewOf(usage),
	})
}

// AttachmentDownload 是 GET /attachments/{id}：属主或引用消息所在会话成员可下载。
func (h *FilesHandlers) AttachmentDownload(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(r)
	if !ok {
		h.writeError(w, r, filesUnauthorized())
		return
	}
	if !h.requireFiles(w, r) {
		return
	}
	download, err := h.deps.Files.Download(r.Context(), principal.AccountID, r.PathValue("id"))
	if err != nil {
		h.writeError(w, r, filesAPIError(err))
		return
	}
	h.filesWriteDownload(w, r, download.Attachment.Name, download.Attachment.MIME, download.Path, download.Size)
}

// AttachmentDelete 是 DELETE /attachments/{id}：取消 pending 上传（attached → 409）。
func (h *FilesHandlers) AttachmentDelete(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(r)
	if !ok {
		h.writeError(w, r, filesUnauthorized())
		return
	}
	if !h.requireFiles(w, r) {
		return
	}
	if err := h.deps.Files.Delete(r.Context(), principal.AccountID, r.PathValue("id")); err != nil {
		h.writeError(w, r, filesAPIError(err))
		return
	}
	h.writeJSON(w, r, http.StatusOK, filesOKResponse{OK: true})
}

// AttachmentUsage 是 GET /attachments/usage：账号附件配额用量。
func (h *FilesHandlers) AttachmentUsage(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(r)
	if !ok {
		h.writeError(w, r, filesUnauthorized())
		return
	}
	if !h.requireFiles(w, r) {
		return
	}
	usage, err := h.deps.Files.Usage(r.Context(), principal.AccountID)
	if err != nil {
		h.writeError(w, r, filesAPIError(err))
		return
	}
	h.writeJSON(w, r, http.StatusOK, filesUsageResponse{OK: true, Usage: filesUsageViewOf(usage)})
}

// ---------------------------------------------------------------------------
// 网盘端点（草案 §9.3、P6 分册 §5）
// ---------------------------------------------------------------------------

// DriveList 是 GET /drive?folder&q&cursor&limit：文件夹全量 + 文件游标分页 + 用量。
func (h *FilesHandlers) DriveList(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(r)
	if !ok {
		h.writeError(w, r, filesUnauthorized())
		return
	}
	if !h.requireDrive(w, r) {
		return
	}
	limit, apiErr := h.filesLimitParam(r)
	if apiErr != nil {
		h.writeError(w, r, apiErr)
		return
	}
	query := drive.ListQuery{
		AccountID: principal.AccountID,
		Query:     r.URL.Query().Get("q"),
		Cursor:    r.URL.Query().Get("cursor"),
		Limit:     limit,
	}
	if folder := strings.TrimSpace(r.URL.Query().Get("folder")); folder != "" {
		query.FolderID = &folder
	}
	list, err := h.deps.Drive.List(r.Context(), query)
	if err != nil {
		h.writeError(w, r, driveAPIError(err))
		return
	}
	h.writeJSON(w, r, http.StatusOK, driveListViewOf(list))
}

// DriveUsage 是 GET /drive/usage：账号网盘配额用量。
func (h *FilesHandlers) DriveUsage(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(r)
	if !ok {
		h.writeError(w, r, filesUnauthorized())
		return
	}
	if !h.requireDrive(w, r) {
		return
	}
	usage, err := h.deps.Drive.Usage(r.Context(), principal.AccountID)
	if err != nil {
		h.writeError(w, r, driveAPIError(err))
		return
	}
	h.writeJSON(w, r, http.StatusOK, filesUsageResponse{OK: true, Usage: driveUsageViewOf(usage)})
}

// DriveCreateFolder 是 POST /drive/folders：{name, parentId?}。
func (h *FilesHandlers) DriveCreateFolder(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(r)
	if !ok {
		h.writeError(w, r, filesUnauthorized())
		return
	}
	if !h.requireDrive(w, r) {
		return
	}
	var body struct {
		Name     string  `json:"name"`
		ParentID *string `json:"parentId"`
	}
	if apiErr := h.filesDecodeJSON(w, r, &body); apiErr != nil {
		h.writeError(w, r, apiErr)
		return
	}
	folder, err := h.deps.Drive.CreateFolder(r.Context(), principal.AccountID, body.Name, body.ParentID)
	if err != nil {
		h.writeError(w, r, driveAPIError(err))
		return
	}
	h.writeJSON(w, r, http.StatusOK, driveFolderResponse{OK: true, Folder: driveFolderViewOf(*folder, true)})
}

// DriveUpdateFolder 是 PATCH /drive/folders/{id}：{name?, parentId?（null=根）}。
func (h *FilesHandlers) DriveUpdateFolder(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(r)
	if !ok {
		h.writeError(w, r, filesUnauthorized())
		return
	}
	if !h.requireDrive(w, r) {
		return
	}
	body, apiErr := h.filesDecodeJSONObject(w, r)
	if apiErr != nil {
		h.writeError(w, r, apiErr)
		return
	}
	name, nameSet, apiErr := filesStringField(body, "name")
	if apiErr != nil {
		h.writeError(w, r, apiErr)
		return
	}
	parentID, parentSet, apiErr := filesNullableStringField(body, "parentId")
	if apiErr != nil {
		h.writeError(w, r, apiErr)
		return
	}
	patch := drive.FolderPatch{ParentIDSet: parentSet, ParentID: parentID}
	if nameSet {
		patch.Name = &name
	}
	folder, err := h.deps.Drive.UpdateFolder(r.Context(), principal.AccountID, r.PathValue("id"), patch)
	if err != nil {
		h.writeError(w, r, driveAPIError(err))
		return
	}
	h.writeJSON(w, r, http.StatusOK, driveFolderResponse{OK: true, Folder: driveFolderViewOf(*folder, true)})
}

// DriveDeleteFolder 是 DELETE /drive/folders/{id}?mode=move|purge。
func (h *FilesHandlers) DriveDeleteFolder(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(r)
	if !ok {
		h.writeError(w, r, filesUnauthorized())
		return
	}
	if !h.requireDrive(w, r) {
		return
	}
	result, err := h.deps.Drive.DeleteFolder(
		r.Context(), principal.AccountID, r.PathValue("id"), r.URL.Query().Get("mode"))
	if err != nil {
		h.writeError(w, r, driveAPIError(err))
		return
	}
	h.writeJSON(w, r, http.StatusOK, driveFolderDeleteResponse{
		OK:           true,
		ID:           result.ID,
		Mode:         result.Mode,
		MovedFiles:   result.MovedFiles,
		DeletedFiles: result.DeletedFiles,
		Usage:        driveUsageViewOf(result.Usage),
	})
}

// DriveUploadFile 是 POST /drive/files：裸字节 + X-File-Name（必）+ X-Folder-Id（可选）。
func (h *FilesHandlers) DriveUploadFile(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(r)
	if !ok {
		h.writeError(w, r, filesUnauthorized())
		return
	}
	if !h.requireDrive(w, r) {
		return
	}
	if h.uploadLimiter != nil {
		lease, denial := h.uploadLimiter.acquire(principal.AccountID)
		if denial != nil {
			h.writeError(w, r, uploadLimitError(denial))
			return
		}
		defer lease.Release()
	}
	fileName, found, apiErr := filesSingleHeader(r, filesHeaderFileName, files.ReasonDuplicateFileNameHeader)
	if apiErr != nil {
		h.writeError(w, r, apiErr)
		return
	}
	if !found {
		h.writeError(w, r, filesInvalidRequest(filesHeaderFileName, files.ReasonMissingFileName, "缺少文件名"))
		return
	}
	var folderID *string
	if folder, folderFound, folderErr := filesSingleHeader(r, driveHeaderFolderID, "duplicate_folder_header"); folderErr != nil {
		h.writeError(w, r, folderErr)
		return
	} else if folderFound && folder != "" {
		folderID = &folder
	}
	uploaderID, role := filesUploader(principal)

	file, usage, err := h.deps.Drive.Upload(r.Context(), drive.UploadInput{
		AccountID:     principal.AccountID,
		RawFileName:   fileName,
		FolderID:      folderID,
		UploaderID:    uploaderID,
		UploaderRole:  role,
		ContentLength: r.ContentLength,
		Body:          r.Body,
	})
	if err != nil {
		h.writeError(w, r, driveAPIError(err))
		return
	}
	h.writeJSON(w, r, http.StatusOK, driveFileResponse{
		OK:    true,
		File:  driveFileViewOf(*file),
		Usage: driveUsageViewOf(usage),
	})
}

// DriveDownloadFile 是 GET /drive/files/{id}：属主或分享消息所在会话成员可下载。
func (h *FilesHandlers) DriveDownloadFile(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(r)
	if !ok {
		h.writeError(w, r, filesUnauthorized())
		return
	}
	if !h.requireDrive(w, r) {
		return
	}
	download, err := h.deps.Drive.Download(r.Context(), principal.AccountID, r.PathValue("id"))
	if err != nil {
		h.writeError(w, r, driveAPIError(err))
		return
	}
	h.filesWriteDownload(w, r, download.File.Name, download.File.MIME, download.Path, download.Size)
}

// DriveUpdateFile 是 PATCH /drive/files/{id}：{name?, folderId?（null=根）}。
func (h *FilesHandlers) DriveUpdateFile(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(r)
	if !ok {
		h.writeError(w, r, filesUnauthorized())
		return
	}
	if !h.requireDrive(w, r) {
		return
	}
	body, apiErr := h.filesDecodeJSONObject(w, r)
	if apiErr != nil {
		h.writeError(w, r, apiErr)
		return
	}
	name, nameSet, apiErr := filesStringField(body, "name")
	if apiErr != nil {
		h.writeError(w, r, apiErr)
		return
	}
	folderID, folderSet, apiErr := filesNullableStringField(body, "folderId")
	if apiErr != nil {
		h.writeError(w, r, apiErr)
		return
	}
	patch := drive.FilePatch{FolderIDSet: folderSet, FolderID: folderID}
	if nameSet {
		patch.Name = &name
	}
	file, err := h.deps.Drive.UpdateFile(r.Context(), principal.AccountID, r.PathValue("id"), patch)
	if err != nil {
		h.writeError(w, r, driveAPIError(err))
		return
	}
	h.writeJSON(w, r, http.StatusOK, driveFilePatchResponse{OK: true, File: driveFileViewOf(*file)})
}

// DriveDeleteFile 是 DELETE /drive/files/{id}：属主删除；已分享消息保留元信息。
func (h *FilesHandlers) DriveDeleteFile(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(r)
	if !ok {
		h.writeError(w, r, filesUnauthorized())
		return
	}
	if !h.requireDrive(w, r) {
		return
	}
	fileID := r.PathValue("id")
	if err := h.deps.Drive.DeleteFile(r.Context(), principal.AccountID, fileID); err != nil {
		h.writeError(w, r, driveAPIError(err))
		return
	}
	h.writeJSON(w, r, http.StatusOK, driveFileDeleteResponse{OK: true, ID: fileID})
}

// DriveImport 是 POST /drive/import：{sourceAttachmentId, folderId?} 把聊天附件复制进网盘。
func (h *FilesHandlers) DriveImport(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(r)
	if !ok {
		h.writeError(w, r, filesUnauthorized())
		return
	}
	if !h.requireDrive(w, r) {
		return
	}
	var body struct {
		SourceAttachmentID string  `json:"sourceAttachmentId"`
		FolderID           *string `json:"folderId"`
	}
	if apiErr := h.filesDecodeJSON(w, r, &body); apiErr != nil {
		h.writeError(w, r, apiErr)
		return
	}
	if strings.TrimSpace(body.SourceAttachmentID) == "" {
		h.writeError(w, r, filesInvalidRequest("sourceAttachmentId", "missing_field", "缺少 sourceAttachmentId"))
		return
	}
	uploaderID, role := filesUploader(principal)

	file, usage, err := h.deps.Drive.Import(r.Context(), drive.ImportInput{
		AccountID:          principal.AccountID,
		SourceAttachmentID: body.SourceAttachmentID,
		FolderID:           body.FolderID,
		UploaderID:         uploaderID,
		UploaderRole:       role,
	})
	if err != nil {
		h.writeError(w, r, driveAPIError(err))
		return
	}
	h.writeJSON(w, r, http.StatusOK, driveFileResponse{
		OK:    true,
		File:  driveFileViewOf(*file),
		Usage: driveUsageViewOf(usage),
	})
}
