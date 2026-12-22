package api

import (
	"net/http"

	"pod-server-go/internal/files"
)

// 本文件是附件配额治理的「一键清理服务器附件」HTTP 层（attachment-cleanup-contract v0 §2/§5）：
//   - GET /attachments/cleanup-preview → 7 天分桶 + 实时 usage（含 pending；buckets 只算 eligible）；
//   - POST /attachments/cleanup {scope} → 只标 files.deleted_at + 提交后删 blob，返回 removed/usage。
//
// 两路由都是 app-only：router.go 在 authMiddleware 内再单独套 appOnly（FilesHandlers.Routes 的其它
// 上传/下载路由仍是 auth-only）；handler 再检查一次 principal.Role 作为防呆兜底。

// 清理路由 pattern（router.go 用这两个常量套 appOnly；Routes() 同时返回它们）。
const (
	filesRouteCleanupPreview = "GET /attachments/cleanup-preview"
	filesRouteCleanup        = "POST /attachments/cleanup"
)

// filesCleanupBucketView 是协议 AttachmentCleanupBucket（camelCase wire）。
type filesCleanupBucketView struct {
	Scope     string `json:"scope"`
	FileCount int64  `json:"fileCount"`
	Bytes     int64  `json:"bytes"`
}

// filesCleanupPreviewResponse 是 GET /attachments/cleanup-preview 的 200 响应。
type filesCleanupPreviewResponse struct {
	OK       bool                     `json:"ok"`
	CutoffAt int64                    `json:"cutoffAt"`
	Buckets  []filesCleanupBucketView `json:"buckets"`
	Usage    filesUsageView           `json:"usage"`
}

// filesCleanupRequest 是 POST /attachments/cleanup 的 JSON 请求体（scope 严格枚举）。
type filesCleanupRequest struct {
	Scope string `json:"scope"`
}

// filesCleanupResponse 是 POST /attachments/cleanup 的 200 响应。
type filesCleanupResponse struct {
	OK           bool           `json:"ok"`
	Scope        string         `json:"scope"`
	RemovedFiles int64          `json:"removedFiles"`
	RemovedBytes int64          `json:"removedBytes"`
	Usage        filesUsageView `json:"usage"`
}

// requireCleanupApp 是 cleanup 两路由的 handler 级 app-only 兜底（router.go 已套 appOnly 中间件）。
func (h *FilesHandlers) requireCleanupApp(w http.ResponseWriter, r *http.Request, principal FilesPrincipal) bool {
	if principal.Role != "app" {
		h.writeError(w, r, NewError("forbidden_role", "仅 app 角色可调用附件清理"))
		return false
	}
	return true
}

// AttachmentCleanupPreview 是 GET /attachments/cleanup-preview：返回 7 天分桶（按 files.created_at）
// 与账号实时 usage（deleted_at IS NULL，含 pending；因此 usage 可大于 all bucket）。
func (h *FilesHandlers) AttachmentCleanupPreview(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(r)
	if !ok {
		h.writeError(w, r, filesUnauthorized())
		return
	}
	if !h.requireCleanupApp(w, r, principal) {
		return
	}
	if !h.requireFiles(w, r) {
		return
	}
	preview, err := h.deps.Files.CleanupPreview(r.Context(), principal.AccountID)
	if err != nil {
		h.writeError(w, r, filesAPIError(err))
		return
	}
	buckets := make([]filesCleanupBucketView, 0, len(preview.Buckets))
	for _, bucket := range preview.Buckets {
		buckets = append(buckets, filesCleanupBucketView{
			Scope: bucket.Scope, FileCount: bucket.FileCount, Bytes: bucket.Bytes,
		})
	}
	h.writeJSON(w, r, http.StatusOK, filesCleanupPreviewResponse{
		OK: true, CutoffAt: preview.CutoffAt, Buckets: buckets, Usage: filesUsageViewOf(preview.Usage),
	})
}

// AttachmentCleanup 是 POST /attachments/cleanup {scope}：按当下 server 时间重新选 eligible 行，
// 事务内只标 deleted_at，提交后删 blob；成功返回 removedFiles/removedBytes/最新 usage。
func (h *FilesHandlers) AttachmentCleanup(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(r)
	if !ok {
		h.writeError(w, r, filesUnauthorized())
		return
	}
	if !h.requireCleanupApp(w, r, principal) {
		return
	}
	if !h.requireFiles(w, r) {
		return
	}
	var body filesCleanupRequest
	if apiErr := h.filesDecodeJSON(w, r, &body); apiErr != nil {
		h.writeError(w, r, apiErr)
		return
	}
	if !files.ValidCleanupScope(body.Scope) {
		h.writeError(w, r, filesInvalidRequest("scope", files.ReasonInvalidScope, "清理范围不合法"))
		return
	}
	result, err := h.deps.Files.Cleanup(r.Context(), principal.AccountID, body.Scope)
	if err != nil {
		h.writeError(w, r, filesAPIError(err))
		return
	}
	h.writeJSON(w, r, http.StatusOK, filesCleanupResponse{
		OK: true, Scope: result.Scope, RemovedFiles: result.RemovedFiles, RemovedBytes: result.RemovedBytes,
		Usage: filesUsageViewOf(result.Usage),
	})
}
