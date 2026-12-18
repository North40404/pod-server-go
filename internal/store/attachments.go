package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"pod-server-go/internal/domain"
)

// 本文件是消息附件引用校验所需的文件元信息只读查询（草案 §9.2）：
//   - GetChatAttachment 读 files（聊天附件，含 pending/attached 状态与 TTL）；
//   - GetDriveAttachment 读 drive_files（网盘分享只引用，不复制字节）。
//
// 写入侧（pending→attached、message_attachments 引用行）在 AppendMessage 的事务内完成。
// 不存在按 domain 端口约定返回 domain.ErrNotFound（domain 映射 400 invalid_attachments）。

// GetChatAttachment 读取聊天附件元信息；不存在或已逻辑删除返回 ErrNotFound。
func (r *Repo) GetChatAttachment(ctx context.Context, fileID string) (domain.StoredFile, error) {
	var (
		file       domain.StoredFile
		durationMs sql.NullInt64
		expiresAt  sql.NullInt64
	)
	err := r.db.queryRowContext(ctx, `
SELECT id, owner_account_id, name, size, mime, duration_ms, storage_area, expires_at
FROM files
WHERE id = ? AND deleted_at IS NULL`, fileID).
		Scan(&file.ID, &file.OwnerAccountID, &file.Name, &file.Size, &file.Mime, &durationMs,
			&file.StorageArea, &expiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.StoredFile{}, notFound(fmt.Errorf("store: 聊天附件 %q 不存在", fileID))
	}
	if err != nil {
		return domain.StoredFile{}, fmt.Errorf("store: 查询聊天附件 %q: %w", fileID, err)
	}
	file.DurationMs = nullInt64Ptr(durationMs)
	file.ExpiresAt = nullInt64Ptr(expiresAt)
	return file, nil
}

// GetDriveAttachment 读取网盘文件元信息；不存在返回 ErrNotFound。
func (r *Repo) GetDriveAttachment(ctx context.Context, fileID string) (domain.StoredFile, error) {
	var file domain.StoredFile
	err := r.db.queryRowContext(ctx, `
SELECT id, account_id, name, size, mime
FROM drive_files
WHERE id = ?`, fileID).
		Scan(&file.ID, &file.OwnerAccountID, &file.Name, &file.Size, &file.Mime)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.StoredFile{}, notFound(fmt.Errorf("store: 网盘文件 %q 不存在", fileID))
	}
	if err != nil {
		return domain.StoredFile{}, fmt.Errorf("store: 查询网盘文件 %q: %w", fileID, err)
	}
	return file, nil
}
