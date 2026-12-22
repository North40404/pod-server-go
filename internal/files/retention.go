package files

import (
	"context"
	"fmt"
)

// PurgeDeletedBlob 删除一个已标记 deleted_at 的聊天附件 blob（server retention 清理提交后调用）。
// 只对已标记删除的行操作，避免把仍存活的 attachment blob 误删；文件不存在视为成功（幂等）。
func (s *Service) PurgeDeletedBlob(ctx context.Context, fileID string) error {
	if !ValidID(fileID) {
		return fmt.Errorf("files: 非法附件 id %q", fileID)
	}
	attachment, err := s.repo.LoadAttachment(ctx, fileID)
	if err != nil {
		return fmt.Errorf("files: 读取待清理附件 %s: %w", fileID, err)
	}
	if attachment == nil || attachment.DeletedAt == nil {
		return nil
	}
	if err := removeFile(s.dirs.attachmentPath(fileID)); err != nil {
		return fmt.Errorf("files: 删除已标记附件 blob %s: %w", fileID, err)
	}
	return nil
}
