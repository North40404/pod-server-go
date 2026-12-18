// 本文件是网盘域的账号注销字节清理（S5 §4.3）：账号注销时网盘行由 accounts 外键级联删除，
// 本文件负责在提交后删除 drive/<accountId>/ 下的字节（失败留待对账/人工回收）。
package drive

import (
	"context"
	"fmt"
)

// PurgeAccountResult 是账号注销网盘字节清理的统计。
type PurgeAccountResult struct {
	// Files 是该账号网盘文件行数。
	Files int
	// RemovedBlobs 是成功删除的字节数。
	RemovedBlobs int
}

// PurgeAccount 是账号注销的网盘字节清理（S5 §4.3）：
// 先收集该账号全部文件行 → 事务内批量删行（子文件夹由账号级联删除）→ 提交 → 批量删字节。
// 由账号注销事务的调用方在提交后调用（S4/S5 装配点）；崩溃残留的孤儿 blob 由运维对账回收。
func (s *Service) PurgeAccount(ctx context.Context, accountID string) (PurgeAccountResult, error) {
	account, err := s.accountName(accountID)
	if err != nil {
		return PurgeAccountResult{}, err
	}
	rows, err := s.repo.AccountFiles(ctx, account)
	if err != nil {
		return PurgeAccountResult{}, fmt.Errorf("drive: 注销收集网盘文件行: %w", err)
	}
	result := PurgeAccountResult{Files: len(rows)}
	if len(rows) == 0 {
		s.dirs.pruneEmptyAccountDir(account)
		return result, nil
	}

	fileIDs := make([]string, 0, len(rows))
	for _, file := range rows {
		fileIDs = append(fileIDs, file.ID)
	}
	err = s.repo.WithinTx(ctx, func(tx Tx) error {
		if _, deleteErr := tx.DeleteFilesByIDs(ctx, account, fileIDs); deleteErr != nil {
			return deleteErr
		}
		return nil
	})
	if err != nil {
		return result, fmt.Errorf("drive: 注销删除网盘文件行: %w", err)
	}

	// 提交后删字节（失败留待对账；账号目录最后尽力清理，S5 §4.3）。
	for _, file := range rows {
		if removeErr := removeFile(s.dirs.filePath(account, file.ID)); removeErr != nil {
			s.log.Warn("注销删除网盘文件字节失败（留待对账回收）", "file_id", file.ID, "err", removeErr)
			continue
		}
		result.RemovedBlobs++
	}
	s.dirs.pruneEmptyAccountDir(account)
	return result, nil
}
