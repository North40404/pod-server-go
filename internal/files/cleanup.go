package files

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// 本文件是「一键清理服务器附件」的域服务（attachment-cleanup-contract v0）：
//   - 只清当前账号的已发送附件（attached = storage_area='permanent' 且 deleted_at IS NULL）；
//   - preview 按 files.created_at 相对 serverNow-7d 切三桶，usage 始终是账号全量存活用量
//     （含 pending；因此 usage 可大于 all bucket，这是契约澄清 §7 的口径）；
//   - cleanup 在一个 BEGIN IMMEDIATE 事务内按当下 server 时间重新选行、只把 files.deleted_at
//     置为 now、重算 usage，提交后删 blob；绝不改 message_attachments/messages.attachments_json/
//     messages/ref_count，也不把任何 message/ref_count 条件放进 eligibility。

// 清理 scope（POST /attachments/cleanup 的严格字符串枚举）与时间窗口。
const (
	// CleanupScopeOlderThan7d 清理 created_at < cutoffAt 的 eligible 附件。
	CleanupScopeOlderThan7d = "older_than_7d"
	// CleanupScopeWithin7d 清理 created_at >= cutoffAt 的 eligible 附件。
	CleanupScopeWithin7d = "within_7d"
	// CleanupScopeAll 清理全部 eligible 附件（older ∪ within）。
	CleanupScopeAll = "all"
	// CleanupWindow 是 preview/cleanup 的 7 天边界（cutoffAt = serverNowMs - CleanupWindow）。
	CleanupWindow = 7 * 24 * time.Hour
)

// CleanupBucket 是 preview 的一个固定分桶（协议 AttachmentCleanupBucket）。
type CleanupBucket struct {
	// Scope 是 older_than_7d | within_7d | all。
	Scope string
	// FileCount 是该桶内 eligible（attached 且存活）的文件数。
	FileCount int64
	// Bytes 是该桶内 eligible 文件 size 之和。
	Bytes int64
}

// CleanupPreview 是 GET /attachments/cleanup-preview 的域结果。
type CleanupPreview struct {
	// CutoffAt 是本次 preview 的 serverNowMs - 7d（UTC 毫秒）。
	CutoffAt int64
	// Buckets 固定顺序：older_than_7d、within_7d、all。
	Buckets []CleanupBucket
	// Usage 是当前账号全部存活附件用量（pending+attached；含 pending，不等于 buckets 之和）。
	Usage Usage
}

// CleanupResult 是 POST /attachments/cleanup 的域结果。
type CleanupResult struct {
	// Scope 是本次请求的 scope 原值。
	Scope string
	// RemovedFiles 是本次事务实际标记 deleted_at 的 files 行数。
	RemovedFiles int64
	// RemovedBytes 是本次事务实际标记 deleted_at 的 files.size 之和。
	RemovedBytes int64
	// Usage 是提交后的账号存活附件用量（pending+attached）。
	Usage Usage
}

// CleanupStats 是 store 为 preview 提供的单语句聚合读数（含全部存活 usage）。
// Older/Within 是 eligible（owner+permanent+deleted_at IS NULL）按 created_at 的切分；
// UsageUsedBytes/UsageFileCount 走 deleted_at IS NULL（含 buffer pending）。
type CleanupStats struct {
	OlderFileCount  int64
	OlderBytes      int64
	WithinFileCount int64
	WithinBytes     int64
	UsageUsedBytes  int64
	UsageFileCount  int64
}

// ValidCleanupScope 判断 cleanup scope 是否精确等于三个冻结字符串之一（不接受空白/大小写变体）。
func ValidCleanupScope(scope string) bool {
	switch scope {
	case CleanupScopeOlderThan7d, CleanupScopeWithin7d, CleanupScopeAll:
		return true
	default:
		return false
	}
}

// CleanupCutoffAt 返回 serverNowMs 对应的 7 天 cutoffAt（UTC 毫秒）。
func CleanupCutoffAt(serverNowMs int64) int64 {
	return serverNowMs - CleanupWindow.Milliseconds()
}

// CleanupPreview 返回当前账号 eligible 附件的 7 天分桶与实时 usage（含 pending）。
func (s *Service) CleanupPreview(ctx context.Context, ownerAccountID string) (*CleanupPreview, error) {
	owner := strings.TrimSpace(ownerAccountID)
	if owner == "" {
		return nil, &InvalidRequestError{Field: "Authorization", Reason: ReasonMissingOwner}
	}
	nowMS := s.now().UnixMilli()
	cutoffAt := CleanupCutoffAt(nowMS)
	stats, err := s.repo.CleanupStats(ctx, owner, cutoffAt)
	if err != nil {
		return nil, fmt.Errorf("files: 读取附件清理预览: %w", err)
	}
	buckets := []CleanupBucket{
		{Scope: CleanupScopeOlderThan7d, FileCount: stats.OlderFileCount, Bytes: stats.OlderBytes},
		{Scope: CleanupScopeWithin7d, FileCount: stats.WithinFileCount, Bytes: stats.WithinBytes},
		{Scope: CleanupScopeAll, FileCount: stats.OlderFileCount + stats.WithinFileCount,
			Bytes: stats.OlderBytes + stats.WithinBytes},
	}
	usage := Usage{UsedBytes: stats.UsageUsedBytes, QuotaBytes: s.cfg.QuotaBytes, FileCount: stats.UsageFileCount}
	return &CleanupPreview{CutoffAt: cutoffAt, Buckets: buckets, Usage: usage}, nil
}

// Cleanup 按当下 server 时间重新计算 scope 对应 eligible 集合并清理。
// 事务内：SELECT eligible 行 → 逐行只标 deleted_at=nowMS → 重算 usage → 提交；
// 提交成功后再删 blob（失败只记日志，行已标删不占 quota，留待既有对账/孤儿回收）。
func (s *Service) Cleanup(ctx context.Context, ownerAccountID, scope string) (*CleanupResult, error) {
	owner := strings.TrimSpace(ownerAccountID)
	if owner == "" {
		return nil, &InvalidRequestError{Field: "Authorization", Reason: ReasonMissingOwner}
	}
	if !ValidCleanupScope(scope) {
		return nil, &InvalidRequestError{Field: "scope", Reason: ReasonInvalidScope}
	}

	nowMS := s.now().UnixMilli()
	cutoffAt := CleanupCutoffAt(nowMS)
	result := &CleanupResult{Scope: scope}
	var candidates []*Attachment

	err := s.repo.WithinTx(ctx, func(tx Tx) error {
		// 事务以 BEGIN IMMEDIATE 开始：SELECT 与后续 MarkDeleted 在同一写事务内；并发 cleanup 串行，
		// 后者只看到前者提交后的 deleted_at，不会重复计数/重复扣 bytes。
		listed, listErr := tx.ListCleanupCandidates(ctx, owner, scope, cutoffAt)
		if listErr != nil {
			return fmt.Errorf("files: 选出待清理附件: %w", listErr)
		}
		candidates = listed
		var removedBytes int64
		for _, attachment := range listed {
			if markErr := tx.MarkDeleted(ctx, attachment.ID, nowMS); markErr != nil {
				return fmt.Errorf("files: 标记清理附件 %q: %w", attachment.ID, markErr)
			}
			removedBytes += attachment.Size
		}
		txUsage, usageErr := tx.AccountUsage(ctx, owner)
		if usageErr != nil {
			return fmt.Errorf("files: 清理后读取附件用量: %w", usageErr)
		}
		txUsage.QuotaBytes = s.cfg.QuotaBytes
		result.RemovedFiles = int64(len(listed))
		result.RemovedBytes = removedBytes
		result.Usage = txUsage
		return nil
	})
	if err != nil {
		return nil, err
	}

	// 已提交：行已 deleted_at（不再计 usage）。blob 删除失败不是业务失败，只记日志供对账回收。
	for _, attachment := range candidates {
		if removeErr := removeFile(s.dirs.attachmentPath(attachment.ID)); removeErr != nil {
			s.log.Warn("清理附件后删除 blob 失败（留待既有对账/孤儿回收）", "file_id", attachment.ID, "err", removeErr)
		}
	}
	return result, nil
}
