// 本文件是聊天附件的清扫与对账（S5 §3.5、S2 §7.2/§7.3）：
//
//	Sweep      pending TTL 到期标记删除 + 删 blob；buffer/*.part 超 1h 的中断上传
//	Reconcile  files/ 目录与 files 表双向对账：无行孤儿 blob（超 7 天）删；
//	           行在 blob 丢（行创建超 1h）自愈标记删除；默认只报告（DryRun）
//
// 配额随 deleted_at 标记自然回落（SUM 口径 deleted_at IS NULL），不需要额外减法。
package files

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// 清扫/对账常量（S5 §3.5）。
const (
	// DefaultSweepBatch 是单次扫描/单事务的最大行数（S5 §3.5：每批 ≤1000 行）。
	DefaultSweepBatch = 1000
	// StalePartTTL 是 buffer/*.part 中断上传的保留时长（超过即删，S5 §3.5）。
	StalePartTTL = time.Hour
	// OrphanBlobGrace 是无行孤儿 blob 的宽限期（S5 §3.5：mtime 超 7 天才删）。
	OrphanBlobGrace = 7 * 24 * time.Hour
	// GhostRowGrace 是「行在 blob 丢」的自愈宽限期（行创建 1h 内视为上传/rename 竞态，不动）。
	GhostRowGrace = time.Hour
	// reconcileReportLimit 是报告里孤儿/幽灵 id 列表的上限（防止异常目录把响应撑爆）。
	reconcileReportLimit = 10000
)

// SweepResult 是一次清扫的统计。
type SweepResult struct {
	// ExpiredAttachments 是本次标记删除的 pending 到期附件数。
	ExpiredAttachments int
	// RemovedPartFiles 是本次删除的中断上传 .part 文件数。
	RemovedPartFiles int
}

// Sweep 执行一次清扫（S5 §3.5）；启动时与定时器（默认 10 min）各调用一次。
// 单实例锁由 main 保证，Sweep 自身不加锁。
func (s *Service) Sweep(ctx context.Context) (SweepResult, error) {
	var result SweepResult
	nowMS := s.now().UnixMilli()

	// ① pending TTL 到期：事务标记 deleted_at → 提交 → 删 blob。
	//    每批 ≤DefaultSweepBatch；标记可重入，blob 删失败留待对账兜底。
	for round := 0; round < 10; round++ {
		batch, err := s.repo.ExpiredPending(ctx, nowMS, DefaultSweepBatch)
		if err != nil {
			return result, fmt.Errorf("files: 查询 pending 到期附件: %w", err)
		}
		if len(batch) == 0 {
			break
		}
		for _, attachment := range batch {
			fileID := attachment.ID
			deleted := false
			err := s.repo.WithinTx(ctx, func(tx Tx) error {
				// 事务内复查当前行（BEGIN IMMEDIATE）：ExpiredPending 的 SELECT 与本事务之间，
				// 附件可能已被消息绑定成 permanent（或已删/不再过期），此时不能被清扫误删。
				current, getErr := tx.GetAttachment(ctx, fileID)
				if getErr != nil {
					return getErr
				}
				if current == nil || current.DeletedAt != nil || current.Status != StatusPending ||
					current.ExpiresAt == nil || *current.ExpiresAt > nowMS {
					return nil
				}
				if err := tx.MarkDeleted(ctx, fileID, nowMS); err != nil {
					return err
				}
				deleted = true
				return nil
			})
			if err != nil {
				return result, fmt.Errorf("files: 标记过期附件 %s: %w", fileID, err)
			}
			if !deleted {
				continue
			}
			if removeErr := removeFile(s.dirs.attachmentPath(fileID)); removeErr != nil {
				s.log.Warn("清理过期附件 blob 失败（留待对账回收）", "file_id", fileID, "err", removeErr)
			}
			result.ExpiredAttachments++
		}
		if len(batch) < DefaultSweepBatch {
			break
		}
	}

	// ② buffer/*.part 中超过 1h 的中断上传：没有元数据行，直接 unlink。
	removedParts, err := s.removeStaleParts()
	if err != nil {
		return result, err
	}
	result.RemovedPartFiles = removedParts
	return result, nil
}

// removeStaleParts 删除 buffer/ 下超时的 .part 文件（S5 §3.5 ②）。
func (s *Service) removeStaleParts() (int, error) {
	now := s.now()
	entries, err := os.ReadDir(s.dirs.bufferDir)
	if err != nil {
		return 0, fmt.Errorf("files: 扫描 buffer 目录: %w", err)
	}
	removed := 0
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), partSuffix) {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		if now.Sub(info.ModTime()) < StalePartTTL {
			continue
		}
		if removeErr := removeFile(filepath.Join(s.dirs.bufferDir, entry.Name())); removeErr != nil {
			s.log.Warn("清理中断上传临时文件失败", "file", entry.Name(), "err", removeErr)
			continue
		}
		removed++
	}
	return removed, nil
}

// ReconcileOptions 是对账选项。
type ReconcileOptions struct {
	// DryRun 为 true 时只报告不删除（doctor --gc-dry-run 语义，S5 §3.5）。
	DryRun bool
	// OrphanGrace 是无行 blob 的宽限期；≤0 用 OrphanBlobGrace（7 天）。
	OrphanGrace time.Duration
	// GhostGrace 是「行在 blob 丢」的自愈宽限期；≤0 用 GhostRowGrace（1 小时）。
	GhostGrace time.Duration
}

// ReconcileReport 是一次对账的结果（id 列表有上限，接口按异常规模截断）。
type ReconcileReport struct {
	// DryRun 表示本次是否只报告。
	DryRun bool
	// LiveRows 是 files 表存活行数。
	LiveRows int
	// PresentBlobs 是行与 blob 都在的数量。
	PresentBlobs int
	// OrphanBlobs 是 files/ 下无对应行的 blob（超过宽限期的才列入）。
	OrphanBlobs []string
	// MissingBlobs 是行在但 blob 丢失（超过宽限期、将自愈删除的行）。
	MissingBlobs []string
	// DeletedBlobs 是本次实际删除的孤儿 blob 数。
	DeletedBlobs int
	// DeletedRows 是本次实际自愈标记删除的行数。
	DeletedRows int
}

// Reconcile 执行一次 files 表 ↔ files/ 字节树对账（S5 §3.5 ③、S2 §7.3）。
// 默认 DryRun 只报告；--fix 时才删孤儿 blob、自愈标记幽灵行。
func (s *Service) Reconcile(ctx context.Context, options ReconcileOptions) (ReconcileReport, error) {
	if options.OrphanGrace <= 0 {
		options.OrphanGrace = OrphanBlobGrace
	}
	if options.GhostGrace <= 0 {
		options.GhostGrace = GhostRowGrace
	}
	now := s.now()
	nowMS := now.UnixMilli()
	report := ReconcileReport{DryRun: options.DryRun}

	// ① 读全部存活行（按 id 升序分页；对账是低频维护动作，允许一次全量）。
	rows := make(map[string]*Attachment, 1024)
	afterID := ""
	for {
		batch, err := s.repo.LiveAttachments(ctx, afterID, DefaultSweepBatch)
		if err != nil {
			return report, fmt.Errorf("files: 对账读取附件行: %w", err)
		}
		if len(batch) == 0 {
			break
		}
		for _, attachment := range batch {
			rows[attachment.ID] = attachment
			afterID = attachment.ID
		}
		if len(batch) < DefaultSweepBatch {
			break
		}
	}
	report.LiveRows = len(rows)

	// ② files/ 侧：无行 blob（超过宽限期才删，避免误删 rename 中的新文件）。
	entries, err := os.ReadDir(s.dirs.filesDir)
	if err != nil {
		return report, fmt.Errorf("files: 扫描附件目录: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !ValidID(name) {
			// 非本包命名规则的文件不碰（交给运维人工确认）。
			continue
		}
		if _, ok := rows[name]; ok {
			continue
		}
		info, infoErr := entry.Info()
		if infoErr != nil {
			return report, fmt.Errorf("files: 读取孤儿 blob 信息: %w", infoErr)
		}
		if now.Sub(info.ModTime()) < options.OrphanGrace {
			continue
		}
		report.OrphanBlobs = appendBounded(report.OrphanBlobs, name)
		if options.DryRun {
			continue
		}
		if removeErr := removeFile(filepath.Join(s.dirs.filesDir, name)); removeErr != nil {
			return report, fmt.Errorf("files: 删除孤儿 blob %s: %w", name, removeErr)
		}
		report.DeletedBlobs++
	}

	// ③ DB 侧：行在、blob 丢（超过宽限期自愈标记删除；下载路径也会自愈）。
	missing := make([]string, 0, 8)
	for fileID, attachment := range rows {
		blobPath := s.dirs.attachmentPath(fileID)
		if _, statErr := os.Stat(blobPath); statErr == nil {
			report.PresentBlobs++
			continue
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return report, fmt.Errorf("files: 检查附件 blob %s: %w", fileID, statErr)
		}
		if nowMS-attachment.CreatedAt < options.GhostGrace.Milliseconds() {
			continue
		}
		missing = append(missing, fileID)
	}
	sort.Strings(missing)
	for _, fileID := range missing {
		report.MissingBlobs = appendBounded(report.MissingBlobs, fileID)
		if options.DryRun {
			continue
		}
		err := s.repo.WithinTx(ctx, func(tx Tx) error {
			return tx.MarkDeleted(ctx, fileID, nowMS)
		})
		if err != nil {
			return report, fmt.Errorf("files: 自愈标记删除 %s: %w", fileID, err)
		}
		report.DeletedRows++
	}
	return report, nil
}

// appendBounded 把 value 追加到 list，超过报告上限后忽略（保持报告有界）。
func appendBounded(list []string, value string) []string {
	if len(list) >= reconcileReportLimit {
		return list
	}
	return append(list, value)
}

// PurgeAccountResult 是账号注销字节清理的统计。
type PurgeAccountResult struct {
	// Attachments 是该账号存活附件行数。
	Attachments int
	// RemovedBlobs 是成功删除的字节数。
	RemovedBlobs int
}

// PurgeAccount 是账号注销的附件字节清理（S5 §4.3）：把该账号全部存活附件标记删除并删 blob。
// 元数据行最终由 accounts 外键级联删除（S2）；本方法只负责「先标记行 → 提交 → 删字节」。
// 失败/中断留下的孤儿 blob 由 Reconcile 兜底，不影响注销事务本身。
func (s *Service) PurgeAccount(ctx context.Context, accountID string) (PurgeAccountResult, error) {
	owner := strings.TrimSpace(accountID)
	if owner == "" {
		return PurgeAccountResult{}, &InvalidRequestError{Field: "Authorization", Reason: ReasonMissingOwner}
	}

	// ① 分页收集该账号全部存活附件（按 id 升序，避免 OFFSET 抖动）。
	rows := make([]*Attachment, 0, 8)
	afterID := ""
	for {
		batch, err := s.repo.LiveAttachments(ctx, afterID, DefaultSweepBatch)
		if err != nil {
			return PurgeAccountResult{}, fmt.Errorf("files: 注销收集附件行: %w", err)
		}
		if len(batch) == 0 {
			break
		}
		for _, attachment := range batch {
			afterID = attachment.ID
			if attachment.OwnerAccountID == owner {
				rows = append(rows, attachment)
			}
		}
		if len(batch) < DefaultSweepBatch {
			break
		}
	}
	result := PurgeAccountResult{Attachments: len(rows)}

	// ② 分批标记删除（每批一个短事务）→ 提交后删字节。
	nowMS := s.now().UnixMilli()
	for start := 0; start < len(rows); start += DefaultSweepBatch {
		end := start + DefaultSweepBatch
		if end > len(rows) {
			end = len(rows)
		}
		chunk := rows[start:end]
		err := s.repo.WithinTx(ctx, func(tx Tx) error {
			for _, attachment := range chunk {
				if markErr := tx.MarkDeleted(ctx, attachment.ID, nowMS); markErr != nil {
					return markErr
				}
			}
			return nil
		})
		if err != nil {
			return result, fmt.Errorf("files: 注销标记附件删除: %w", err)
		}
		for _, attachment := range chunk {
			if removeErr := removeFile(s.dirs.attachmentPath(attachment.ID)); removeErr != nil {
				s.log.Warn("注销删除附件 blob 失败（留待对账回收）", "file_id", attachment.ID, "err", removeErr)
				continue
			}
			result.RemovedBlobs++
		}
	}
	return result, nil
}
