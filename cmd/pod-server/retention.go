// 本文件是服务端消息保留清理（retention）worker 与进程内指标状态（schema v7）。
//
// 不变量（任务 task-5 / 批准 v0）：
//   - 只按会话删最旧连续前缀；不改 seq/last_seq、不改 readSeq/rev，不读客户端状态、不推送；
//   - 默认 cleanup：1000 条 / 30 天 / 60 分钟 / 每批 ≤500；
//   - full：显式 opt-out（main 不启动本 worker）；
//   - 循环包含空闲会话；失败的会话只记录并继续，下轮重试（事务幂等）。
package main

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"pod-server-go/internal/config"
	"pod-server-go/internal/files"
	"pod-server-go/internal/store"
)

const retentionMaxBatchesPerConversation = 100

// retentionStats 是 /metrics 与日志的进程内计数快照（只读原子；重启归零）。
type retentionStats struct {
	mode                   string
	sweeps                 atomic.Int64
	sweepErrors            atomic.Int64
	messagesDeleted        atomic.Int64
	replyRefsCleared       atomic.Int64
	chatFilesMarkedDeleted atomic.Int64
	lastSuccessUnix        atomic.Int64
	lastDurationMS         atomic.Int64
	eligibleMessages       atomic.Int64
}

func newRetentionStats(mode string) *retentionStats {
	return &retentionStats{mode: mode}
}

type retentionSweepSummary struct {
	ConversationsScanned   int
	ConversationsTrimmed   int
	MessagesDeleted        int64
	ReplyRefsCleared       int64
	ChatFilesMarkedDeleted int64
	BlobsRemoved           int64
	BlobPurgeErrors        int64
	Errors                 int
}

type retentionRepo interface {
	ListRetentionConversationIDs(ctx context.Context) ([]string, error)
	TrimConversationForRetention(ctx context.Context, conversationID string, policy store.RetentionPolicy, nowMS int64) (store.RetentionTrimResult, error)
}

type retentionWorker struct {
	repo   retentionRepo
	files  *files.Service
	logger *slog.Logger
	policy store.RetentionPolicy
	now    func() time.Time
	stats  *retentionStats
	// maxBatchesPerConversation 是单次 sweep 单会话最多事务批数（防高写入下无限追赶）。
	maxBatchesPerConversation int
}

func newRetentionWorker(repo retentionRepo, filesService *files.Service, cfg config.Retention, logger *slog.Logger, stats *retentionStats) *retentionWorker {
	if logger == nil {
		logger = slog.Default()
	}
	return &retentionWorker{
		repo:                      repo,
		files:                     filesService,
		logger:                    logger,
		policy:                    store.RetentionPolicy{MaxMessagesPerConversation: cfg.MaxMessagesPerConversation, MaxAgeDays: cfg.MaxAgeDays, BatchSize: cfg.BatchSize},
		now:                       time.Now,
		stats:                     stats,
		maxBatchesPerConversation: retentionMaxBatchesPerConversation,
	}
}

// sweepOnce 执行一轮保留清理。返回的 summary 含可观测计数；只有“列会话失败”返回 error，
// 单会话/删 blob 失败累计在 summary.Errors/BlobPurgeErrors 中并继续其余会话。
func (w *retentionWorker) sweepOnce(ctx context.Context) (retentionSweepSummary, error) {
	var summary retentionSweepSummary
	started := time.Now()
	nowMS := w.now().UnixMilli()

	ids, err := w.repo.ListRetentionConversationIDs(ctx)
	if err != nil {
		if w.stats != nil {
			w.stats.sweepErrors.Add(1)
			w.stats.sweeps.Add(1)
			w.stats.lastDurationMS.Store(time.Since(started).Milliseconds())
		}
		return summary, err
	}
	for _, id := range ids {
		if ctx.Err() != nil {
			break
		}
		summary.ConversationsScanned++
		trimmed := false
		for batch := 0; batch < w.maxBatchesPerConversation; batch++ {
			result, err := w.repo.TrimConversationForRetention(ctx, id, w.policy, nowMS)
			if err != nil {
				if errors.Is(err, store.ErrNotFound) {
					break
				}
				summary.Errors++
				if w.stats != nil {
					w.stats.sweepErrors.Add(1)
				}
				w.logger.Warn("消息保留清理会话失败", "conversationId", id, "err", err)
				break
			}
			if result.DeletedMessages == 0 {
				break
			}
			trimmed = true
			summary.MessagesDeleted += result.DeletedMessages
			summary.ReplyRefsCleared += result.ReplyRefsCleared
			summary.ChatFilesMarkedDeleted += result.ChatFilesMarkedDeleted
			for _, fileID := range result.ChatFileIDs {
				if w.files == nil {
					continue
				}
				if purgeErr := w.files.PurgeDeletedBlob(ctx, fileID); purgeErr != nil {
					summary.BlobPurgeErrors++
					w.logger.Warn("消息保留清理附件 blob 失败（留待对账）", "fileId", fileID, "err", purgeErr)
				} else {
					summary.BlobsRemoved++
				}
			}
		}
		if trimmed {
			summary.ConversationsTrimmed++
		}
	}

	duration := time.Since(started)
	if w.stats != nil {
		w.stats.sweeps.Add(1)
		w.stats.messagesDeleted.Add(summary.MessagesDeleted)
		w.stats.replyRefsCleared.Add(summary.ReplyRefsCleared)
		w.stats.chatFilesMarkedDeleted.Add(summary.ChatFilesMarkedDeleted)
		w.stats.lastDurationMS.Store(duration.Milliseconds())
		w.stats.eligibleMessages.Store(summary.MessagesDeleted)
		if summary.Errors == 0 && ctx.Err() == nil {
			w.stats.lastSuccessUnix.Store(w.now().Unix())
		}
	}
	return summary, nil
}

// runRetentionLoop 是 main 在独立 goroutine 中启动的清理循环（启动后立即扫一轮，之后每 interval）。
func runRetentionLoop(ctx context.Context, worker *retentionWorker, interval time.Duration, logger *slog.Logger) {
	if worker == nil {
		return
	}
	if logger == nil {
		logger = slog.Default()
	}
	if interval <= 0 {
		interval = time.Hour
	}
	sweep := func() {
		summary, err := worker.sweepOnce(ctx)
		if err != nil {
			logger.Warn("消息保留清理扫描失败", "err", err)
			return
		}
		if summary.MessagesDeleted > 0 || summary.Errors > 0 || summary.BlobPurgeErrors > 0 {
			logger.Info("消息保留清理完成",
				"conversations_scanned", summary.ConversationsScanned,
				"conversations_trimmed", summary.ConversationsTrimmed,
				"messages_deleted", summary.MessagesDeleted,
				"reply_refs_cleared", summary.ReplyRefsCleared,
				"chat_files_marked_deleted", summary.ChatFilesMarkedDeleted,
				"blobs_removed", summary.BlobsRemoved,
				"blob_purge_errors", summary.BlobPurgeErrors,
				"errors", summary.Errors)
		}
	}
	sweep()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			logger.Debug("消息保留清理循环退出")
			return
		case <-ticker.C:
			sweep()
		}
	}
}
