package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// 本文件是服务端消息保留清理的持久层（schema v7，server retention proposal v0）：
//   - 仅从每会话最旧端删连续前缀（seq <= 边界），绝不产生中间空洞、不改 seq/last_seq；
//   - reply_to_* 指向被删区间的存活回复同事务置 NULL；message_attachments 由 FK 级联；
//   - chat 附件无剩余引用时置 deleted_at / 重算 ref_count（blob 由调用方提交后删）；
//   - 不读/不写任何客户端游标；idempotency_keys 未过期时不得越过，防窗口内 duplicate 被 casc 丢。
//   - 每次事务最多按 policy.BatchSize（硬上限 500）删一段；调用方循环到 no-op。
const (
	retentionMillisPerDay = int64(24 * 60 * 60 * 1000)
	retentionMaxBatchSize = 500
)

// RetentionPolicy 是清理边界参数（由 config.Retention 映射；0 表示该阈值关闭）。
type RetentionPolicy struct {
	MaxMessagesPerConversation int
	MaxAgeDays                 int
	BatchSize                  int
}

// RetentionTrimResult 是一次单事务清理的结果。
type RetentionTrimResult struct {
	ConversationID         string
	FloorBefore            int64
	FloorAfter             int64
	DeletedMessages        int64
	ReplyRefsCleared       int64
	ChatFilesMarkedDeleted int64
	// ChatFileIDs 是本次刚被标记 deleted_at 的 chat 文件 id（提交后由调用方删 blob）。
	ChatFileIDs []string
}

// ListRetentionConversationIDs 返回所有未删除会话 id（包括空闲会话；worker 必须扫到它们）。
func (r *Repo) ListRetentionConversationIDs(ctx context.Context) ([]string, error) {
	rows, err := r.db.queryContext(ctx,
		`SELECT id FROM conversations WHERE deleted_at IS NULL ORDER BY id`)
	if err != nil {
		return nil, fmt.Errorf("store: 列出 retention 会话: %w", err)
	}
	defer func() { _ = rows.Close() }()
	ids := make([]string, 0, 64)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("store: 读取 retention 会话 id: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: 遍历 retention 会话: %w", err)
	}
	return ids, nil
}

// TrimConversationForRetention 对单个会话执行一次有界清理事务（最多 policy.BatchSize 行）。
//
// 边界 = max(条数边界, 时间边界)，再被未过期 idempotency 的最小 seq 卡住：
//   - 条数：保留最新 M 条 → B_count=L-M（L-F>M 时）；
//   - 时间：第一个 at>=now-maxAgeDays 的 seq 为 firstFresh，B_age=firstFresh-1（无 fresh → L）；
//   - idempotency：存在 expires_at>now 的 key（其 seq 最小为 idemMin）时 B<=idemMin-1。
//
// 边界均只在 BEGIN IMMEDIATE 内按当前数据重算；B<=F 时不写。返回 DeletedMessages=0 表示该会话无更多可删。
func (r *Repo) TrimConversationForRetention(ctx context.Context, conversationID string, policy RetentionPolicy, nowMS int64) (RetentionTrimResult, error) {
	result := RetentionTrimResult{ConversationID: conversationID}
	if policy.MaxMessagesPerConversation < 0 {
		return result, fmt.Errorf("store: retention maxMessagesPerConversation 不能为负数: %d", policy.MaxMessagesPerConversation)
	}
	if policy.MaxAgeDays < 0 {
		return result, fmt.Errorf("store: retention maxAgeDays 不能为负数: %d", policy.MaxAgeDays)
	}
	if policy.BatchSize < 0 {
		return result, fmt.Errorf("store: retention batchSize 不能为负数: %d", policy.BatchSize)
	}
	batchSize := policy.BatchSize
	if batchSize == 0 {
		batchSize = retentionMaxBatchSize
	}
	if batchSize > retentionMaxBatchSize {
		batchSize = retentionMaxBatchSize
	}
	if policy.MaxMessagesPerConversation == 0 && policy.MaxAgeDays == 0 {
		return result, fmt.Errorf("store: retention 至少需要一个已启用阈值")
	}

	err := r.db.WithinTx(ctx, func(tx *Tx) error {
		var lastSeq, floorSeq int64
		err := tx.queryRowContext(ctx,
			`SELECT last_seq, messages_floor_seq FROM conversations WHERE id = ? AND deleted_at IS NULL`,
			conversationID).Scan(&lastSeq, &floorSeq)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("store: retention 会话 %q 不存在: %w", conversationID, ErrNotFound)
		}
		if err != nil {
			return fmt.Errorf("store: 读取 retention 会话 %q: %w", conversationID, err)
		}
		if floorSeq < 0 || floorSeq > lastSeq {
			return fmt.Errorf("store: retention 会话 %q 水位非法 floor=%d lastSeq=%d", conversationID, floorSeq, lastSeq)
		}
		result.FloorBefore = floorSeq
		result.FloorAfter = floorSeq
		boundary := floorSeq

		if policy.MaxMessagesPerConversation > 0 {
			candidate := lastSeq - int64(policy.MaxMessagesPerConversation)
			if candidate > boundary {
				boundary = candidate
			}
		}
		if policy.MaxAgeDays > 0 {
			cutoff := nowMS - int64(policy.MaxAgeDays)*retentionMillisPerDay
			var firstFresh sql.NullInt64
			if err := tx.queryRowContext(ctx,
				`SELECT MIN(seq) FROM messages WHERE conversation_id = ? AND at >= ?`,
				conversationID, cutoff).Scan(&firstFresh); err != nil {
				return fmt.Errorf("store: 计算 retention 时间边界 %q: %w", conversationID, err)
			}
			ageBoundary := lastSeq
			if firstFresh.Valid {
				ageBoundary = firstFresh.Int64 - 1
			}
			if ageBoundary > boundary {
				boundary = ageBoundary
			}
		}
		if boundary > lastSeq {
			boundary = lastSeq
		}
		// 幂等保护：未过期的 idempotency key 关联消息不能被前置删除，否则窗口内 duplicate
		// 重试会因 FK CASCADE 丢键而变成新消息（客户端可能重复发一条）。
		var idemMin sql.NullInt64
		if err := tx.queryRowContext(ctx,
			`SELECT MIN(seq) FROM idempotency_keys WHERE conversation_id = ? AND expires_at > ?`,
			conversationID, nowMS).Scan(&idemMin); err != nil {
			return fmt.Errorf("store: 查询 retention 幂等保护 %q: %w", conversationID, err)
		}
		if idemMin.Valid && boundary > idemMin.Int64-1 {
			boundary = idemMin.Int64 - 1
		}
		if boundary <= floorSeq {
			return nil
		}
		if boundary-floorSeq > int64(batchSize) {
			boundary = floorSeq + int64(batchSize)
		}

		var expected int64
		if err := tx.queryRowContext(ctx,
			`SELECT COUNT(*) FROM messages WHERE conversation_id = ? AND seq > ? AND seq <= ?`,
			conversationID, floorSeq, boundary).Scan(&expected); err != nil {
			return fmt.Errorf("store: 统计 retention 删除行 %q: %w", conversationID, err)
		}
		if expected != boundary-floorSeq {
			return fmt.Errorf("store: retention 会话 %q 的 seq 非连续（期望删 %d 行，实际 %d）",
				conversationID, boundary-floorSeq, expected)
		}

		// 1) 存活回复若指向被删区间：两个列一起置 NULL（同事务，满足 CHECK）。
		replyRes, err := tx.execContext(ctx,
			`UPDATE messages SET reply_to_message_id = NULL, reply_to_seq = NULL
			 WHERE conversation_id = ? AND seq > ? AND reply_to_seq IS NOT NULL AND reply_to_seq <= ?`,
			conversationID, boundary, boundary)
		if err != nil {
			return fmt.Errorf("store: 置空 retention 被删引用 %q: %w", conversationID, err)
		}
		replyCleared, err := replyRes.RowsAffected()
		if err != nil {
			return fmt.Errorf("store: 读取 retention 回复置空行数 %q: %w", conversationID, err)
		}

		// 2) 收集将失去的 chat 文件引用（权威是 message_attachments，不从 attachments_json 猜）。
		fileRows, err := tx.queryContext(ctx,
			`SELECT DISTINCT ma.file_id
			 FROM message_attachments ma
			 JOIN messages m ON m.message_id = ma.message_id
			 WHERE m.conversation_id = ? AND m.seq > ? AND m.seq <= ? AND ma.kind = 'chat'
			 ORDER BY ma.file_id`,
			conversationID, floorSeq, boundary)
		if err != nil {
			return fmt.Errorf("store: 收集 retention chat 文件 %q: %w", conversationID, err)
		}
		chatFileIDs := make([]string, 0, 8)
		for fileRows.Next() {
			var fileID string
			if err := fileRows.Scan(&fileID); err != nil {
				_ = fileRows.Close()
				return fmt.Errorf("store: 读取 retention chat 文件 %q: %w", conversationID, err)
			}
			chatFileIDs = append(chatFileIDs, fileID)
		}
		if err := fileRows.Err(); err != nil {
			_ = fileRows.Close()
			return fmt.Errorf("store: 遍历 retention chat 文件 %q: %w", conversationID, err)
		}
		_ = fileRows.Close()

		// 3) 删消息。message_attachments（message_id FK）与 idempotency_keys（conversation_id,seq FK）
		//    随 ON DELETE CASCADE 自动删；foreign_keys 连接级 PRAGMA 已由 DSN 打开。
		delRes, err := tx.execContext(ctx,
			`DELETE FROM messages WHERE conversation_id = ? AND seq > ? AND seq <= ?`,
			conversationID, floorSeq, boundary)
		if err != nil {
			return fmt.Errorf("store: retention 删除消息 %q: %w", conversationID, err)
		}
		deleted, err := delRes.RowsAffected()
		if err != nil {
			return fmt.Errorf("store: 读取 retention 删除行数 %q: %w", conversationID, err)
		}
		if deleted != expected {
			return fmt.Errorf("store: retention 删除行数 %q 不符，期望 %d 实际 %d（已回滚）", conversationID, expected, deleted)
		}

		// 4) 逐个 chat 文件按剩余引用数重算 ref_count；无剩余引用则同事务标记 deleted_at。
		for _, fileID := range chatFileIDs {
			var remaining int64
			if err := tx.queryRowContext(ctx,
				`SELECT COUNT(*) FROM message_attachments WHERE kind = 'chat' AND file_id = ?`,
				fileID).Scan(&remaining); err != nil {
				return fmt.Errorf("store: 统计 retention 文件引用 %q: %w", fileID, err)
			}
			var deletedAt sql.NullInt64
			err := tx.queryRowContext(ctx, `SELECT deleted_at FROM files WHERE id = ?`, fileID).Scan(&deletedAt)
			if errors.Is(err, sql.ErrNoRows) {
				// 引用行存在但 files 行缺失是坏数据；不让它静默隐藏，回滚并报错。
				return fmt.Errorf("store: retention chat 文件 %q 缺 files 行", fileID)
			}
			if err != nil {
				return fmt.Errorf("store: 读取 retention 文件 %q: %w", fileID, err)
			}
			if remaining == 0 {
				if !deletedAt.Valid {
					markRes, err := tx.execContext(ctx,
						`UPDATE files SET ref_count = 0, deleted_at = ?
						 WHERE id = ? AND deleted_at IS NULL AND storage_area = 'permanent'`,
						nowMS, fileID)
					if err != nil {
						return fmt.Errorf("store: 标记 retention 文件删除 %q: %w", fileID, err)
					}
					marked, err := markRes.RowsAffected()
					if err != nil {
						return fmt.Errorf("store: 读取 retention 文件标记行数 %q: %w", fileID, err)
					}
					if marked > 0 {
						result.ChatFilesMarkedDeleted++
						result.ChatFileIDs = append(result.ChatFileIDs, fileID)
					}
				} else if _, err := tx.execContext(ctx, `UPDATE files SET ref_count = 0 WHERE id = ?`, fileID); err != nil {
					return fmt.Errorf("store: 重置 retention 文件 ref_count %q: %w", fileID, err)
				}
			} else if _, err := tx.execContext(ctx, `UPDATE files SET ref_count = ? WHERE id = ?`, remaining, fileID); err != nil {
				return fmt.Errorf("store: 重算 retention 文件 ref_count %q: %w", fileID, err)
			}
		}

		// 5) 推进本会话的已清理上界（只增）。
		floorRes, err := tx.execContext(ctx,
			`UPDATE conversations SET messages_floor_seq = ? WHERE id = ? AND messages_floor_seq = ?`,
			boundary, conversationID, floorSeq)
		if err != nil {
			return fmt.Errorf("store: 更新 retention floor %q: %w", conversationID, err)
		}
		floorUpdated, err := floorRes.RowsAffected()
		if err != nil {
			return fmt.Errorf("store: 读取 retention floor 更新行数 %q: %w", conversationID, err)
		}
		if floorUpdated != 1 {
			return fmt.Errorf("store: retention floor 更新 %q 影响 %d 行（期望1）", conversationID, floorUpdated)
		}

		result.FloorAfter = boundary
		result.DeletedMessages = deleted
		result.ReplyRefsCleared = replyCleared
		return nil
	})
	if err != nil {
		// 回滚时 result 可能已累积中间量；清零，保持“失败无结果”。
		return RetentionTrimResult{ConversationID: conversationID}, err
	}
	return result, nil
}
