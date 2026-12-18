package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"pod-server-go/internal/domain"
)

// 本文件是每设备已读游标（S2 §6.3 / 草案 §4.6）：
//   - SetReadCursor：readSeq = max(存储值, min(请求 seq, lastSeq))，UPSERT、单调不回退；
//   - UnreadCount：按设备游标精确 COUNT（B7 口径，复用 countUnread）。
//
// 回执不 bump rev、不写 state（草案 §6）；游标前进由 domain 决定是否广播 read 帧。

// SetReadCursor 在单写事务内夹取并更新游标，返回回执响应与 advanced（游标是否前进）。
func (r *Repo) SetReadCursor(ctx context.Context, cmd domain.SetReadCursorCommand) (domain.ReadState, bool, error) {
	var (
		state    domain.ReadState
		advanced bool
	)
	err := r.db.WithinTx(ctx, func(tx *Tx) error {
		var lastSeq int64
		err := tx.queryRowContext(ctx,
			`SELECT last_seq FROM conversations WHERE id = ? AND deleted_at IS NULL`,
			cmd.ConversationID).Scan(&lastSeq)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("store: 会话 %q 不存在: %w", cmd.ConversationID, ErrNotFound)
		}
		if err != nil {
			return fmt.Errorf("store: 查询会话 %q: %w", cmd.ConversationID, err)
		}

		// 越界夹取不报错：readSeq = max(存储值, min(seq, lastSeq))，绝不回退。
		target := cmd.Seq
		if target > lastSeq {
			target = lastSeq
		}
		if target < 0 {
			target = 0
		}
		var current int64
		err = tx.queryRowContext(ctx, `
SELECT seq FROM cursors WHERE account_id = ? AND device_id = ? AND conversation_id = ?`,
			cmd.AccountID, cmd.DeviceID, cmd.ConversationID).Scan(&current)
		cursorExists := true
		if errors.Is(err, sql.ErrNoRows) {
			cursorExists = false
			current = 0
		} else if err != nil {
			return fmt.Errorf("store: 查询已读游标: %w", err)
		}
		readSeq := current
		if target > current {
			readSeq = target
			advanced = true
		}
		if cursorExists {
			if _, err := tx.execContext(ctx, `
UPDATE cursors SET seq = ?, updated_at = ?
WHERE account_id = ? AND device_id = ? AND conversation_id = ?`,
				readSeq, cmd.Now, cmd.AccountID, cmd.DeviceID, cmd.ConversationID); err != nil {
				return fmt.Errorf("store: 更新已读游标: %w", err)
			}
		} else {
			if _, err := tx.execContext(ctx, `
INSERT INTO cursors (account_id, device_id, conversation_id, seq, updated_at)
VALUES (?, ?, ?, ?, ?)`,
				cmd.AccountID, cmd.DeviceID, cmd.ConversationID, readSeq, cmd.Now); err != nil {
				return fmt.Errorf("store: 插入已读游标: %w", err)
			}
		}
		unread, err := countUnread(ctx, tx, cmd.ConversationID, cmd.AccountID, readSeq)
		if err != nil {
			return err
		}
		state = domain.ReadState{
			ConversationID: cmd.ConversationID,
			ReadSeq:        readSeq,
			LastSeq:        lastSeq,
			Unread:         unread,
		}
		return nil
	})
	if err != nil {
		if isNotFound(err) {
			return domain.ReadState{}, false, notFound(err)
		}
		return domain.ReadState{}, false, err
	}
	return state, advanced, nil
}

// UnreadCount 按设备游标计算会话未读（B7 权威口径；任务交付清单要求的独立查询）。
func (r *Repo) UnreadCount(ctx context.Context, conversationID, accountID, deviceID string) (int64, error) {
	readSeq, err := deviceReadSeq(ctx, r.db, accountID, deviceID, conversationID)
	if err != nil {
		return 0, err
	}
	return countUnread(ctx, r.db, conversationID, accountID, readSeq)
}

// InitDeviceReadCursors 为新取得 app 角色的设备初始化本账号全部可见（未删除、当前成员）会话的
// 已读游标为 last_seq：新设备首次登录不回填历史未读（v0.4 §6.4 / 草案 §4.6）。必须在设备
// 出生 / 首次获得 app 角色的同一写事务内调用；已存在的游标不覆盖（已读上报可能已推进）。
func InitDeviceReadCursors(ctx context.Context, q Querier, accountID, deviceID string, now int64) error {
	_, err := q.execContext(ctx, `
INSERT OR IGNORE INTO cursors (account_id, device_id, conversation_id, seq, updated_at)
SELECT ?, ?, c.id, c.last_seq, ?
FROM conversations c
JOIN conversation_members cm ON cm.conversation_id = c.id
WHERE c.deleted_at IS NULL
  AND cm.member_kind = 'account' AND cm.member_id = ? AND cm.left_at IS NULL`,
		accountID, deviceID, now, accountID)
	if err != nil {
		return fmt.Errorf("store: 初始化设备 %q 的已读游标: %w", deviceID, err)
	}
	return nil
}
