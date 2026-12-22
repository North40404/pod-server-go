package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"pod-server-go/internal/domain"
)

// 本文件是消息写路径与历史分页（S2 §6.1/§6.2）：
//   - AppendMessage：单 BEGIN IMMEDIATE 事务内完成「幂等复查 → last_seq+1 → 插入消息 →
//     message_attachments 引用行 → chat 附件 pending→attached → 幂等键写入」；
//   - LookupIdempotency：事务前的幂等查询（先权限后查重，S3 §6）；
//   - ListMessages：latest / beforeSeq / afterSeq 三种分页，排序唯一权威是 seq；
//   - MessageExists：replyTo 指针校验。
//
// 新消息不 bump rev（草案 §6）；seq 分配与消息插入同事务，回滚则 seq 不前进。

// messageColumns 是 messages 的列清单（顺序与 scanMessage 一致）。
const messageColumns = `conversation_id, seq, message_id, sender_kind, sender_id, sender_name,
       text, at, attachments_json, mentions_json, reply_to_message_id, reply_to_seq`

// scanMessage 读取一行消息并反序列化附件/提及快照。
func scanMessage(scanner rowScanner) (domain.Message, error) {
	var (
		conversationID, messageID                               string
		senderKind, senderID, senderName, text, attachmentsJSON string
		seq, at                                                 int64
		mentionsJSON                                            sql.NullString
		replyToMessageID                                        sql.NullString
		replyToSeq                                              sql.NullInt64
	)
	if err := scanner.Scan(&conversationID, &seq, &messageID, &senderKind, &senderID, &senderName,
		&text, &at, &attachmentsJSON, &mentionsJSON, &replyToMessageID, &replyToSeq); err != nil {
		return domain.Message{}, err
	}
	attachments, err := unmarshalAttachments(attachmentsJSON)
	if err != nil {
		return domain.Message{}, fmt.Errorf("store: 解析消息 %q 附件快照: %w", messageID, err)
	}
	mentions, err := unmarshalMentions(mentionsJSON)
	if err != nil {
		return domain.Message{}, fmt.Errorf("store: 解析消息 %q 提及快照: %w", messageID, err)
	}
	message := domain.Message{
		MessageID:      messageID,
		ConversationID: conversationID,
		Seq:            seq,
		Sender:         domain.Sender{Kind: senderKind},
		Text:           text,
		At:             at,
		Attachments:    attachments,
		Mentions:       mentions,
	}
	if senderKind != domain.KindSystem {
		id := senderID
		name := senderName
		message.Sender.ID = &id
		message.Sender.Name = &name
	}
	if replyToMessageID.Valid && replyToSeq.Valid {
		message.ReplyTo = &domain.ReplyTo{MessageID: replyToMessageID.String, Seq: replyToSeq.Int64}
	}
	return message, nil
}

// marshalAttachments 把附件快照序列化为 attachments_json（空集合写 "[]"，不写 NULL）。
func marshalAttachments(attachments []domain.MessageAttachment) (string, error) {
	if attachments == nil {
		attachments = []domain.MessageAttachment{}
	}
	payload, err := json.Marshal(attachments)
	if err != nil {
		return "", fmt.Errorf("store: 序列化附件快照: %w", err)
	}
	return string(payload), nil
}

// marshalMentions 把 mentions 序列化为 mentions_json（空集合写 "[]"）。
func marshalMentions(mentions []domain.MemberRef) (string, error) {
	if mentions == nil {
		mentions = []domain.MemberRef{}
	}
	payload, err := json.Marshal(mentions)
	if err != nil {
		return "", fmt.Errorf("store: 序列化提及快照: %w", err)
	}
	return string(payload), nil
}

// unmarshalAttachments 反序列化 attachments_json；非法 JSON 返回错误（不静默丢弃）。
func unmarshalAttachments(raw string) ([]domain.MessageAttachment, error) {
	if raw == "" {
		return []domain.MessageAttachment{}, nil
	}
	var attachments []domain.MessageAttachment
	if err := json.Unmarshal([]byte(raw), &attachments); err != nil {
		return nil, err
	}
	if attachments == nil {
		attachments = []domain.MessageAttachment{}
	}
	return attachments, nil
}

// unmarshalMentions 反序列化 mentions_json；NULL 视为空集合。
func unmarshalMentions(raw sql.NullString) ([]domain.MemberRef, error) {
	if !raw.Valid || raw.String == "" {
		return []domain.MemberRef{}, nil
	}
	var mentions []domain.MemberRef
	if err := json.Unmarshal([]byte(raw.String), &mentions); err != nil {
		return nil, err
	}
	if mentions == nil {
		mentions = []domain.MemberRef{}
	}
	return mentions, nil
}

// loadMessage 按 (conversation_id, seq) 读取一条消息。
func loadMessage(ctx context.Context, q Querier, conversationID string, seq int64) (domain.Message, error) {
	row := q.queryRowContext(ctx,
		`SELECT `+messageColumns+` FROM messages WHERE conversation_id = ? AND seq = ?`, conversationID, seq)
	message, err := scanMessage(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Message{}, fmt.Errorf("store: 消息 (%q,%d) 不存在: %w", conversationID, seq, ErrNotFound)
	}
	if err != nil {
		return domain.Message{}, fmt.Errorf("store: 查询消息 (%q,%d): %w", conversationID, seq, err)
	}
	return message, nil
}

// lookupIdempotency 是幂等查询的公共实现（事务内/事务前共用）：
//   - 无行 → (zero,false,nil)；
//   - 窗口外（expires_at <= now）→ 删旧键并按未命中处理（客户端只应在窗口内自动重试，S3 §6）；
//   - 会话或 body_hash 不一致 → ErrIdempotencyConflict；
//   - 一致 → 读回首次写入的消息并返回 duplicate=true。
func lookupIdempotency(ctx context.Context, q Querier, principalKind, principalID, clientMsgID, conversationID, bodyHash string, now int64) (domain.AppendMessageResult, bool, error) {
	var (
		storedConversationID, storedBodyHash, messageID string
		seq, expiresAt                                  int64
	)
	err := q.queryRowContext(ctx, `
SELECT conversation_id, body_hash, message_id, seq, expires_at
FROM idempotency_keys
WHERE principal_kind = ? AND principal_id = ? AND client_msg_id = ?`,
		principalKind, principalID, clientMsgID).
		Scan(&storedConversationID, &storedBodyHash, &messageID, &seq, &expiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.AppendMessageResult{}, false, nil
	}
	if err != nil {
		return domain.AppendMessageResult{}, false, fmt.Errorf("store: 查询幂等键: %w", err)
	}
	if expiresAt <= now {
		if _, err := q.execContext(ctx, `
DELETE FROM idempotency_keys WHERE principal_kind = ? AND principal_id = ? AND client_msg_id = ?`,
			principalKind, principalID, clientMsgID); err != nil {
			return domain.AppendMessageResult{}, false, fmt.Errorf("store: 清理过期幂等键: %w", err)
		}
		return domain.AppendMessageResult{}, false, nil
	}
	if storedConversationID != conversationID || storedBodyHash != bodyHash {
		return domain.AppendMessageResult{}, false, errors.Join(
			domain.ErrIdempotencyConflict,
			fmt.Errorf("store: 幂等键冲突（首次会话 %q）", storedConversationID),
		)
	}
	message, err := loadMessage(ctx, q, storedConversationID, seq)
	if err != nil {
		return domain.AppendMessageResult{}, false, err
	}
	return domain.AppendMessageResult{Message: message, Duplicate: true}, true, nil
}

// LookupIdempotency 是事务前的幂等查询（S3 §6：先权限后查重；命中不分配 seq、不推送、不 bump rev）。
func (r *Repo) LookupIdempotency(ctx context.Context, principalKind, principalID, clientMsgID, conversationID, bodyHash string, now int64) (domain.AppendMessageResult, bool, error) {
	result, hit, err := lookupIdempotency(ctx, r.db, principalKind, principalID, clientMsgID, conversationID, bodyHash, now)
	if err != nil {
		if isNotFound(err) {
			return domain.AppendMessageResult{}, false, notFound(err)
		}
		return domain.AppendMessageResult{}, false, err
	}
	return result, hit, nil
}

// AppendMessage 在单写事务内追加一条消息（S2 §6.1）。
func (r *Repo) AppendMessage(ctx context.Context, cmd domain.AppendMessageCommand) (domain.AppendMessageResult, error) {
	var result domain.AppendMessageResult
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

		// 幂等复查（事务内兜底并发；先权限后查重的顺序由 domain 保证）。
		stored, hit, err := lookupIdempotency(ctx, tx, cmd.PrincipalKind, cmd.PrincipalID,
			cmd.ClientMsgID, cmd.ConversationID, cmd.BodyHash, cmd.Now)
		if err != nil {
			return err
		}
		if hit {
			result = stored
			return nil
		}

		// seq 分配：last_seq+1，同时维护 last_message_at（单调，不因时钟回拨倒退）。
		if _, err := tx.execContext(ctx, `
UPDATE conversations
SET last_seq = last_seq + 1,
    last_message_at = CASE WHEN last_message_at IS NULL OR last_message_at < ? THEN ? ELSE last_message_at END
WHERE id = ?`, cmd.Now, cmd.Now, cmd.ConversationID); err != nil {
			return fmt.Errorf("store: 分配会话 seq: %w", err)
		}
		var seq int64
		if err := tx.queryRowContext(ctx,
			`SELECT last_seq FROM conversations WHERE id = ?`, cmd.ConversationID).Scan(&seq); err != nil {
			return fmt.Errorf("store: 读取会话 seq: %w", err)
		}

		messageID, err := NextID(ctx, tx, SeqMessage, cmd.Now)
		if err != nil {
			return err
		}
		attachmentsJSON, err := marshalAttachments(cmd.Attachments)
		if err != nil {
			return err
		}
		mentionsJSON, err := marshalMentions(cmd.Mentions)
		if err != nil {
			return err
		}
		var replyToMessageID, replyToSeq any
		if cmd.ReplyTo != nil {
			replyToMessageID = cmd.ReplyTo.MessageID
			replyToSeq = cmd.ReplyTo.Seq
		}
		if _, err := tx.execContext(ctx, `
INSERT INTO messages (conversation_id, seq, message_id, sender_kind, sender_id, sender_name,
                      text, at, attachments_json, mentions_json, reply_to_message_id, reply_to_seq)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			cmd.ConversationID, seq, messageID, cmd.SenderKind, cmd.SenderID, cmd.SenderName,
			cmd.Text, cmd.Now, attachmentsJSON, mentionsJSON, replyToMessageID, replyToSeq); err != nil {
			return fmt.Errorf("store: 写入消息 %q: %w", messageID, err)
		}

		// 附件引用行 + chat 附件 pending→attached（同事务；失败整体回滚，附件保持 pending）。
		for position, attachment := range cmd.Attachments {
			if _, err := tx.execContext(ctx, `
INSERT INTO message_attachments (kind, file_id, message_id, conversation_id, position)
VALUES (?, ?, ?, ?, ?)`,
				attachment.Kind, attachment.ID, messageID, cmd.ConversationID, position); err != nil {
				return fmt.Errorf("store: 写入消息附件引用 %q: %w", attachment.ID, err)
			}
			if attachment.Kind != domain.AttachmentKindChat {
				continue
			}
			updated, err := tx.execContext(ctx, `
UPDATE files
SET storage_area = 'permanent', expires_at = NULL, ref_count = ref_count + 1
WHERE id = ? AND owner_account_id = ? AND deleted_at IS NULL AND storage_area = 'buffer'`,
				attachment.ID, cmd.AccountID)
			if err != nil {
				return fmt.Errorf("store: 绑定聊天附件 %q: %w", attachment.ID, err)
			}
			affected, err := updated.RowsAffected()
			if err != nil {
				return fmt.Errorf("store: 读取附件绑定结果 %q: %w", attachment.ID, err)
			}
			if affected != 1 {
				return errors.Join(domain.ErrAttachmentConflict,
					fmt.Errorf("store: 聊天附件 %q 不可绑定（已被使用或非本人）", attachment.ID))
			}
		}

		if _, err := tx.execContext(ctx, `
INSERT INTO idempotency_keys (principal_kind, principal_id, client_msg_id, account_id,
                              conversation_id, body_hash, message_id, seq, created_at, expires_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			cmd.PrincipalKind, cmd.PrincipalID, cmd.ClientMsgID, cmd.AccountID, cmd.ConversationID,
			cmd.BodyHash, messageID, seq, cmd.Now, cmd.ExpiresAt); err != nil {
			return fmt.Errorf("store: 写入幂等键: %w", err)
		}

		message := domain.Message{
			MessageID:      messageID,
			ConversationID: cmd.ConversationID,
			Seq:            seq,
			Sender:         domain.Sender{Kind: cmd.SenderKind},
			Text:           cmd.Text,
			At:             cmd.Now,
			Attachments:    cmd.Attachments,
			Mentions:       cmd.Mentions,
			ReplyTo:        cmd.ReplyTo,
		}
		if cmd.SenderKind != domain.KindSystem {
			id := cmd.SenderID
			name := cmd.SenderName
			message.Sender.ID = &id
			message.Sender.Name = &name
		}
		if message.Attachments == nil {
			message.Attachments = []domain.MessageAttachment{}
		}
		if message.Mentions == nil {
			message.Mentions = []domain.MemberRef{}
		}
		result = domain.AppendMessageResult{Message: message, Duplicate: false}
		return nil
	})
	if err != nil {
		if isNotFound(err) {
			return domain.AppendMessageResult{}, notFound(err)
		}
		return domain.AppendMessageResult{}, err
	}
	return result, nil
}

// MessageExists 校验 (messageId, seq) 是否属于该会话（replyTo 指针校验）。
func (r *Repo) MessageExists(ctx context.Context, conversationID, messageID string, seq int64) (bool, error) {
	var found int
	err := r.db.queryRowContext(ctx,
		`SELECT 1 FROM messages WHERE conversation_id = ? AND seq = ? AND message_id = ?`,
		conversationID, seq, messageID).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("store: 校验引用消息: %w", err)
	}
	return true, nil
}

// ListMessages 返回按 seq 升序的一页消息（草案 §4.5 / S2 §6.2）：
//   - 无锚：最新 limit 条（向旧方向）；
//   - beforeSeq=n：seq<n 的最近 limit 条；
//   - afterSeq=n：seq>n 的最早 limit 条。
//
// hasMore = 本请求方向上还有更多（N2 #4 冻结）；空页 headSeq/tailSeq 为 null。
func (r *Repo) ListMessages(ctx context.Context, conversationID string, beforeSeq, afterSeq *int64, limit int) (domain.MessagePage, error) {
	if limit <= 0 {
		limit = domain.DefaultPageLimit
	}
	var lastSeq, floorSeq int64
	err := r.db.queryRowContext(ctx,
		`SELECT last_seq, messages_floor_seq FROM conversations WHERE id = ? AND deleted_at IS NULL`,
		conversationID).Scan(&lastSeq, &floorSeq)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.MessagePage{}, notFound(fmt.Errorf("store: 会话 %q 不存在", conversationID))
	}
	if err != nil {
		return domain.MessagePage{}, fmt.Errorf("store: 查询会话 %q: %w", conversationID, err)
	}

	query := `SELECT ` + messageColumns + ` FROM messages WHERE conversation_id = ?`
	args := []any{conversationID}
	descending := true
	switch {
	case afterSeq != nil:
		query += ` AND seq > ? ORDER BY seq ASC LIMIT ?`
		args = append(args, *afterSeq, limit+1)
		descending = false
	case beforeSeq != nil:
		query += ` AND seq < ? ORDER BY seq DESC LIMIT ?`
		args = append(args, *beforeSeq, limit+1)
	default:
		query += ` ORDER BY seq DESC LIMIT ?`
		args = append(args, limit+1)
	}

	rows, err := r.db.queryContext(ctx, query, args...)
	if err != nil {
		return domain.MessagePage{}, fmt.Errorf("store: 查询会话 %q 消息: %w", conversationID, err)
	}
	defer func() { _ = rows.Close() }()
	messages := make([]domain.Message, 0, limit+1)
	for rows.Next() {
		message, scanErr := scanMessage(rows)
		if scanErr != nil {
			return domain.MessagePage{}, fmt.Errorf("store: 读取会话 %q 消息: %w", conversationID, scanErr)
		}
		messages = append(messages, message)
	}
	if err := rows.Err(); err != nil {
		return domain.MessagePage{}, fmt.Errorf("store: 遍历会话 %q 消息: %w", conversationID, err)
	}

	if len(messages) > limit {
		messages = messages[:limit]
	}
	if descending {
		reverseMessages(messages)
	}

	// hasMore = 本请求方向仍有现存消息（N2 #4）。旧方向以 retainedFromSeq 为下界：
	// 到 floor 必须 false，不能再用 headSeq>1；更新方向仍以 lastSeq 为高水位。
	var hasMore bool
	if len(messages) > 0 {
		if afterSeq != nil {
			hasMore = lastSeq > messages[len(messages)-1].Seq
		} else {
			hasMore = messages[0].Seq > floorSeq+1
		}
	}

	page := domain.MessagePage{
		ConversationID:  conversationID,
		Messages:        messages,
		HasMore:         hasMore,
		LastSeq:         lastSeq,
		RetainedFromSeq: floorSeq + 1,
	}
	if len(messages) > 0 {
		head := messages[0].Seq
		tail := messages[len(messages)-1].Seq
		page.HeadSeq = &head
		page.TailSeq = &tail
	}
	return page, nil
}

// reverseMessages 原地反转消息切片（把倒序取出的页还原为 seq 升序）。
func reverseMessages(messages []domain.Message) {
	for left, right := 0, len(messages)-1; left < right; left, right = left+1, right-1 {
		messages[left], messages[right] = messages[right], messages[left]
	}
}
