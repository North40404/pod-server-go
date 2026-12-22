package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"pod-server-go/internal/domain"
)

// 本文件是会话域查询（S2 §4.3/§5.2/§6.3）：
//   - CreateConversation：dm_key 去重 + 会话行 + 成员两行 + rev bump，同一 BEGIN IMMEDIATE 事务；
//   - GetConversation：会话主体 + 当前成员（联表回填 displayName/avatar）+ 本设备 readSeq +
//     精确未读 COUNT + lastMessage 摘要；
//   - ListConversations：按 updatedAt DESC、conversationId ASC 的游标分页，批量填充成员与摘要；
//   - deviceReadSeq / countUnread 是未读口径的唯一 SQL 实现（B7：不用 last_seq - readSeq）。

// conversationColumns 是 conversations 的列清单（顺序与 scanConversation 一致）。
const conversationColumns = `id, type, dm_key, title, avatar, created_by, created_at, last_seq, last_message_at, deleted_at`

// conversationRow 是 conversations 一行的读取载体。
type conversationRow struct {
	id            string
	conversation  string // type: dm_user | dm_agent | group
	dmKey         *string
	title         string
	avatar        string
	createdBy     *string
	createdAt     int64
	lastSeq       int64
	lastMessageAt *int64
	deletedAt     *int64
}

// updatedAt 返回协议 updatedAt：max(createdAt, 最后一条消息 at)（单调，时钟回拨也不倒序）。
func (row *conversationRow) updatedAt() int64 {
	if row.lastMessageAt == nil || *row.lastMessageAt < row.createdAt {
		return row.createdAt
	}
	return *row.lastMessageAt
}

// base 转成 domain 会话（成员/未读/摘要由调用方填充）。
func (row *conversationRow) base() domain.Conversation {
	return domain.Conversation{
		ConversationID: row.id,
		Type:           row.conversation,
		Title:          row.title,
		Avatar:         row.avatar,
		Members:        []domain.ConversationMember{},
		CreatedAt:      row.createdAt,
		UpdatedAt:      row.updatedAt(),
		LastSeq:        row.lastSeq,
	}
}

// loadConversationRow 读取会话主体；不存在或已删除（deleted_at 非空）返回 ErrNotFound。
func loadConversationRow(ctx context.Context, q Querier, conversationID string) (*conversationRow, error) {
	row := q.queryRowContext(ctx,
		`SELECT `+conversationColumns+` FROM conversations WHERE id = ?`, conversationID)
	var (
		result                   conversationRow
		dmKey, createdBy         sql.NullString
		lastMessageAt, deletedAt sql.NullInt64
	)
	err := row.Scan(&result.id, &result.conversation, &dmKey, &result.title, &result.avatar,
		&createdBy, &result.createdAt, &result.lastSeq, &lastMessageAt, &deletedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("store: 会话 %q 不存在: %w", conversationID, ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("store: 查询会话 %q: %w", conversationID, err)
	}
	result.dmKey = nullStringPtr(dmKey)
	result.createdBy = nullStringPtr(createdBy)
	result.lastMessageAt = nullInt64Ptr(lastMessageAt)
	result.deletedAt = nullInt64Ptr(deletedAt)
	if result.deletedAt != nil {
		return nil, fmt.Errorf("store: 会话 %q 已删除: %w", conversationID, ErrNotFound)
	}
	return &result, nil
}

// memberSelect 是成员查询的公共 SELECT 子句：accounts/agents 联表回填显示名与头像（A6 快照按读取时值）。
const memberSelect = `
SELECT cm.conversation_id, cm.member_kind, cm.member_id, cm.role, cm.joined_at,
       COALESCE(a.nickname, ag.name, '') AS display_name,
       COALESCE(a.avatar, ag.avatar, '') AS avatar
FROM conversation_members cm
LEFT JOIN accounts a ON cm.member_kind = 'account' AND a.id = cm.member_id
LEFT JOIN agents ag ON cm.member_kind = 'agent' AND ag.id = cm.member_id
WHERE cm.left_at IS NULL AND cm.conversation_id = ?`

// memberOrder 固定成员顺序：入群时间升序、同时间 account 先于 agent、再按 id（fixtures 断言依赖）。
const memberOrder = ` ORDER BY cm.joined_at ASC, cm.member_kind ASC, cm.member_id ASC`

// loadMembers 读取会话当前成员（含显示名/头像快照）。
func loadMembers(ctx context.Context, q Querier, conversationID string) ([]domain.ConversationMember, error) {
	rows, err := q.queryContext(ctx, memberSelect+memberOrder, conversationID)
	if err != nil {
		return nil, fmt.Errorf("store: 查询会话 %q 成员: %w", conversationID, err)
	}
	defer func() { _ = rows.Close() }()
	members := make([]domain.ConversationMember, 0, 4)
	for rows.Next() {
		member, scanErr := scanMember(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("store: 读取会话 %q 成员: %w", conversationID, scanErr)
		}
		members = append(members, member)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: 遍历会话 %q 成员: %w", conversationID, err)
	}
	return members, nil
}

// scanMember 读取一行成员。
func scanMember(scanner rowScanner) (domain.ConversationMember, error) {
	var (
		conversationID string
		member         domain.ConversationMember
	)
	if err := scanner.Scan(&conversationID, &member.Kind, &member.ID, &member.Role, &member.JoinedAt,
		&member.DisplayName, &member.Avatar); err != nil {
		return domain.ConversationMember{}, err
	}
	return member, nil
}

// rowScanner 是 *sql.Row / *sql.Rows 共有的 Scan 面。
type rowScanner interface {
	Scan(dest ...any) error
}

// deviceReadSeq 读取 (account, device, conversation) 的已读游标；无行返回 0（新设备/从未上报）。
func deviceReadSeq(ctx context.Context, q Querier, accountID, deviceID, conversationID string) (int64, error) {
	var readSeq int64
	err := q.queryRowContext(ctx, `
SELECT seq FROM cursors
WHERE account_id = ? AND device_id = ? AND conversation_id = ?`,
		accountID, deviceID, conversationID).Scan(&readSeq)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("store: 查询已读游标: %w", err)
	}
	return readSeq, nil
}

// countUnread 是未读的权威定义（S2 §5.2，B7）：
//
//	unread = count(seq > readSeq && sender_kind != 'system' && NOT(account 且 sender_id = 本账号))
//
// 自己 agent 的消息计入（异步回复），本账号 app 消息排除；不用 last_seq - readSeq。
func countUnread(ctx context.Context, q Querier, conversationID, accountID string, readSeq int64) (int64, error) {
	var unread int64
	err := q.queryRowContext(ctx, `
SELECT COUNT(*) FROM messages
WHERE conversation_id = ?
  AND seq > ?
  AND sender_kind <> 'system'
  AND NOT (sender_kind = 'account' AND sender_id = ?)`,
		conversationID, readSeq, accountID).Scan(&unread)
	if err != nil {
		return 0, fmt.Errorf("store: 统计会话 %q 未读: %w", conversationID, err)
	}
	return unread, nil
}

// lastMessageSelect 是 lastMessage 摘要查询的公共 SELECT 子句。
const lastMessageSelect = `
SELECT m.conversation_id, m.message_id, m.seq, m.sender_kind, m.sender_id, m.sender_name,
       m.at, m.text, m.attachments_json
FROM messages m
JOIN conversations c ON c.id = m.conversation_id AND c.last_seq = m.seq
WHERE `

// loadLastMessage 读取会话最新一条消息并组装 preview（≤120 码点，纯附件消息为空串）。
func loadLastMessage(ctx context.Context, q Querier, conversationID string, lastSeq int64) (*domain.LastMessagePreview, error) {
	if lastSeq <= 0 {
		return nil, nil
	}
	return scanLastMessage(q.queryRowContext(ctx, lastMessageSelect+`m.conversation_id = ? AND m.seq = ?`,
		conversationID, lastSeq))
}

// loadLastMessagesBatch 批量读取多个会话的最新消息摘要（列表页避免 N+1）。
func loadLastMessagesBatch(ctx context.Context, q Querier, conversationIDs []string) (map[string]*domain.LastMessagePreview, error) {
	previews := make(map[string]*domain.LastMessagePreview, len(conversationIDs))
	if len(conversationIDs) == 0 {
		return previews, nil
	}
	args := make([]any, 0, len(conversationIDs))
	for _, id := range conversationIDs {
		args = append(args, id)
	}
	rows, err := q.queryContext(ctx,
		lastMessageSelect+`m.conversation_id IN (`+placeholders(len(conversationIDs))+`)`, args...)
	if err != nil {
		return nil, fmt.Errorf("store: 批量查询会话最新消息: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		preview, scanErr := scanLastMessageInto(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("store: 读取会话最新消息: %w", scanErr)
		}
		previews[preview.conversationID] = preview.preview
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: 遍历会话最新消息: %w", err)
	}
	return previews, nil
}

// lastMessageScan 是批量扫描的中间结构。
type lastMessageScan struct {
	conversationID string
	preview        *domain.LastMessagePreview
}

// scanLastMessage 读取单行 lastMessage；无行（防御：last_seq 与消息不一致）返回 nil。
func scanLastMessage(scanner rowScanner) (*domain.LastMessagePreview, error) {
	if scanner == nil {
		return nil, nil
	}
	scanned, err := scanLastMessageInto(scanner)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("store: 会话最新消息: %w", err)
	}
	return scanned.preview, nil
}

// scanLastMessageInto 把一行消息扫描为 lastMessage 摘要。
func scanLastMessageInto(scanner rowScanner) (lastMessageScan, error) {
	var (
		conversationID, messageID, senderKind, senderID, senderName, text, attachmentsJSON string
		seq, at                                                                            int64
	)
	if err := scanner.Scan(&conversationID, &messageID, &seq, &senderKind, &senderID, &senderName,
		&at, &text, &attachmentsJSON); err != nil {
		return lastMessageScan{}, err
	}
	var attachments []json.RawMessage
	if err := json.Unmarshal([]byte(attachmentsJSON), &attachments); err != nil {
		return lastMessageScan{}, fmt.Errorf("解析消息 %q 附件快照: %w", messageID, err)
	}
	sender := domain.Sender{Kind: senderKind}
	if senderKind != domain.KindSystem {
		id := senderID
		sender.ID = &id
		// 草案 §4.2/A6：lastMessage.sender 与 message.sender 同构，含发送时 name 快照（INV-9）。
		name := senderName
		sender.Name = &name
	}
	return lastMessageScan{
		conversationID: conversationID,
		preview: &domain.LastMessagePreview{
			MessageID:       messageID,
			Seq:             seq,
			Sender:          sender,
			At:              at,
			Preview:         domain.PreviewText(text),
			AttachmentCount: len(attachments),
		},
	}, nil
}

// loadMembersBatch 批量读取多个会话的成员（列表页避免 N+1）。
func loadMembersBatch(ctx context.Context, q Querier, conversationIDs []string) (map[string][]domain.ConversationMember, error) {
	membersByConversation := make(map[string][]domain.ConversationMember, len(conversationIDs))
	if len(conversationIDs) == 0 {
		return membersByConversation, nil
	}
	args := make([]any, 0, len(conversationIDs))
	for _, id := range conversationIDs {
		args = append(args, id)
	}
	rows, err := q.queryContext(ctx, `
SELECT cm.conversation_id, cm.member_kind, cm.member_id, cm.role, cm.joined_at,
       COALESCE(a.nickname, ag.name, '') AS display_name,
       COALESCE(a.avatar, ag.avatar, '') AS avatar
FROM conversation_members cm
LEFT JOIN accounts a ON cm.member_kind = 'account' AND a.id = cm.member_id
LEFT JOIN agents ag ON cm.member_kind = 'agent' AND ag.id = cm.member_id
WHERE cm.left_at IS NULL AND cm.conversation_id IN (`+placeholders(len(conversationIDs))+`)
ORDER BY cm.joined_at ASC, cm.member_kind ASC, cm.member_id ASC`, args...)
	if err != nil {
		return nil, fmt.Errorf("store: 批量查询会话成员: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var (
			conversationID string
			member         domain.ConversationMember
		)
		if err := rows.Scan(&conversationID, &member.Kind, &member.ID, &member.Role, &member.JoinedAt,
			&member.DisplayName, &member.Avatar); err != nil {
			return nil, fmt.Errorf("store: 读取会话成员: %w", err)
		}
		membersByConversation[conversationID] = append(membersByConversation[conversationID], member)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: 遍历会话成员: %w", err)
	}
	return membersByConversation, nil
}

// GetConversation 读取会话详情（含成员、本设备未读与最新消息摘要）。
func (r *Repo) GetConversation(ctx context.Context, conversationID, accountID, deviceID string) (domain.Conversation, error) {
	row, err := loadConversationRow(ctx, r.db, conversationID)
	if err != nil {
		if isNotFound(err) {
			return domain.Conversation{}, notFound(err)
		}
		return domain.Conversation{}, err
	}
	members, err := loadMembers(ctx, r.db, conversationID)
	if err != nil {
		return domain.Conversation{}, err
	}
	var groupSettings *domain.GroupSettings
	if row.conversation == domain.ConversationGroup {
		groupSettings, err = loadGroupSettings(ctx, r.db, conversationID)
		if err != nil {
			return domain.Conversation{}, err
		}
		if groupSettings == nil {
			groupSettings = defaultGroupSettings()
		}
	}
	readSeq, err := deviceReadSeq(ctx, r.db, accountID, deviceID, conversationID)
	if err != nil {
		return domain.Conversation{}, err
	}
	unread, err := countUnread(ctx, r.db, conversationID, accountID, readSeq)
	if err != nil {
		return domain.Conversation{}, err
	}
	lastMessage, err := loadLastMessage(ctx, r.db, conversationID, row.lastSeq)
	if err != nil {
		return domain.Conversation{}, err
	}
	conv := row.base()
	conv.Members = members
	conv.Settings = groupSettings
	conv.ReadSeq = readSeq
	conv.Unread = unread
	conv.LastMessage = lastMessage
	// dm_user 的只读判定（A1：好友删除/拉黑后既有 DM 只读）：两个 account 成员之间必须存在
	// accepted 好友关系，否则 ReadOnly=true（由 domain 发送路径映射 403 conversation_read_only）。
	if conv.Type == domain.ConversationDMUser {
		readOnly, readOnlyErr := r.dmUserReadOnly(ctx, conv.ConversationID, members)
		if readOnlyErr != nil {
			return domain.Conversation{}, readOnlyErr
		}
		conv.ReadOnly = readOnly
	}
	return conv, nil
}

// dmUserReadOnly 判断 dm_user 是否只读：account 成员不足两人（对方已退出）或好友关系
// 不是 accepted（已删除/已拉黑/从未成为好友）→ true。
func (r *Repo) dmUserReadOnly(ctx context.Context, conversationID string, members []domain.ConversationMember) (bool, error) {
	accountIDs := make([]string, 0, 2)
	for _, member := range members {
		if member.Kind == domain.KindAccount {
			accountIDs = append(accountIDs, member.ID)
		}
	}
	if len(accountIDs) < 2 {
		return true, nil
	}
	first, second := accountIDs[0], accountIDs[1]
	if first > second {
		first, second = second, first
	}
	var one int
	err := r.db.queryRowContext(ctx, `
SELECT 1 FROM friendships
WHERE a_account_id = ? AND b_account_id = ? AND status = 'accepted'`, first, second).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("store: 查询会话 %q 好友关系: %w", conversationID, err)
	}
	return false, nil
}

// CreateConversation 在单写事务内创建会话与成员并 bump rev（S2 §6.1 的会话创建变体）。
// dm_key 已存在时返回既有会话 created=false（rev=0，不重复 bump、不重复插入）。
func (r *Repo) CreateConversation(ctx context.Context, cmd domain.CreateConversationCommand) (domain.Conversation, bool, int64, error) {
	var (
		conversationID string
		created        bool
		rev            int64
	)
	err := r.db.WithinTx(ctx, func(tx *Tx) error {
		if cmd.DMKey != "" {
			var existingID string
			err := tx.queryRowContext(ctx, `SELECT id FROM conversations WHERE dm_key = ?`, cmd.DMKey).Scan(&existingID)
			switch {
			case err == nil:
				conversationID = existingID
				return nil
			case !errors.Is(err, sql.ErrNoRows):
				return fmt.Errorf("store: 查询会话去重键: %w", err)
			}
		}
		id, err := NextID(ctx, tx, SeqConversation, cmd.Now)
		if err != nil {
			return err
		}
		var dmKey, createdBy any
		if cmd.DMKey != "" {
			dmKey = cmd.DMKey
		}
		if cmd.CreatedBy != "" {
			createdBy = cmd.CreatedBy
		}
		if _, err := tx.execContext(ctx, `
INSERT INTO conversations (id, type, dm_key, title, avatar, created_by, created_at, last_seq, last_message_at, deleted_at)
VALUES (?, ?, ?, ?, ?, ?, ?, 0, NULL, NULL)`,
			id, cmd.Type, dmKey, cmd.Title, cmd.Avatar, createdBy, cmd.Now); err != nil {
			return fmt.Errorf("store: 创建会话: %w", err)
		}
		for _, member := range cmd.Members {
			role := member.Role
			if role == "" {
				role = domain.RoleMember
			}
			if _, err := tx.execContext(ctx, `
INSERT INTO conversation_members (conversation_id, member_kind, member_id, role, joined_at, invited_by, left_at)
VALUES (?, ?, ?, ?, ?, NULL, NULL)`, id, member.Kind, member.ID, role, cmd.Now); err != nil {
				return fmt.Errorf("store: 创建会话成员 %q: %w", member.ID, err)
			}
		}
		newRev, err := BumpRev(ctx, tx, cmd.Now)
		if err != nil {
			return err
		}
		conversationID = id
		created = true
		rev = newRev
		return nil
	})
	if err != nil {
		return domain.Conversation{}, false, 0, err
	}
	conv, err := r.GetConversation(ctx, conversationID, cmd.ViewerAccountID, cmd.ViewerDeviceID)
	if err != nil {
		return domain.Conversation{}, false, 0, err
	}
	return conv, created, rev, nil
}

// ListConversations 按 updatedAt DESC、conversationId ASC 做游标分页（S2 `6.3 / 草案 `4.7）。
// 主查询只取页行（不再带相关 unread 子查询）；未读由 loadUnreadCountsBatch 对「本页 ≤200 个会话」
// 一次聚合，谓词与 countUnread 的权威精确口径完全一致（不估算）。成员与 lastMessage 批量回填。
// 排序表达式 CASE... 与迁移 0002 的 idx_conversations_updated 表达式索引完全一致；
// 主查询由账号活跃成员索引（idx_members_member）驱动，先圈定本账号会话再回表/排序，
// 不再从全局 idx_conversations_updated 逐个扫描其他账号的索引项（见 listConversationsPageQuery）。
func (r *Repo) ListConversations(ctx context.Context, accountID, deviceID string, after *domain.ConversationCursor, limit int) ([]domain.Conversation, bool, error) {
	var (
		conversations []domain.Conversation
		hasMore       bool
	)
	err := r.db.ReadSnapshot(ctx, func(q Querier) error {
		var snapshotErr error
		conversations, hasMore, snapshotErr = r.listConversationsSnapshot(ctx, q, accountID, deviceID, after, limit)
		return snapshotErr
	})
	if err != nil {
		return nil, false, err
	}
	return conversations, hasMore, nil
}

// conversationUpdatedExprSQL 是列表排序的 updatedAt 表达式（与迁移0002 idx_conversations_updated 相同）。
const conversationUpdatedExprSQL = `CASE WHEN c.last_message_at IS NULL OR c.last_message_at < c.created_at THEN c.created_at ELSE c.last_message_at END`

// listConversationsPageQuery 返回 ListConversations 的账号优先页查询 SQL 和参数。
// 以 conversation_members 的 idx_members_member 为驱动表（CROSS JOIN 固定外层，防规划器回退为
// 全局 idx_conversations_updated 扫描）；只取该账号的活跃成员会话，再 JOIN conversations 后排序。
// 仅做读取，过滤/游标/排序语义与原 EXISTS 版本相同。单独抽出以便 EXPLAIN 计划回归测试。
func listConversationsPageQuery(accountID, deviceID string, after *domain.ConversationCursor, limit int) (string, []any) {
	if limit <= 0 {
		limit = domain.DefaultPageLimit
	}
	var builder strings.Builder
	builder.WriteString(`
SELECT c.id, c.type, c.dm_key, c.title, c.avatar, c.created_by, c.created_at, c.last_seq, c.last_message_at, c.deleted_at,
       COALESCE(cur.seq, 0) AS read_seq,
       `)
	builder.WriteString(conversationUpdatedExprSQL)
	builder.WriteString(` AS updated_at
FROM conversation_members mem INDEXED BY idx_members_member
CROSS JOIN conversations c ON c.id = mem.conversation_id
LEFT JOIN cursors cur ON cur.conversation_id = c.id AND cur.account_id = ? AND cur.device_id = ?
WHERE c.deleted_at IS NULL
  AND mem.member_kind = 'account' AND mem.member_id = ? AND mem.left_at IS NULL`)
	args := []any{accountID, deviceID, accountID}
	if after != nil {
		builder.WriteString(` AND (`)
		builder.WriteString(conversationUpdatedExprSQL)
		builder.WriteString(` < ? OR (`)
		builder.WriteString(conversationUpdatedExprSQL)
		builder.WriteString(` = ? AND c.id > ?))`)
		args = append(args, after.UpdatedAt, after.UpdatedAt, after.ID)
	}
	builder.WriteString(` ORDER BY updated_at DESC, c.id ASC LIMIT ?`)
	args = append(args, limit+1)
	return builder.String(), args
}

// listConversationsSnapshot 在调用方给定的读快照 Querier 上完成 ListConversations 的页查询、
// 页内未读批量算、成员与 lastMessage（全部读同一快照，SERVER-06）。
func (r *Repo) listConversationsSnapshot(ctx context.Context, q Querier, accountID, deviceID string, after *domain.ConversationCursor, limit int) ([]domain.Conversation, bool, error) {
	if limit <= 0 {
		limit = domain.DefaultPageLimit
	}
	query, args := listConversationsPageQuery(accountID, deviceID, after, limit)
	rows, err := q.queryContext(ctx, query, args...)
	if err != nil {
		return nil, false, fmt.Errorf("store: 查询会话列表: %w", err)
	}
	defer func() { _ = rows.Close() }()

	type summaryRow struct {
		conversation domain.Conversation
		readSeq      int64
	}
	summaries := make([]summaryRow, 0, limit+1)
	conversationIDs := make([]string, 0, limit+1)
	for rows.Next() {
		var (
			row       conversationRow
			readSeq   int64
			updatedAt int64
		)
		if err := rows.Scan(&row.id, &row.conversation, &row.dmKey, &row.title, &row.avatar,
			&row.createdBy, &row.createdAt, &row.lastSeq, &row.lastMessageAt, &row.deletedAt,
			&readSeq, &updatedAt); err != nil {
			return nil, false, fmt.Errorf("store: 读取会话列表: %w", err)
		}
		conv := row.base()
		conv.UpdatedAt = updatedAt
		conv.ReadSeq = readSeq
		summaries = append(summaries, summaryRow{conversation: conv, readSeq: readSeq})
		conversationIDs = append(conversationIDs, row.id)
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("store: 遍历会话列表: %w", err)
	}

	hasMore := len(summaries) > limit
	if hasMore {
		summaries = summaries[:limit]
		conversationIDs = conversationIDs[:limit]
	}

	// 未读：只对本页会话做一次批量聚合（与 countUnread 的精确谓词一致），
	// 不再对排序前的所有候选会话逐条执行相关 COUNT。
	if len(summaries) > 0 {
		targets := make([]unreadCountTarget, 0, len(summaries))
		for _, summary := range summaries {
			targets = append(targets, unreadCountTarget{
				conversationID: summary.conversation.ConversationID,
				readSeq:        summary.readSeq,
			})
		}
		counts, err := loadUnreadCountsBatch(ctx, q, accountID, targets)
		if err != nil {
			return nil, false, err
		}
		for i := range summaries {
			summaries[i].conversation.Unread = counts[summaries[i].conversation.ConversationID]
		}
	}

	membersByConversation, err := loadMembersBatch(ctx, q, conversationIDs)
	if err != nil {
		return nil, false, err
	}
	groupConversationIDs := make([]string, 0)
	for i := range summaries {
		if summaries[i].conversation.Type == domain.ConversationGroup {
			groupConversationIDs = append(groupConversationIDs, summaries[i].conversation.ConversationID)
		}
	}
	var settingsByConversation map[string]*domain.GroupSettings
	if len(groupConversationIDs) > 0 {
		settingsByConversation, err = loadGroupSettingsBatch(ctx, q, groupConversationIDs)
		if err != nil {
			return nil, false, err
		}
	}
	previews, err := loadLastMessagesBatch(ctx, q, conversationIDs)
	if err != nil {
		return nil, false, err
	}
	conversations := make([]domain.Conversation, 0, len(summaries))
	for _, summary := range summaries {
		conv := summary.conversation
		if members, ok := membersByConversation[conv.ConversationID]; ok {
			conv.Members = members
		}
		if conv.Type == domain.ConversationGroup {
			conv.Settings = settingsByConversation[conv.ConversationID]
			if conv.Settings == nil {
				conv.Settings = defaultGroupSettings()
			}
		}
		conv.LastMessage = previews[conv.ConversationID]
		conversations = append(conversations, conv)
	}
	return conversations, hasMore, nil
}

// unreadCountTarget 是批量未读聚合的一行入参（页内会话与其已读游标）。
type unreadCountTarget struct {
	conversationID string
	readSeq        int64
}

// loadUnreadCountsBatch 对给定页内会话一次计算未读（单 SQL：VALUES 页 + 每页行标量子查询）。
// 不走 GROUP BY 临时 B-tree（实测比 GROUP BY 批量聚合更快）；谓词与 countUnread 一致：
// seq > readSeq、sender_kind <> 'system'、NOT (sender_kind='account' AND sender_id=本账号)。
// 这是精确 COUNT，不是近似；无行返回的会话按 0 计（与旧相关子查询一致）。
func loadUnreadCountsBatch(ctx context.Context, q Querier, accountID string, targets []unreadCountTarget) (map[string]int64, error) {
	counts := make(map[string]int64, len(targets))
	if len(targets) == 0 {
		return counts, nil
	}
	var builder strings.Builder
	builder.WriteString(`WITH page(conversation_id, read_seq) AS (VALUES `)
	args := make([]any, 0, 2*len(targets)+1)
	for i, target := range targets {
		if i > 0 {
			builder.WriteString(", ")
		}
		builder.WriteString(`(?, ?)`)
		args = append(args, target.conversationID, target.readSeq)
	}
	builder.WriteString(`)
SELECT p.conversation_id,
       (SELECT COUNT(*) FROM messages m
         WHERE m.conversation_id = p.conversation_id
           AND m.seq > p.read_seq
           AND m.sender_kind <> 'system'
           AND NOT (m.sender_kind = 'account' AND m.sender_id = ?)) AS unread
FROM page p`)
	args = append(args, accountID)
	rows, err := q.queryContext(ctx, builder.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("store: 批量统计会话未读: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var conversationID string
		var unread int64
		if err := rows.Scan(&conversationID, &unread); err != nil {
			return nil, fmt.Errorf("store: 读取会话未读聚合: %w", err)
		}
		counts[conversationID] = unread
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: 遍历会话未读聚合: %w", err)
	}
	return counts, nil
}

// ListConversationsForSync 是 /sync 专用的会话结构查询：只返回 /sync doc 用到的
// ConversationID/Type/Title/Avatar/CreatedAt/UpdatedAt/LastSeq/Members；不查 cursors、不算 unread、
// 不查 lastMessage。与 ListConversations 相同的 updatedAt 排序与 2000 截断（hasMore）语义。
func (r *Repo) ListConversationsForSync(ctx context.Context, accountID string, limit int) ([]domain.Conversation, bool, error) {
	var (
		conversations []domain.Conversation
		hasMore       bool
	)
	err := r.db.ReadSnapshot(ctx, func(q Querier) error {
		var snapshotErr error
		conversations, hasMore, snapshotErr = ListConversationsForSyncWith(ctx, q, accountID, limit)
		return snapshotErr
	})
	if err != nil {
		return nil, false, err
	}
	return conversations, hasMore, nil
}

// ListConversationsForSyncWith 与 ListConversationsForSync 相同，但在调用方给出的 Querier（例如
// access.Sync 的 ReadSnapshot 的 q）上读；让 /sync 的 rev 与整份 doc 来自同一读快照（SERVER-06）。
func ListConversationsForSyncWith(ctx context.Context, q Querier, accountID string, limit int) ([]domain.Conversation, bool, error) {
	if limit <= 0 {
		limit = domain.DefaultPageLimit
	}
	const updatedExpr = `CASE WHEN c.last_message_at IS NULL OR c.last_message_at < c.created_at THEN c.created_at ELSE c.last_message_at END`
	var builder strings.Builder
	builder.WriteString(`
SELECT c.id, c.type, c.dm_key, c.title, c.avatar, c.created_by, c.created_at, c.last_seq, c.last_message_at, c.deleted_at,
       `)
	builder.WriteString(updatedExpr)
	builder.WriteString(` AS updated_at
FROM conversation_members mem INDEXED BY idx_members_member
CROSS JOIN conversations c ON c.id = mem.conversation_id
WHERE c.deleted_at IS NULL
  AND mem.member_kind = 'account' AND mem.member_id = ? AND mem.left_at IS NULL
ORDER BY updated_at DESC, c.id ASC LIMIT ?`)
	rows, err := q.queryContext(ctx, builder.String(), accountID, limit+1)
	if err != nil {
		return nil, false, fmt.Errorf("store: 查询同步会话结构: %w", err)
	}
	defer func() { _ = rows.Close() }()
	conversations := make([]domain.Conversation, 0, limit+1)
	for rows.Next() {
		var (
			row       conversationRow
			updatedAt int64
		)
		if err := rows.Scan(&row.id, &row.conversation, &row.dmKey, &row.title, &row.avatar,
			&row.createdBy, &row.createdAt, &row.lastSeq, &row.lastMessageAt, &row.deletedAt,
			&updatedAt); err != nil {
			return nil, false, fmt.Errorf("store: 读取同步会话结构: %w", err)
		}
		conv := row.base()
		conv.UpdatedAt = updatedAt
		conversations = append(conversations, conv)
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("store: 遍历同步会话结构: %w", err)
	}
	hasMore := len(conversations) > limit
	if hasMore {
		conversations = conversations[:limit]
	}
	conversationIDs := make([]string, 0, len(conversations))
	for i := range conversations {
		conversationIDs = append(conversationIDs, conversations[i].ConversationID)
	}
	membersByConversation, err := loadMembersBatch(ctx, q, conversationIDs)
	if err != nil {
		return nil, false, err
	}
	groupConversationIDs := make([]string, 0)
	for i := range conversations {
		if conversations[i].Type == domain.ConversationGroup {
			groupConversationIDs = append(groupConversationIDs, conversations[i].ConversationID)
		}
	}
	var settingsByConversation map[string]*domain.GroupSettings
	if len(groupConversationIDs) > 0 {
		settingsByConversation, err = loadGroupSettingsBatch(ctx, q, groupConversationIDs)
		if err != nil {
			return nil, false, err
		}
	}
	for i := range conversations {
		if members, ok := membersByConversation[conversations[i].ConversationID]; ok {
			conversations[i].Members = members
		}
		if conversations[i].Type == domain.ConversationGroup {
			conversations[i].Settings = settingsByConversation[conversations[i].ConversationID]
			if conversations[i].Settings == nil {
				conversations[i].Settings = defaultGroupSettings()
			}
		}
	}
	return conversations, hasMore, nil
}
