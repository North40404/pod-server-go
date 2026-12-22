package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"pod-server-go/internal/domain"
)

// 本文件是群聊一期（group-chat-contract v1）的存储写路径与 group_settings 读取：
//   - 所有 owner/成员/agent-owner/人数上限判定都在 WithinTx 写事务内完成（access 唯一判定点）；
//   - 只复用 conversations/conversation_members/group_settings；不新建消息/窗口/未读表；
//   - 校验 agent 属主只读 owner_account_id + deleted_at，不读取 visibility。

// defaultGroupSettings 返回新群/历史缺失 group_settings 行的默认设置（一期固定口径）。
func defaultGroupSettings() *domain.GroupSettings {
	return &domain.GroupSettings{
		UserInvitePolicy:   domain.UserInvitePolicyOwnerOnly,
		AgentInviteEnabled: true,
		MaxMembers:         domain.DefaultGroupMaxMembers,
	}
}

// loadGroupSettings 读取一个群的 group_settings；无行返回 (nil,nil)（调用方按需补默认）。
func loadGroupSettings(ctx context.Context, q Querier, conversationID string) (*domain.GroupSettings, error) {
	var maxMembers, memberInvite, agentInvite int
	err := q.queryRowContext(ctx,
		`SELECT max_members, member_invite, agent_invite_enabled FROM group_settings WHERE conversation_id = ?`,
		conversationID).Scan(&maxMembers, &memberInvite, &agentInvite)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("store: 查询群 %q 设置: %w", conversationID, err)
	}
	if maxMembers <= 0 {
		maxMembers = domain.DefaultGroupMaxMembers
	}
	policy := domain.UserInvitePolicyOwnerOnly
	if memberInvite != 0 {
		policy = domain.UserInvitePolicyAllMembers
	}
	return &domain.GroupSettings{
		UserInvitePolicy:   policy,
		AgentInviteEnabled: agentInvite != 0,
		MaxMembers:         maxMembers,
	}, nil
}

// loadGroupSettingsBatch 批量读取 group_settings（只返回确实有行的群；调用方对缺失行补默认）。
func loadGroupSettingsBatch(ctx context.Context, q Querier, conversationIDs []string) (map[string]*domain.GroupSettings, error) {
	result := make(map[string]*domain.GroupSettings, len(conversationIDs))
	if len(conversationIDs) == 0 {
		return result, nil
	}
	args := make([]any, 0, len(conversationIDs))
	for _, id := range conversationIDs {
		args = append(args, id)
	}
	rows, err := q.queryContext(ctx, `SELECT conversation_id, max_members, member_invite, agent_invite_enabled
FROM group_settings WHERE conversation_id IN (`+placeholders(len(conversationIDs))+`)`, args...)
	if err != nil {
		return nil, fmt.Errorf("store: 批量查询群设置: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var conversationID string
		var maxMembers, memberInvite, agentInvite int
		if err := rows.Scan(&conversationID, &maxMembers, &memberInvite, &agentInvite); err != nil {
			return nil, fmt.Errorf("store: 读取群设置: %w", err)
		}
		if maxMembers <= 0 {
			maxMembers = domain.DefaultGroupMaxMembers
		}
		policy := domain.UserInvitePolicyOwnerOnly
		if memberInvite != 0 {
			policy = domain.UserInvitePolicyAllMembers
		}
		result[conversationID] = &domain.GroupSettings{
			UserInvitePolicy:   policy,
			AgentInviteEnabled: agentInvite != 0,
			MaxMembers:         maxMembers,
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: 遍历群设置: %w", err)
	}
	return result, nil
}

// loadGroupForActor 读取群并完成 access 判定：群存在/未解散、调用者是有效 account 成员；
// requireOwner=true 时还要求其 role=owner（owner 只认 conversation_members.role，不看 created_by）。
// 所有错误都是 protocol *domain.Error，调用方原样返回给 api。
func loadGroupForActor(ctx context.Context, q Querier, groupID, actorAccountID string, requireOwner bool, now int64) (*conversationRow, []domain.ConversationMember, *domain.GroupSettings, error) {
	row, err := loadConversationRow(ctx, q, groupID)
	if err != nil {
		if isNotFound(err) {
			return nil, nil, nil, domain.ErrGroupNotFound()
		}
		return nil, nil, nil, err
	}
	if row.conversation != domain.ConversationGroup {
		return nil, nil, nil, domain.ErrGroupNotFound()
	}
	members, err := loadMembers(ctx, q, groupID)
	if err != nil {
		return nil, nil, nil, err
	}
	isMember, isOwner := false, false
	for _, member := range members {
		if member.Kind != domain.KindAccount || member.ID != actorAccountID {
			continue
		}
		isMember = true
		isOwner = member.Role == domain.RoleOwner
		break
	}
	if !isMember {
		return nil, nil, nil, domain.ErrGroupNotFound()
	}
	if requireOwner && !isOwner {
		return nil, nil, nil, domain.ErrNotGroupOwner()
	}
	settings, err := loadGroupSettings(ctx, q, groupID)
	if err != nil {
		return nil, nil, nil, err
	}
	if settings == nil {
		settings = defaultGroupSettings()
		// 迁移已为历史群回填；这里兜底防御手工造的 group 行没有 settings。
		if _, err := q.execContext(ctx, `INSERT OR IGNORE INTO group_settings (conversation_id, max_members, max_agents, member_invite, join_policy, visibility, rules_json, rules_version, updated_at, agent_invite_enabled)
VALUES (?, ?, 0, 0, 'invite_only', 'private', '{}', 0, ?, 1)`,
			groupID, domain.DefaultGroupMaxMembers, now); err != nil {
			return nil, nil, nil, fmt.Errorf("store: 补齐群 %q 默认设置: %w", groupID, err)
		}
	}
	return row, members, settings, nil
}

// effectiveGroupMemberLimit 是一期实际可加入上限 = min(本群 maxMembers, 服务端硬上限)。
func effectiveGroupMemberLimit(settings *domain.GroupSettings, hardMax int) int {
	limit := domain.DefaultGroupMaxMembers
	if settings != nil && settings.MaxMembers > 0 {
		limit = settings.MaxMembers
	}
	if hardMax <= 0 {
		hardMax = domain.DefaultGroupHardMaxMembers
	}
	if hardMax < limit {
		limit = hardMax
	}
	return limit
}

// validateGroupAgentForActor 校验 agent 存在、未删除且属于调用者；只读 owner/deleted，不读 visibility。
func validateGroupAgentForActor(ctx context.Context, q Querier, agentID, actorAccountID string) error {
	var ownerAccountID string
	var deletedAt sql.NullInt64
	err := q.queryRowContext(ctx, `SELECT owner_account_id, deleted_at FROM agents WHERE id = ?`, agentID).
		Scan(&ownerAccountID, &deletedAt)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && deletedAt.Valid) || (err == nil && ownerAccountID != actorAccountID) {
		return domain.ErrInvalidMember()
	}
	if err != nil {
		return fmt.Errorf("store: 查询群 agent %q: %w", agentID, err)
	}
	return nil
}

// validateGroupMemberPolicy 校验 userInvitePolicy 域名（API 层之外的最后一道防线）。
func validateGroupMemberPolicy(policy string) error {
	if policy != domain.UserInvitePolicyOwnerOnly && policy != domain.UserInvitePolicyAllMembers {
		return domain.NewError(domain.CodeInvalidRequest, "userInvitePolicy 只能是 owner_only 或 all_members").WithField("userInvitePolicy")
	}
	return nil
}

// CreateGroup 在单事务内建群（owner account + 自有 active agents + group_settings）并 bump rev。
func (r *Repo) CreateGroup(ctx context.Context, cmd domain.CreateGroupCommand) (domain.Conversation, int64, error) {
	if err := validateGroupMemberPolicy(cmd.UserInvitePolicy); err != nil {
		return domain.Conversation{}, 0, err
	}
	seen := make(map[string]struct{}, len(cmd.AgentIDs))
	agentIDs := make([]string, 0, len(cmd.AgentIDs))
	for _, agentID := range cmd.AgentIDs {
		if !domain.ValidAgentID(agentID) {
			return domain.Conversation{}, 0, domain.ErrInvalidMember()
		}
		if _, ok := seen[agentID]; ok {
			continue
		}
		seen[agentID] = struct{}{}
		agentIDs = append(agentIDs, agentID)
	}
	limit := domain.DefaultGroupMaxMembers
	if cmd.MaxMembers > 0 {
		limit = cmd.MaxMembers
	}
	if cmd.HardMaxMembers > 0 && cmd.HardMaxMembers < limit {
		limit = cmd.HardMaxMembers
	}
	if 1+len(agentIDs) > limit {
		return domain.Conversation{}, 0, domain.ErrMemberLimitExceeded()
	}

	var (
		groupID string
		rev     int64
	)
	err := r.db.WithinTx(ctx, func(tx *Tx) error {
		for _, agentID := range agentIDs {
			if err := validateGroupAgentForActor(ctx, tx, agentID, cmd.OwnerAccountID); err != nil {
				return err
			}
		}
		id, err := NextID(ctx, tx, SeqGroup, cmd.Now)
		if err != nil {
			return err
		}
		if _, err := tx.execContext(ctx, `INSERT INTO conversations (id, type, dm_key, title, avatar, created_by, created_at, last_seq, last_message_at, deleted_at)
VALUES (?, 'group', NULL, ?, '', ?, ?, 0, NULL, NULL)`,
			id, cmd.Name, cmd.OwnerAccountID, cmd.Now); err != nil {
			return fmt.Errorf("store: 创建群会话: %w", err)
		}
		if _, err := tx.execContext(ctx, `INSERT INTO conversation_members (conversation_id, member_kind, member_id, role, joined_at, invited_by, left_at)
VALUES (?, 'account', ?, 'owner', ?, NULL, NULL)`, id, cmd.OwnerAccountID, cmd.Now); err != nil {
			return fmt.Errorf("store: 创建群 owner 成员: %w", err)
		}
		for _, agentID := range agentIDs {
			if _, err := tx.execContext(ctx, `INSERT INTO conversation_members (conversation_id, member_kind, member_id, role, joined_at, invited_by, left_at)
VALUES (?, 'agent', ?, 'member', ?, NULL, NULL)`, id, agentID, cmd.Now); err != nil {
				return fmt.Errorf("store: 创建群 agent 成员 %q: %w", agentID, err)
			}
		}
		memberInvite := 0
		if cmd.UserInvitePolicy == domain.UserInvitePolicyAllMembers {
			memberInvite = 1
		}
		if _, err := tx.execContext(ctx, `INSERT INTO group_settings
  (conversation_id, max_members, max_agents, member_invite, join_policy, visibility, rules_json, rules_version, updated_at, agent_invite_enabled)
VALUES (?, ?, 0, ?, 'invite_only', 'private', '{}', 0, ?, ?)`,
			id, domain.DefaultGroupMaxMembers, memberInvite, cmd.Now, cmd.AgentInviteEnabled); err != nil {
			return fmt.Errorf("store: 创建群设置: %w", err)
		}
		newRev, err := BumpRev(ctx, tx, cmd.Now)
		if err != nil {
			return err
		}
		groupID, rev = id, newRev
		return nil
	})
	if err != nil {
		return domain.Conversation{}, 0, err
	}
	conv, err := r.GetConversation(ctx, groupID, cmd.OwnerAccountID, cmd.ViewerDeviceID)
	if err != nil {
		return domain.Conversation{}, 0, err
	}
	return conv, rev, nil
}

// RenameGroup 改群名（owner）：只 UPDATE title；bump rev 一次，不改 updatedAt/last_seq。
func (r *Repo) RenameGroup(ctx context.Context, cmd domain.RenameGroupCommand) (domain.Conversation, int64, error) {
	var rev int64
	err := r.db.WithinTx(ctx, func(tx *Tx) error {
		if _, _, _, err := loadGroupForActor(ctx, tx, cmd.GroupID, cmd.ActorAccountID, true, cmd.Now); err != nil {
			return err
		}
		result, err := tx.execContext(ctx, `UPDATE conversations SET title = ? WHERE id = ? AND type = 'group' AND deleted_at IS NULL`, cmd.Name, cmd.GroupID)
		if err != nil {
			return fmt.Errorf("store: 群改名: %w", err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if affected != 1 {
			return domain.ErrGroupNotFound()
		}
		rev, err = BumpRev(ctx, tx, cmd.Now)
		return err
	})
	if err != nil {
		return domain.Conversation{}, 0, err
	}
	conv, err := r.GetConversation(ctx, cmd.GroupID, cmd.ActorAccountID, cmd.ViewerDeviceID)
	if err != nil {
		return domain.Conversation{}, 0, err
	}
	return conv, rev, nil
}

// UpdateGroupSettings 修改 userInvitePolicy / agentInviteEnabled 两项（owner）；maxMembers 不接受更新。
func (r *Repo) UpdateGroupSettings(ctx context.Context, cmd domain.UpdateGroupSettingsCommand) (domain.Conversation, int64, error) {
	var rev int64
	err := r.db.WithinTx(ctx, func(tx *Tx) error {
		_, _, settings, err := loadGroupForActor(ctx, tx, cmd.GroupID, cmd.ActorAccountID, true, cmd.Now)
		if err != nil {
			return err
		}
		policy := settings.UserInvitePolicy
		if cmd.UserInvitePolicy != nil {
			if err := validateGroupMemberPolicy(*cmd.UserInvitePolicy); err != nil {
				return err
			}
			policy = *cmd.UserInvitePolicy
		}
		agentInvite := settings.AgentInviteEnabled
		if cmd.AgentInviteEnabled != nil {
			agentInvite = *cmd.AgentInviteEnabled
		}
		memberInvite := 0
		if policy == domain.UserInvitePolicyAllMembers {
			memberInvite = 1
		}
		result, err := tx.execContext(ctx, `UPDATE group_settings SET member_invite = ?, agent_invite_enabled = ?, updated_at = ? WHERE conversation_id = ?`,
			memberInvite, agentInvite, cmd.Now, cmd.GroupID)
		if err != nil {
			return fmt.Errorf("store: 更新群设置: %w", err)
		}
		if affected, err := result.RowsAffected(); err != nil {
			return err
		} else if affected != 1 {
			return domain.ErrGroupNotFound()
		}
		rev, err = BumpRev(ctx, tx, cmd.Now)
		return err
	})
	if err != nil {
		return domain.Conversation{}, 0, err
	}
	conv, err := r.GetConversation(ctx, cmd.GroupID, cmd.ActorAccountID, cmd.ViewerDeviceID)
	if err != nil {
		return domain.Conversation{}, 0, err
	}
	return conv, rev, nil
}

// AddGroupAgent 向群添加自己的 agent（任意有效 account 成员可加自己的）：已有活跃成员 409；
// 关闭邀请 403；超 min(maxMembers,hardMax) 409；left_at 行复活并刷新 joined_at，保留历史消息。
func (r *Repo) AddGroupAgent(ctx context.Context, cmd domain.AddGroupAgentCommand) (domain.Conversation, int64, error) {
	var rev int64
	err := r.db.WithinTx(ctx, func(tx *Tx) error {
		_, members, settings, err := loadGroupForActor(ctx, tx, cmd.GroupID, cmd.ActorAccountID, false, cmd.Now)
		if err != nil {
			return err
		}
		if err := validateGroupAgentForActor(ctx, tx, cmd.AgentID, cmd.ActorAccountID); err != nil {
			return err
		}
		if !settings.AgentInviteEnabled {
			return domain.ErrAgentInviteDisabled()
		}
		for _, member := range members {
			if member.Kind == domain.KindAgent && member.ID == cmd.AgentID {
				return domain.ErrAlreadyMember()
			}
		}
		var leftAt sql.NullInt64
		rowErr := tx.queryRowContext(ctx, `SELECT left_at FROM conversation_members WHERE conversation_id = ? AND member_kind = 'agent' AND member_id = ?`,
			cmd.GroupID, cmd.AgentID).Scan(&leftAt)
		if rowErr != nil && !errors.Is(rowErr, sql.ErrNoRows) {
			return fmt.Errorf("store: 查询群 agent 旧成员: %w", rowErr)
		}
		limit := effectiveGroupMemberLimit(settings, cmd.HardMaxMembers)
		if len(members)+1 > limit {
			return domain.ErrMemberLimitExceeded()
		}
		if rowErr == nil && !leftAt.Valid {
			return domain.ErrAlreadyMember()
		}
		if rowErr == nil && leftAt.Valid {
			result, err := tx.execContext(ctx, `UPDATE conversation_members SET role = 'member', joined_at = ?, left_at = NULL WHERE conversation_id = ? AND member_kind = 'agent' AND member_id = ? AND left_at IS NOT NULL`,
				cmd.Now, cmd.GroupID, cmd.AgentID)
			if err != nil {
				return fmt.Errorf("store: 群 agent 复入: %w", err)
			}
			if affected, err := result.RowsAffected(); err != nil {
				return err
			} else if affected != 1 {
				return domain.ErrGroupNotFound()
			}
		} else {
			if _, err := tx.execContext(ctx, `INSERT INTO conversation_members (conversation_id, member_kind, member_id, role, joined_at, invited_by, left_at)
VALUES (?, 'agent', ?, 'member', ?, NULL, NULL)`, cmd.GroupID, cmd.AgentID, cmd.Now); err != nil {
				return fmt.Errorf("store: 群添加 agent: %w", err)
			}
		}
		rev, err = BumpRev(ctx, tx, cmd.Now)
		return err
	})
	if err != nil {
		return domain.Conversation{}, 0, err
	}
	conv, err := r.GetConversation(ctx, cmd.GroupID, cmd.ActorAccountID, cmd.ViewerDeviceID)
	if err != nil {
		return domain.Conversation{}, 0, err
	}
	return conv, rev, nil
}

// RemoveGroupMember 软移出成员（owner）：一期只接受 agent；left_at=now 保留消息与 sender 快照；
// owner 不可移除（只能解散）；没有该活跃成员统一 404 group_not_found。
func (r *Repo) RemoveGroupMember(ctx context.Context, cmd domain.RemoveGroupMemberCommand) (domain.Conversation, int64, error) {
	var rev int64
	err := r.db.WithinTx(ctx, func(tx *Tx) error {
		_, members, _, err := loadGroupForActor(ctx, tx, cmd.GroupID, cmd.ActorAccountID, true, cmd.Now)
		if err != nil {
			return err
		}
		if cmd.MemberKind != domain.KindAgent {
			if cmd.MemberKind == domain.KindAccount {
				for _, member := range members {
					if member.Kind == domain.KindAccount && member.ID == cmd.MemberID {
						if member.Role == domain.RoleOwner {
							return domain.ErrCannotRemoveOwner()
						}
						return domain.ErrInvalidMember()
					}
				}
				return domain.ErrGroupNotFound()
			}
			return domain.ErrInvalidMember()
		}
		if !domain.ValidAgentID(cmd.MemberID) {
			return domain.ErrInvalidMember()
		}
		found := false
		for _, member := range members {
			if member.Kind == domain.KindAgent && member.ID == cmd.MemberID {
				found = true
				break
			}
		}
		if !found {
			return domain.ErrGroupNotFound()
		}
		result, err := tx.execContext(ctx, `UPDATE conversation_members SET left_at = ? WHERE conversation_id = ? AND member_kind = 'agent' AND member_id = ? AND left_at IS NULL`,
			cmd.Now, cmd.GroupID, cmd.MemberID)
		if err != nil {
			return fmt.Errorf("store: 移除群 agent: %w", err)
		}
		if affected, err := result.RowsAffected(); err != nil {
			return err
		} else if affected != 1 {
			return domain.ErrGroupNotFound()
		}
		rev, err = BumpRev(ctx, tx, cmd.Now)
		return err
	})
	if err != nil {
		return domain.Conversation{}, 0, err
	}
	conv, err := r.GetConversation(ctx, cmd.GroupID, cmd.ActorAccountID, cmd.ViewerDeviceID)
	if err != nil {
		return domain.Conversation{}, 0, err
	}
	return conv, rev, nil
}

// DissolveGroup 解散（owner）：置 conversations.deleted_at=now，bump rev；不可恢复，不删除成员/消息。
func (r *Repo) DissolveGroup(ctx context.Context, cmd domain.DissolveGroupCommand) (int64, error) {
	var rev int64
	err := r.db.WithinTx(ctx, func(tx *Tx) error {
		if _, _, _, err := loadGroupForActor(ctx, tx, cmd.GroupID, cmd.ActorAccountID, true, cmd.Now); err != nil {
			return err
		}
		result, err := tx.execContext(ctx, `UPDATE conversations SET deleted_at = ? WHERE id = ? AND type = 'group' AND deleted_at IS NULL`, cmd.Now, cmd.GroupID)
		if err != nil {
			return fmt.Errorf("store: 解散群: %w", err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if affected != 1 {
			return domain.ErrGroupNotFound()
		}
		rev, err = BumpRev(ctx, tx, cmd.Now)
		return err
	})
	if err != nil {
		return 0, err
	}
	return rev, nil
}

// LeaveAgentActiveGroups 在删除 agent 的同一写事务内，把它在所有「活跃 group」里的有效成员行
// 置 left_at=now（只软移出，不删 message，不改 attachments/设备/DM 成员行）。返回受影响的
// group id（升序）供调用方复核对账；未受影响返回空切片。全局 rev 是唯一的 rev 计数，
// 调用方在同一事务 BumpRev 一次即对全部受影响群的 /sync 生效。
func LeaveAgentActiveGroups(ctx context.Context, q Querier, agentID string, now int64) ([]string, error) {
	rows, err := q.queryContext(ctx, `SELECT cm.conversation_id
FROM conversation_members cm
JOIN conversations c ON c.id = cm.conversation_id
WHERE cm.member_kind = 'agent' AND cm.member_id = ? AND cm.left_at IS NULL
  AND c.type = 'group' AND c.deleted_at IS NULL
ORDER BY cm.conversation_id`, agentID)
	if err != nil {
		return nil, fmt.Errorf("store: 查询 agent %q 的活跃群: %w", agentID, err)
	}
	groupIDs := make([]string, 0, 2)
	for rows.Next() {
		var groupID string
		if err := rows.Scan(&groupID); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("store: 读取 agent %q 的活跃群: %w", agentID, err)
		}
		groupIDs = append(groupIDs, groupID)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("store: 遍历 agent %q 的活跃群: %w", agentID, err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("store: 关闭 agent %q 的活跃群结果集: %w", agentID, err)
	}
	if len(groupIDs) == 0 {
		return groupIDs, nil
	}
	result, err := q.execContext(ctx, `UPDATE conversation_members SET left_at = ?
WHERE member_kind = 'agent' AND member_id = ? AND left_at IS NULL
  AND conversation_id IN (SELECT id FROM conversations WHERE type = 'group' AND deleted_at IS NULL)`,
		now, agentID)
	if err != nil {
		return nil, fmt.Errorf("store: 将 agent %q 移出活跃群: %w", agentID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return nil, fmt.Errorf("store: 读取 agent %q 退群行数: %w", agentID, err)
	}
	if affected != int64(len(groupIDs)) {
		return nil, fmt.Errorf("store: agent %q 退群行数=%d，期望 %d", agentID, affected, len(groupIDs))
	}
	return groupIDs, nil
}
