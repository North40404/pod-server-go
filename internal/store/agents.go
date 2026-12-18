package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"pod-server-go/internal/domain"
)

// 本文件是 agent / 承载关系的只读查询（R1 单账号 + 自有 agent）：
//   - GetAgent：dm_agent 创建时的存在/可见性校验依据（已删除按不存在处理）；
//   - GetAgentAttachment：harness 以 asAgentId 发送时的「已 attach 到本 harness」校验；
//   - ListAgentBindings：事件扇出目标（会话内 attached agent → 承载 harness）。
//
// agent/harness 的写路径（创建/attach/detach）属 P1-B2 其它任务（auth/harness 纵切），
// 本文件只提供会话/消息用例所需的读取面。

// GetAgent 读取未删除的 agent。
func (r *Repo) GetAgent(ctx context.Context, agentID string) (domain.Agent, error) {
	var agent domain.Agent
	err := r.db.queryRowContext(ctx, `
SELECT id, owner_account_id, name, avatar, visibility
FROM agents
WHERE id = ? AND deleted_at IS NULL`, agentID).
		Scan(&agent.ID, &agent.OwnerAccountID, &agent.Name, &agent.Avatar, &agent.Visibility)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Agent{}, notFound(fmt.Errorf("store: agent %q 不存在", agentID))
	}
	if err != nil {
		return domain.Agent{}, fmt.Errorf("store: 查询 agent %q: %w", agentID, err)
	}
	return agent, nil
}

// GetAgentAttachment 读取 agent 最近一条承载关系（含 detached 历史）。
func (r *Repo) GetAgentAttachment(ctx context.Context, agentID string) (domain.AgentAttachment, error) {
	var attachment domain.AgentAttachment
	err := r.db.queryRowContext(ctx, `
SELECT agent_id, harness_id, status, attached_at
FROM agent_attachments
WHERE agent_id = ?
ORDER BY attached_at DESC, id DESC
LIMIT 1`, agentID).
		Scan(&attachment.AgentID, &attachment.HarnessID, &attachment.Status, &attachment.AttachedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.AgentAttachment{}, notFound(fmt.Errorf("store: agent %q 无承载记录", agentID))
	}
	if err != nil {
		return domain.AgentAttachment{}, fmt.Errorf("store: 查询 agent %q 承载关系: %w", agentID, err)
	}
	return attachment, nil
}

// ListAgentBindings 返回会话内当前 agent 成员中处于 attached 的承载关系（事件扇出目标）。
func (r *Repo) ListAgentBindings(ctx context.Context, conversationID string) ([]domain.AgentBinding, error) {
	rows, err := r.db.queryContext(ctx, `
SELECT cm.member_id, aa.harness_id, ag.owner_account_id
FROM conversation_members cm
JOIN agent_attachments aa ON aa.agent_id = cm.member_id AND aa.status = 'attached'
JOIN agents ag ON ag.id = cm.member_id AND ag.deleted_at IS NULL
WHERE cm.conversation_id = ? AND cm.member_kind = 'agent' AND cm.left_at IS NULL
ORDER BY cm.member_id ASC`, conversationID)
	if err != nil {
		return nil, fmt.Errorf("store: 查询会话 %q agent 承载关系: %w", conversationID, err)
	}
	defer func() { _ = rows.Close() }()
	bindings := make([]domain.AgentBinding, 0, 2)
	for rows.Next() {
		var binding domain.AgentBinding
		if err := rows.Scan(&binding.AgentID, &binding.HarnessID, &binding.AccountID); err != nil {
			return nil, fmt.Errorf("store: 读取会话 %q agent 承载关系: %w", conversationID, err)
		}
		bindings = append(bindings, binding)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: 遍历会话 %q agent 承载关系: %w", conversationID, err)
	}
	return bindings, nil
}
