// 本文件是 agent 用例（创建/列表/详情/更新/软删/attach/detach），对应草案 §8.3–§8.4。
//
// 关键语义：
//   - agent 归 owner 账号所有，创建/更新/删除/详情仅 owner（app token）；harness 只作为承载者
//     读取自己承载的 agent（其它一律 404 agent_not_found）；
//   - attach 独占：同一 agent 至多一条 attached（数据库部分唯一索引兜底）；他 harness 抢占
//     409 agent_already_attached 且 details.currentHarnessId = 当前承载者（不自动迁移）；
//   - attach 幂等：同 harness 重复 attach 返回 duplicate:true 且不改 attachedAt；
//   - detach 授权 = 承载 harness 或 owner app（force）；detach 后保留会话成员、不删消息；
//     重复 detach 200 幂等 duplicate:true；
//   - 结构变化（创建/更新/软删/attach/detach）bump rev 并推 state。
package access

import (
	"context"
	"errors"

	"pod-server-go/internal/domain"
	"pod-server-go/internal/store"
)

// CreateAgent 实现 POST /agents（仅 app；成功 200，attachment 初始 null，05 §3.1）。
func (s *Service) CreateAgent(ctx context.Context, principal Principal, in CreateAgentInput) (AgentDTO, error) {
	if !principal.IsApp() {
		return AgentDTO{}, domain.ErrForbiddenRole()
	}
	name, err := NormalizeAgentName(in.Name)
	if err != nil {
		return AgentDTO{}, err
	}
	avatar, err := NormalizeAvatar(in.Avatar)
	if err != nil {
		return AgentDTO{}, err
	}
	visibility, err := NormalizeVisibility(in.Visibility)
	if err != nil {
		return AgentDTO{}, err
	}

	now := s.nowMillis()
	created := store.AgentRecord{
		OwnerAccountID: principal.AccountID,
		Name:           name,
		Avatar:         avatar,
		Visibility:     visibility,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	var rev int64
	txErr := s.db.WithinTx(ctx, func(tx *store.Tx) error {
		count, err := store.CountAgents(ctx, tx, principal.AccountID)
		if err != nil {
			return err
		}
		if count >= s.maxAgents {
			return domain.ErrAgentLimitReached()
		}
		agentID, err := store.NextID(ctx, tx, store.SeqAgent, now)
		if err != nil {
			return err
		}
		created.ID = agentID
		if err := store.CreateAgent(ctx, tx, &created); err != nil {
			return err
		}
		rev, err = store.BumpRev(ctx, tx, now)
		return err
	})
	if txErr != nil {
		return AgentDTO{}, mapAccessError(txErr)
	}
	s.runtime.StateChanged([]string{principal.AccountID}, rev)
	return s.agentView(ctx, created)
}

// ListAgents 实现 GET /agents（仅 app；只返回自己是 owner 的 agent，05 §3.2）。
func (s *Service) ListAgents(ctx context.Context, principal Principal) ([]AgentDTO, error) {
	if !principal.IsApp() {
		return nil, domain.ErrForbiddenRole()
	}
	agents, err := store.ListAgentsByOwner(ctx, s.db, principal.AccountID)
	if err != nil {
		return nil, domain.ErrInternal(err)
	}
	result := make([]AgentDTO, 0, len(agents))
	for _, agent := range agents {
		view, viewErr := s.agentView(ctx, agent)
		if viewErr != nil {
			return nil, viewErr
		}
		result = append(result, view)
	}
	return result, nil
}

// GetAgent 实现 GET /agents/{id}：
//   - owner app / 承载 harness → 完整 DTO；
//   - 其它可见者（R1 未接好友/群可见性）→ 404 agent_not_found（不泄露存在性）。
func (s *Service) GetAgent(ctx context.Context, principal Principal, agentID string) (AgentDTO, error) {
	agent, err := s.loadAgent(ctx, agentID)
	if err != nil {
		return AgentDTO{}, err
	}
	switch {
	case principal.IsApp():
		if agent.OwnerAccountID != principal.AccountID {
			return AgentDTO{}, domain.NewError(domain.CodeAgentNotFound, "agent 不存在").WithResource("agent")
		}
	case principal.IsHarness():
		ownID, ownErr := s.ownHarnessID(ctx, principal)
		if ownErr != nil {
			return AgentDTO{}, ownErr
		}
		attachment, attachErr := store.LatestAgentAttachment(ctx, s.db, agent.ID)
		if attachErr != nil {
			return AgentDTO{}, domain.ErrInternal(attachErr)
		}
		if attachment == nil || attachment.HarnessID != ownID || attachment.Status != AttachmentStatusAttached {
			return AgentDTO{}, domain.NewError(domain.CodeAgentNotFound, "agent 不存在").WithResource("agent")
		}
	default:
		return AgentDTO{}, domain.ErrForbiddenRole()
	}
	return s.agentView(ctx, *agent)
}

// PatchAgent 实现 PATCH /agents/{id}（仅 owner app；name/avatar/visibility 可改，05 §3.3）。
func (s *Service) PatchAgent(ctx context.Context, principal Principal, agentID string, in PatchAgentInput) (AgentDTO, error) {
	if !principal.IsApp() {
		return AgentDTO{}, domain.ErrForbiddenRole()
	}
	agent, err := s.loadAgent(ctx, agentID)
	if err != nil {
		return AgentDTO{}, err
	}
	if agent.OwnerAccountID != principal.AccountID {
		return AgentDTO{}, domain.ErrForbiddenOwner()
	}

	name := agent.Name
	if in.Name != nil {
		name, err = NormalizeAgentName(*in.Name)
		if err != nil {
			return AgentDTO{}, err
		}
	}
	avatar := agent.Avatar
	if in.Avatar != nil {
		avatar, err = NormalizeAvatar(*in.Avatar)
		if err != nil {
			return AgentDTO{}, err
		}
	}
	visibility := agent.Visibility
	if in.Visibility != nil {
		visibility, err = NormalizeVisibility(*in.Visibility)
		if err != nil {
			return AgentDTO{}, err
		}
	}

	now := s.nowMillis()
	var rev int64
	txErr := s.db.WithinTx(ctx, func(tx *store.Tx) error {
		if err := store.UpdateAgent(ctx, tx, agent.ID, name, avatar, visibility, now); err != nil {
			return err
		}
		var bumpErr error
		rev, bumpErr = store.BumpRev(ctx, tx, now)
		return bumpErr
	})
	if txErr != nil {
		return AgentDTO{}, mapAccessError(txErr)
	}
	agent.Name, agent.Avatar, agent.Visibility = name, avatar, visibility
	agent.UpdatedAt = now
	s.runtime.StateChanged([]string{agent.OwnerAccountID}, rev)
	return s.agentView(ctx, *agent)
}

// DeleteAgent 实现 DELETE /agents/{id}（仅 owner；只软删 agent，M4 契约 §3.2 / 05 §3.4 修订）：
//   - 只把 agents.deleted_at/updated_at 置位（agentId 不复用），保留历史消息与 sender 快照；
//   - 同一事务把它在所有活跃 group 的成员行置 left_at=now（自动退群；不删历史消息、不动 DM 成员行）；
//     本次唯一 global rev bump 即覆盖全部受影响群（无 per-group rev），/sync diff 带出 members 变化；
//   - **不** detach、不改 agent_attachments（旧登记保留），**不**通知 harness（无 agents_changed/state
//     到 harness 订阅集），不动 harness 连接、设备/凭证/桥接；同一 harness 承载的其它 agent 照常；
//   - 仅 bump 账号 rev 并只向 app 连接推 state，让其他 app 设备刷新 agent 列表（harness 不收到
//     agents_changed 或 state）；
//   - 已删 agent 的后续读取由 loadAgent 过滤（GetAgent/ListAgents 404/不可见），DM 只读由 domain
//     conversationReadOnly 依 GetAgent 判定；承载仅随吊销 harness 设备/purge 或删除 harness 解除。
func (s *Service) DeleteAgent(ctx context.Context, principal Principal, agentID string) (string, int64, error) {
	if !principal.IsApp() {
		return "", 0, domain.ErrForbiddenRole()
	}
	agent, err := s.loadAgent(ctx, agentID)
	if err != nil {
		return "", 0, err
	}
	if agent.OwnerAccountID != principal.AccountID {
		return "", 0, domain.ErrForbiddenOwner()
	}

	now := s.nowMillis()
	var rev int64
	var leftGroupIDs []string
	txErr := s.db.WithinTx(ctx, func(tx *store.Tx) error {
		if err := store.SoftDeleteAgent(ctx, tx, agent.ID, now); err != nil {
			return err
		}
		var leaveErr error
		leftGroupIDs, leaveErr = store.LeaveAgentActiveGroups(ctx, tx, agent.ID, now)
		if leaveErr != nil {
			return leaveErr
		}
		rev, err = store.BumpRev(ctx, tx, now)
		return err
	})
	if txErr != nil {
		return "", 0, mapAccessError(txErr)
	}
	s.runtime.AppStateChanged([]string{agent.OwnerAccountID}, rev)
	s.log.Info("access.agent.delete", "account_id", agent.OwnerAccountID, "agent_id", agent.ID,
		"attachment_kept", true, "left_group_count", len(leftGroupIDs), "left_groups", leftGroupIDs)
	return agent.ID, now, nil
}

// AttachAgent 实现 POST /agents/{id}/attach（仅 harnessToken；独占/幂等，05 §4.2）。
// 返回的 bool 表示幂等命中（duplicate:true，不改 attachedAt、不 bump rev）。
func (s *Service) AttachAgent(ctx context.Context, principal Principal, agentID string) (AgentDTO, bool, error) {
	if !principal.IsHarness() {
		return AgentDTO{}, false, domain.ErrForbiddenRole()
	}
	harnessID, err := s.ownHarnessID(ctx, principal)
	if err != nil {
		return AgentDTO{}, false, err
	}
	agent, err := s.loadAgent(ctx, agentID)
	if err != nil {
		return AgentDTO{}, false, err
	}
	if agent.OwnerAccountID != principal.AccountID {
		return AgentDTO{}, false, domain.ErrForbiddenOwner()
	}

	now := s.nowMillis()
	var duplicate bool
	var rev int64
	txErr := s.db.WithinTx(ctx, func(tx *store.Tx) error {
		current, err := store.GetAgentRecord(ctx, tx, agent.ID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return domain.NewError(domain.CodeAgentNotFound, "agent 不存在").WithResource("agent")
			}
			return err
		}
		if current.DeletedAt != nil {
			return domain.NewError(domain.CodeAgentNotFound, "agent 不存在").WithResource("agent")
		}
		attachment, err := store.LatestAgentAttachment(ctx, tx, agent.ID)
		if err != nil {
			return err
		}
		if attachment != nil && attachment.Status == AttachmentStatusAttached {
			if attachment.HarnessID != harnessID {
				return domain.ErrAgentAlreadyAttached(attachment.HarnessID)
			}
			duplicate = true
			return nil
		}
		if err := store.InsertAgentAttachment(ctx, tx, agent.ID, harnessID, now); err != nil {
			return err
		}
		rev, err = store.BumpRev(ctx, tx, now)
		return err
	})
	if txErr != nil {
		return AgentDTO{}, false, mapAccessError(txErr)
	}
	if !duplicate {
		s.notifyHarnessAgentsChanged(ctx, harnessID, agent.OwnerAccountID, rev)
	}
	view, viewErr := s.agentView(ctx, *agent)
	if viewErr != nil {
		return AgentDTO{}, false, viewErr
	}
	return view, duplicate, nil
}

// DetachAgent 实现 POST /agents/{id}/detach（承载 harness 或 owner force；05 §4.3）。
// 返回的 bool 表示幂等命中（重复 detach）。
func (s *Service) DetachAgent(ctx context.Context, principal Principal, agentID string) (AgentDTO, bool, error) {
	agent, err := s.loadAgent(ctx, agentID)
	if err != nil {
		return AgentDTO{}, false, err
	}
	var carrierHarnessID string
	switch {
	case principal.IsApp():
		if agent.OwnerAccountID != principal.AccountID {
			return AgentDTO{}, false, domain.ErrForbiddenOwner()
		}
	case principal.IsHarness():
		ownID, ownErr := s.ownHarnessID(ctx, principal)
		if ownErr != nil {
			return AgentDTO{}, false, ownErr
		}
		attachment, attachErr := store.LatestAgentAttachment(ctx, s.db, agent.ID)
		if attachErr != nil {
			return AgentDTO{}, false, domain.ErrInternal(attachErr)
		}
		if attachment == nil || attachment.HarnessID != ownID {
			return AgentDTO{}, false, domain.ErrForbiddenOwner()
		}
		carrierHarnessID = attachment.HarnessID
	default:
		return AgentDTO{}, false, domain.ErrForbiddenRole()
	}

	now := s.nowMillis()
	duplicate := false
	var detachedHarnessID string
	var rev int64
	txErr := s.db.WithinTx(ctx, func(tx *store.Tx) error {
		current, err := store.LatestAgentAttachment(ctx, tx, agent.ID)
		if err != nil {
			return err
		}
		if current == nil || current.Status != AttachmentStatusAttached {
			duplicate = true
			return nil
		}
		if principal.IsHarness() && current.HarnessID != carrierHarnessID {
			return domain.ErrForbiddenOwner()
		}
		if err := store.DetachAgentAttachment(ctx, tx, current.ID, now); err != nil {
			return err
		}
		detachedHarnessID = current.HarnessID
		rev, err = store.BumpRev(ctx, tx, now)
		return err
	})
	if txErr != nil {
		return AgentDTO{}, false, mapAccessError(txErr)
	}
	if !duplicate && detachedHarnessID != "" {
		s.notifyHarnessAgentsChanged(ctx, detachedHarnessID, agent.OwnerAccountID, rev)
	}
	view, viewErr := s.agentView(ctx, *agent)
	if viewErr != nil {
		return AgentDTO{}, false, viewErr
	}
	return view, duplicate, nil
}

// loadAgent 读取未软删 agent；不存在/已删统一 404 agent_not_found（不泄露存在性）。
func (s *Service) loadAgent(ctx context.Context, agentID string) (*store.AgentRecord, error) {
	agent, err := store.GetAgentRecord(ctx, s.db, agentID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, domain.NewError(domain.CodeAgentNotFound, "agent 不存在").WithResource("agent")
		}
		return nil, domain.ErrInternal(err)
	}
	if agent.DeletedAt != nil {
		return nil, domain.NewError(domain.CodeAgentNotFound, "agent 不存在").WithResource("agent")
	}
	return agent, nil
}

// agentView 把 store agent 行映射为完整 DTO（attachment 最近一条、online 组合判定）。
func (s *Service) agentView(ctx context.Context, agent store.AgentRecord) (AgentDTO, error) {
	return s.agentViewWith(ctx, s.db, agent)
}

// agentViewWith 与 agentView 相同，但在给定的 Querier 上读取 attachment/harness（供 /sync 读快照用）。
func (s *Service) agentViewWith(ctx context.Context, q store.Querier, agent store.AgentRecord) (AgentDTO, error) {
	view := AgentDTO{
		AgentID:        agent.ID,
		OwnerAccountID: agent.OwnerAccountID,
		Name:           agent.Name,
		Avatar:         agent.Avatar,
		Visibility:     agent.Visibility,
		CreatedAt:      agent.CreatedAt,
		DeletedAt:      agent.DeletedAt,
	}
	attachment, err := store.LatestAgentAttachment(ctx, q, agent.ID)
	if err != nil {
		return AgentDTO{}, domain.ErrInternal(err)
	}
	if attachment == nil {
		return view, nil
	}
	view.Attachment = &AgentAttachmentDTO{
		HarnessID:  attachment.HarnessID,
		Status:     attachment.Status,
		AttachedAt: attachment.AttachedAt,
		DetachedAt: attachment.DetachedAt,
	}
	if attachment.Status != AttachmentStatusAttached {
		return view, nil
	}
	harness, harnessErr := store.GetHarness(ctx, q, attachment.HarnessID)
	if harnessErr != nil {
		if errors.Is(harnessErr, store.ErrNotFound) {
			return view, nil
		}
		return AgentDTO{}, domain.ErrInternal(harnessErr)
	}
	view.Online = s.harnessOnline(harness)
	return view, nil
}

// notifyHarnessAgentsChanged 提交后刷新 harness 订阅集并推 state（attach/detach 共用）。
func (s *Service) notifyHarnessAgentsChanged(ctx context.Context, harnessID, accountID string, rev int64) {
	agentIDs, err := store.ListHarnessAgents(ctx, s.db, harnessID)
	if err != nil {
		s.log.Warn("access.list_harness_agents_fail", "harness_id", harnessID, "err", err)
		agentIDs = nil
	}
	s.runtime.HarnessAgentsChanged(harnessID, agentIDs, []string{accountID})
	s.runtime.StateChanged([]string{accountID}, rev)
}
