package domain

import (
	"context"
	"errors"
)

// 本文件是会话用例（草案 §4.1）：
//   - POST /conversations：R1 支持 dm_agent（单账号 + 自有 agent）；dm_user 的好友准入属 R2/02，
//     当前按协议对未接入的好友判定返回 403 dm_not_allowed 占位（TODO R2）。
//   - GET /conversations（仅 app）、GET /conversations/{id}（成员，app/harness 均可）。
//
// 幂等：dm_agent 以 dm_key=(accountId:agentId) 唯一；并发创建由 store 的 BEGIN IMMEDIATE +
// 唯一索引收敛，后到者返回既有会话 created=false（草案 §4.1/N2 #3，成功 200）。
// 结构变化（创建）bump rev 并回调 state{rev_changed} 事件；命中已有不 bump、不回调。

// ConversationService 是会话用例服务。
type ConversationService struct {
	conversations ConversationRepo
	agents        AgentRepo
	emit          EventHandler
	now           Clock
}

// ConversationOption 是 ConversationService 的可选注入项。
type ConversationOption func(*ConversationService)

// WithConversationClock 注入时钟（测试固定时间用）。
func WithConversationClock(now Clock) ConversationOption {
	return func(s *ConversationService) { s.now = now }
}

// WithConversationEvents 注入事件回调（SSE 集成任务接）。
func WithConversationEvents(emit EventHandler) ConversationOption {
	return func(s *ConversationService) { s.emit = emit }
}

// NewConversationService 构造会话服务。
func NewConversationService(conversations ConversationRepo, agents AgentRepo, opts ...ConversationOption) *ConversationService {
	service := &ConversationService{conversations: conversations, agents: agents}
	for _, opt := range opts {
		opt(service)
	}
	return service
}

// Create 创建会话：仅 app 可调用（harness → 403 forbidden_role）。
func (s *ConversationService) Create(ctx context.Context, identity Identity, in CreateConversationInput) (Conversation, bool, error) {
	if !identity.IsApp() {
		return Conversation{}, false, ErrForbiddenRole()
	}
	now := s.now.NowMillis()
	switch in.Type {
	case ConversationDMAgent:
		return s.createDMAgent(ctx, identity, in, now)
	case ConversationDMUser:
		return s.createDMUser(identity, in)
	case ConversationGroup:
		return Conversation{}, false, NewError(CodeInvalidType, "群会话请使用 /groups 端点").WithField("type")
	default:
		return Conversation{}, false, NewError(CodeInvalidType, "会话类型非法").WithField("type")
	}
}

// createDMAgent 创建/复用 (account, agent) 私聊。
func (s *ConversationService) createDMAgent(ctx context.Context, identity Identity, in CreateConversationInput, now int64) (Conversation, bool, error) {
	if in.AgentID == "" {
		return Conversation{}, false, NewError(CodeInvalidRequest, "缺少 agentId").WithField("agentId")
	}
	if !ValidAgentID(in.AgentID) {
		return Conversation{}, false, NewError(CodeInvalidRequest, "agentId 非法").WithField("agentId")
	}
	agent, err := s.agents.GetAgent(ctx, in.AgentID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return Conversation{}, false, NewError(CodeAgentNotFound, "agent 不存在").WithField("agentId")
		}
		return Conversation{}, false, ErrInternal(err)
	}
	// 可见性门（草案 §7.3）：owner 本人恒通过。非 owner 的 friends/group 可见性与
	// agent_grants.allowDm 判定属 R2/P4（本批不接好友/grants 仓储），当前一律 403。
	if agent.OwnerAccountID != identity.AccountID {
		return Conversation{}, false, NewError(CodeAgentVisibilityDenied, "agent 不可见或不允许私聊").WithField("agentId")
	}

	cmd := CreateConversationCommand{
		Type:      ConversationDMAgent,
		Title:     agent.Name,
		Avatar:    agent.Avatar,
		DMKey:     identity.AccountID + ":" + in.AgentID,
		CreatedBy: identity.AccountID,
		Members: []ConversationMember{
			{Kind: KindAccount, ID: identity.AccountID, Role: RoleMember, JoinedAt: now},
			{Kind: KindAgent, ID: in.AgentID, Role: RoleMember, JoinedAt: now},
		},
		Now:             now,
		ViewerAccountID: identity.AccountID,
		ViewerDeviceID:  identity.DeviceID,
	}
	conv, created, rev, err := s.conversations.CreateConversation(ctx, cmd)
	if err != nil {
		return Conversation{}, false, ErrInternal(err)
	}
	if !created {
		// 已有会话：不 bump rev、不推 state（草案 §4.1 / fixtures create-dm-agent-idempotent）。
		return conv, false, nil
	}
	s.emitStateChanged(ctx, conv, rev, now)
	return conv, true, nil
}

// createDMUser 是 dm_user 创建占位：好友准入（accepted + 双向未拉黑）与 R1/R2 的复用策略
// 属 R2（02）当前未接仓储，为避免绕过好友门先统一按协议返回 403 dm_not_allowed。
// TODO(R2)：接入 friendships 仓储后改为「非好友 403 dm_not_allowed / 好友创建或复用」。
func (s *ConversationService) createDMUser(identity Identity, in CreateConversationInput) (Conversation, bool, error) {
	if in.PeerAccountID == "" || !ValidAccountID(in.PeerAccountID) {
		return Conversation{}, false, NewError(CodeInvalidPeer, "peerAccountId 非法").WithField("peerAccountId")
	}
	if in.PeerAccountID == identity.AccountID {
		return Conversation{}, false, NewError(CodeInvalidPeer, "不能与自己创建私聊").WithField("peerAccountId")
	}
	return Conversation{}, false, NewError(CodeDMNotAllowed, "仅好友之间可以发起私聊").WithField("peerAccountId")
}

// Get 读取会话详情：成员才可读；不存在/不可见/非成员统一 404 conversation_not_found（B13）。
func (s *ConversationService) Get(ctx context.Context, identity Identity, conversationID string) (Conversation, error) {
	if !ValidConversationID(conversationID) {
		return Conversation{}, ErrInvalidConversationID()
	}
	conv, err := s.conversations.GetConversation(ctx, conversationID, identity.AccountID, identity.DeviceID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return Conversation{}, ErrConversationNotFound()
		}
		return Conversation{}, ErrInternal(err)
	}
	visible, err := s.canRead(ctx, identity, conv)
	if err != nil {
		return Conversation{}, ErrInternal(err)
	}
	if !visible {
		return Conversation{}, ErrConversationNotFound()
	}
	return conv, nil
}

// List 返回当前账号的会话摘要：仅 app（harness 不提供列表，03 §13）；按 updatedAt 降序、
// conversationId 升序做不透明游标分页（limit 默认 50、上限 200）。
func (s *ConversationService) List(ctx context.Context, identity Identity, query ListConversationsQuery) (ConversationPage, error) {
	if !identity.IsApp() {
		return ConversationPage{}, ErrForbiddenRole()
	}
	limit, ok := normalizeLimit(query.Limit)
	if !ok {
		return ConversationPage{}, ErrInvalidLimit()
	}
	cursor, err := DecodeConversationCursor(query.Cursor)
	if err != nil {
		return ConversationPage{}, ErrInvalidCursor()
	}
	conversations, hasMore, err := s.conversations.ListConversations(ctx, identity.AccountID, identity.DeviceID, cursor, limit)
	if err != nil {
		return ConversationPage{}, ErrInternal(err)
	}
	if conversations == nil {
		conversations = []Conversation{}
	}
	var next *string
	if hasMore && len(conversations) > 0 {
		last := conversations[len(conversations)-1]
		encoded := ConversationCursor{UpdatedAt: last.UpdatedAt, ID: last.ConversationID}.Encode()
		if encoded != "" {
			next = &encoded
		}
	}
	return ConversationPage{Conversations: conversations, NextCursor: next}, nil
}

// canRead 判断请求者是否可读该会话：
//   - app：必须是 account 成员（B13：非成员按 404，不用 403 not_member）；
//   - harness：必须存在「其承载且为会话成员」的 agent（03 §1.2/§13）。
func (s *ConversationService) canRead(ctx context.Context, identity Identity, conv Conversation) (bool, error) {
	switch {
	case identity.IsApp():
		return containsMember(conv.Members, KindAccount, identity.AccountID), nil
	case identity.IsHarness():
		if identity.HarnessID == "" {
			return false, nil
		}
		bindings, err := s.agents.ListAgentBindings(ctx, conv.ConversationID)
		if err != nil {
			return false, err
		}
		for _, binding := range bindings {
			if binding.HarnessID == identity.HarnessID {
				return true, nil
			}
		}
		return false, nil
	default:
		return false, nil
	}
}

// emitStateChanged 在会话创建提交后回调 state{rev_changed}：目标 = 会话 account 成员 +
// 会话内 agent 所属账号（app+harness 连接，草案 §5.2/§9.2）。
func (s *ConversationService) emitStateChanged(ctx context.Context, conv Conversation, rev, at int64) {
	if s.emit == nil {
		return
	}
	targets := EventTargets{AccountIDs: accountTargets(conv.Members)}
	if bindings, err := s.agents.ListAgentBindings(ctx, conv.ConversationID); err == nil {
		targets.Agents = bindings
		for _, binding := range bindings {
			targets.AccountIDs = appendUniqueString(targets.AccountIDs, binding.AccountID)
		}
	}
	s.emit.emit(Event{
		Kind:           EventStateChanged,
		ConversationID: conv.ConversationID,
		Rev:            rev,
		Reason:         "rev_changed",
		At:             at,
		Targets:        targets,
	})
}

// accountTargets 提取会话 account 成员（去重、保持顺序），用于事件扇出。
func accountTargets(members []ConversationMember) []string {
	targets := make([]string, 0, len(members))
	for _, member := range members {
		if member.Kind != KindAccount {
			continue
		}
		targets = appendUniqueString(targets, member.ID)
	}
	return targets
}

// appendUniqueString 在不存在时追加（个人规模列表，线性扫描足够）。
func appendUniqueString(values []string, value string) []string {
	for _, existing := range values {
		if existing == value {
			return values
		}
	}
	return append(values, value)
}
