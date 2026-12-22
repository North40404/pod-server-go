package domain

import (
	"context"
	"strings"
	"unicode"
	"unicode/utf8"
)

// 群聊一期领域用例（group-chat-contract v1）：
//   - 只做 app 角色门禁、群名/设置形状标准化与事件回调；成员/owner/agent-owner/人数上限的唯一判定
//     在同一写事务的 GroupRepo 内完成（access/server 唯一权限点）。
//   - 群复用现有 conversation/message/seq/read/unread/sync；不新增群专用消息/窗口/未读逻辑。
//   - 群路径不读取 agent visibility：agent 校验只看 owner_account_id + deleted_at。

// GroupService 是群聊结构用例服务。
type GroupService struct {
	groups         GroupRepo
	now            Clock
	emit           EventHandler
	hardMaxMembers int
}

// GroupOption 是 GroupService 的可选注入项。
type GroupOption func(*GroupService)

// WithGroupClock 注入时钟（测试固定时间用）。
func WithGroupClock(now Clock) GroupOption {
	return func(s *GroupService) { s.now = now }
}

// WithGroupEvents 注入结构变化事件回调（成功提交后发 state{rev_changed}）。
func WithGroupEvents(emit EventHandler) GroupOption {
	return func(s *GroupService) { s.emit = emit }
}

// WithGroupHardMaxMembers 设置服务端群成员硬上限（默认 200；<=0 用默认）。
func WithGroupHardMaxMembers(limit int) GroupOption {
	return func(s *GroupService) { s.hardMaxMembers = limit }
}

// NewGroupService 构造群聊服务。
func NewGroupService(groups GroupRepo, opts ...GroupOption) *GroupService {
	service := &GroupService{groups: groups, hardMaxMembers: DefaultGroupHardMaxMembers}
	for _, opt := range opts {
		opt(service)
	}
	if service.hardMaxMembers <= 0 {
		service.hardMaxMembers = DefaultGroupHardMaxMembers
	}
	return service
}

// CreateGroup 建群：请求者 account 为唯一 owner；agentIds 为可选的自有 agent id（去重）。
func (s *GroupService) CreateGroup(ctx context.Context, identity Identity, in CreateGroupInput) (Conversation, error) {
	if !identity.IsApp() {
		return Conversation{}, ErrForbiddenRole()
	}
	name, err := NormalizeGroupName(in.Name)
	if err != nil {
		return Conversation{}, err
	}
	agentIDs, err := normalizeGroupAgentIDs(in.AgentIDs)
	if err != nil {
		return Conversation{}, err
	}
	policy := UserInvitePolicyOwnerOnly
	agentInvite := true
	if in.Settings.UserInvitePolicy != nil {
		if !validUserInvitePolicy(*in.Settings.UserInvitePolicy) {
			return Conversation{}, NewError(CodeInvalidRequest, "userInvitePolicy 只能是 owner_only 或 all_members").WithField("userInvitePolicy")
		}
		policy = *in.Settings.UserInvitePolicy
	}
	if in.Settings.AgentInviteEnabled != nil {
		agentInvite = *in.Settings.AgentInviteEnabled
	}
	if len(agentIDs) > 0 && !agentInvite {
		return Conversation{}, ErrAgentInviteDisabled()
	}
	hardMax := s.hardMaxMembers
	effectiveLimit := DefaultGroupMaxMembers
	if hardMax < effectiveLimit {
		effectiveLimit = hardMax
	}
	if 1+len(agentIDs) > effectiveLimit {
		return Conversation{}, ErrMemberLimitExceeded()
	}
	now := s.now.NowMillis()
	conv, rev, err := s.groups.CreateGroup(ctx, CreateGroupCommand{
		OwnerAccountID:     identity.AccountID,
		ViewerDeviceID:     identity.DeviceID,
		Name:               name,
		AgentIDs:           agentIDs,
		UserInvitePolicy:   policy,
		AgentInviteEnabled: agentInvite,
		MaxMembers:         DefaultGroupMaxMembers,
		HardMaxMembers:     hardMax,
		Now:                now,
	})
	if err != nil {
		return Conversation{}, err
	}
	s.emitState(accountTargets(conv.Members), conv.ConversationID, rev, now)
	return conv, nil
}

// RenameGroup 修改群名（owner）。name 校验与建群同口径。
func (s *GroupService) RenameGroup(ctx context.Context, identity Identity, groupID, rawName string) (Conversation, error) {
	if !identity.IsApp() {
		return Conversation{}, ErrForbiddenRole()
	}
	name, err := NormalizeGroupName(rawName)
	if err != nil {
		return Conversation{}, err
	}
	now := s.now.NowMillis()
	conv, rev, err := s.groups.RenameGroup(ctx, RenameGroupCommand{
		GroupID: groupID, ActorAccountID: identity.AccountID, ViewerDeviceID: identity.DeviceID,
		Name: name, Now: now,
	})
	if err != nil {
		return Conversation{}, err
	}
	s.emitState(accountTargets(conv.Members), conv.ConversationID, rev, now)
	return conv, nil
}

// UpdateGroupSettings 修改两项可写设置（owner）。maxMembers 本期不可改。
func (s *GroupService) UpdateGroupSettings(ctx context.Context, identity Identity, groupID string, patch GroupSettingsPatch) (Conversation, error) {
	if !identity.IsApp() {
		return Conversation{}, ErrForbiddenRole()
	}
	if patch.UserInvitePolicy == nil && patch.AgentInviteEnabled == nil {
		return Conversation{}, NewError(CodeInvalidRequest, "至少提供一项群设置").WithField("settings")
	}
	if patch.UserInvitePolicy != nil && !validUserInvitePolicy(*patch.UserInvitePolicy) {
		return Conversation{}, NewError(CodeInvalidRequest, "userInvitePolicy 只能是 owner_only 或 all_members").WithField("userInvitePolicy")
	}
	now := s.now.NowMillis()
	conv, rev, err := s.groups.UpdateGroupSettings(ctx, UpdateGroupSettingsCommand{
		GroupID: groupID, ActorAccountID: identity.AccountID, ViewerDeviceID: identity.DeviceID,
		UserInvitePolicy: patch.UserInvitePolicy, AgentInviteEnabled: patch.AgentInviteEnabled, Now: now,
	})
	if err != nil {
		return Conversation{}, err
	}
	s.emitState(accountTargets(conv.Members), conv.ConversationID, rev, now)
	return conv, nil
}

// AddGroupAgent 由有效 account 成员添加自己的 agent（owner 也是有效成员）。
func (s *GroupService) AddGroupAgent(ctx context.Context, identity Identity, groupID, agentID string) (Conversation, error) {
	if !identity.IsApp() {
		return Conversation{}, ErrForbiddenRole()
	}
	if !ValidAgentID(agentID) {
		return Conversation{}, ErrInvalidMember()
	}
	now := s.now.NowMillis()
	conv, rev, err := s.groups.AddGroupAgent(ctx, AddGroupAgentCommand{
		GroupID: groupID, ActorAccountID: identity.AccountID, ViewerDeviceID: identity.DeviceID,
		AgentID: agentID, HardMaxMembers: s.hardMaxMembers, Now: now,
	})
	if err != nil {
		return Conversation{}, err
	}
	s.emitState(accountTargets(conv.Members), conv.ConversationID, rev, now)
	return conv, nil
}

// RemoveGroupMember 移除成员的 owner 操作；第一期只允许移除 agent（owner 不可移除，只能解散）。
func (s *GroupService) RemoveGroupMember(ctx context.Context, identity Identity, groupID, memberKind, memberID string) (Conversation, error) {
	if !identity.IsApp() {
		return Conversation{}, ErrForbiddenRole()
	}
	now := s.now.NowMillis()
	conv, rev, err := s.groups.RemoveGroupMember(ctx, RemoveGroupMemberCommand{
		GroupID: groupID, ActorAccountID: identity.AccountID, ViewerDeviceID: identity.DeviceID,
		MemberKind: memberKind, MemberID: memberID, Now: now,
	})
	if err != nil {
		return Conversation{}, err
	}
	s.emitState(accountTargets(conv.Members), conv.ConversationID, rev, now)
	return conv, nil
}

// DissolveGroup 解散（owner；不可恢复）；之后所有会话/消息路径按不存在处理。
func (s *GroupService) DissolveGroup(ctx context.Context, identity Identity, groupID string) error {
	if !identity.IsApp() {
		return ErrForbiddenRole()
	}
	now := s.now.NowMillis()
	rev, err := s.groups.DissolveGroup(ctx, DissolveGroupCommand{
		GroupID: groupID, ActorAccountID: identity.AccountID, Now: now,
	})
	if err != nil {
		return err
	}
	// 一期只有一个 owner account；解散提交后按该账号的连接推 state（不新增 group 专用通知通道）。
	s.emitState([]string{identity.AccountID}, groupID, rev, now)
	return nil
}

// emitState 发送与其它结构变更同形的 state{rev_changed} 事件（账号 app 连接；不新增群专用通道）。
func (s *GroupService) emitState(accountIDs []string, conversationID string, rev, at int64) {
	if s.emit == nil || len(accountIDs) == 0 {
		return
	}
	s.emit.emit(Event{
		Kind:           EventStateChanged,
		ConversationID: conversationID,
		Rev:            rev,
		Reason:         "rev_changed",
		At:             at,
		Targets:        EventTargets{AccountIDs: accountIDs},
	})
}

// NormalizeGroupName 校验并返回 trim 后的群名：1–40 Unicode 码点，不能含控制字符。
// 群名是结构输入，服务端唯一校验；客户端只可做轻量提示。
func NormalizeGroupName(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	if name == "" || utf8.RuneCountInString(name) > 40 {
		return "", ErrInvalidGroupName()
	}
	for _, char := range name {
		if unicode.IsControl(char) {
			return "", ErrInvalidGroupName()
		}
	}
	return name, nil
}

func validUserInvitePolicy(policy string) bool {
	return policy == UserInvitePolicyOwnerOnly || policy == UserInvitePolicyAllMembers
}

// normalizeGroupAgentIDs 校验 agent ID 形状并稳定去重（保留首次出现顺序，不把重复当错）。
func normalizeGroupAgentIDs(ids []string) ([]string, error) {
	if len(ids) == 0 {
		return []string{}, nil
	}
	seen := make(map[string]struct{}, len(ids))
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if !ValidAgentID(id) {
			return nil, ErrInvalidMember()
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out, nil
}
