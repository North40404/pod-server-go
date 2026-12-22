// 本文件是群聊一期管理端点（group-chat-contract v1 第4节）：只做 DTO 解码/编码与错误信封映射，
// 业务判定（app 角色、owner、成员/agent-owner/上限、rev）在 domain.GroupService/store 的事务内。
//
//	POST   /groups
//	PATCH  /groups/{gid}
//	PATCH  /groups/{gid}/settings
//	POST   /groups/{gid}/members
//	DELETE /groups/{gid}/members/{memberKind}/{memberId}
//	POST   /groups/{gid}/dissolve
package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"pod-server-go/internal/domain"
)

// GroupService 是群聊用例的消费端接口（domain.GroupService 实现它）。
type GroupService interface {
	CreateGroup(ctx context.Context, identity domain.Identity, in domain.CreateGroupInput) (domain.Conversation, error)
	RenameGroup(ctx context.Context, identity domain.Identity, groupID, name string) (domain.Conversation, error)
	UpdateGroupSettings(ctx context.Context, identity domain.Identity, groupID string, patch domain.GroupSettingsPatch) (domain.Conversation, error)
	AddGroupAgent(ctx context.Context, identity domain.Identity, groupID, agentID string) (domain.Conversation, error)
	RemoveGroupMember(ctx context.Context, identity domain.Identity, groupID, memberKind, memberID string) (domain.Conversation, error)
	DissolveGroup(ctx context.Context, identity domain.Identity, groupID string) error
}

// GroupDeps 是群聊 handler 注入依赖（main / httptest 装配）。
type GroupDeps struct {
	Service   GroupService
	Principal func(*http.Request) (domain.Identity, bool)
}

// GroupHandlers 持有依赖并暴露群管理 6 个 handler；不自行注册路由。
type GroupHandlers struct {
	srv  *Server
	deps GroupDeps
}

// NewGroupHandlers 绑定 api.Server 与群聊领域服务。
func NewGroupHandlers(srv *Server, deps GroupDeps) *GroupHandlers {
	return &GroupHandlers{srv: srv, deps: deps}
}

// Routes 返回 pattern→handler 映射（Go 1.22 ServeMux 语法）。
func (h *GroupHandlers) Routes() map[string]http.Handler {
	return map[string]http.Handler{
		"POST /groups":                                         http.HandlerFunc(h.CreateGroup),
		"PATCH /groups/{gid}":                                  http.HandlerFunc(h.RenameGroup),
		"PATCH /groups/{gid}/settings":                         http.HandlerFunc(h.UpdateGroupSettings),
		"POST /groups/{gid}/members":                           http.HandlerFunc(h.AddGroupAgent),
		"DELETE /groups/{gid}/members/{memberKind}/{memberId}": http.HandlerFunc(h.RemoveGroupMember),
		"POST /groups/{gid}/dissolve":                          http.HandlerFunc(h.DissolveGroup),
	}
}

type createGroupPayload struct {
	Name     json.RawMessage `json:"name"`
	AgentIDs json.RawMessage `json:"agentIds"`
	Settings json.RawMessage `json:"settings"`
}

type renameGroupPayload struct {
	Name json.RawMessage `json:"name"`
}

type addGroupMemberPayload struct {
	AgentID json.RawMessage `json:"agentId"`
}

type groupConversationResponse struct {
	OK    bool                `json:"ok"`
	Group domain.Conversation `json:"group"`
}

type groupSettingsResponse struct {
	OK       bool                 `json:"ok"`
	Settings domain.GroupSettings `json:"settings"`
}

type dissolveGroupResponse struct {
	OK bool `json:"ok"`
}

// ---- handlers ----

// CreateGroup 处理 POST /groups（app）：请求者 account 为唯一 owner；agentIds 可选。
func (h *GroupHandlers) CreateGroup(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.identity(w, r)
	if !ok {
		return
	}
	var payload createGroupPayload
	if !h.decodeJSON(w, r, &payload) {
		return
	}
	input, err := payload.toInput()
	if err != nil {
		h.fail(w, r, err)
		return
	}
	conv, err := h.deps.Service.CreateGroup(r.Context(), identity, input)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, groupConversationResponse{OK: true, Group: conv})
}

// RenameGroup 处理 PATCH /groups/{gid}（owner）。
func (h *GroupHandlers) RenameGroup(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.identity(w, r)
	if !ok {
		return
	}
	var payload renameGroupPayload
	if !h.decodeJSON(w, r, &payload) {
		return
	}
	name, err := decodeGroupNameField(payload.Name)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	conv, err := h.deps.Service.RenameGroup(r.Context(), identity, r.PathValue("gid"), name)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, groupConversationResponse{OK: true, Group: conv})
}

// UpdateGroupSettings 处理 PATCH /groups/{gid}/settings（owner）；只允许两项开关。
func (h *GroupHandlers) UpdateGroupSettings(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.identity(w, r)
	if !ok {
		return
	}
	var raw json.RawMessage
	if !h.decodeJSON(w, r, &raw) {
		return
	}
	patch, err := decodeGroupSettingsPatch(raw)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	conv, err := h.deps.Service.UpdateGroupSettings(r.Context(), identity, r.PathValue("gid"), patch)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, groupSettingsResponse{OK: true, Settings: *conv.Settings})
}

// AddGroupAgent 处理 POST /groups/{gid}/members（有效 account 成员添加自己的 agent）。
func (h *GroupHandlers) AddGroupAgent(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.identity(w, r)
	if !ok {
		return
	}
	var payload addGroupMemberPayload
	if !h.decodeJSON(w, r, &payload) {
		return
	}
	agentID, err := decodeGroupAgentID(payload.AgentID)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	conv, err := h.deps.Service.AddGroupAgent(r.Context(), identity, r.PathValue("gid"), agentID)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, groupConversationResponse{OK: true, Group: conv})
}

// RemoveGroupMember 处理 DELETE /groups/{gid}/members/{memberKind}/{memberId}（owner）。
func (h *GroupHandlers) RemoveGroupMember(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.identity(w, r)
	if !ok {
		return
	}
	conv, err := h.deps.Service.RemoveGroupMember(r.Context(), identity,
		r.PathValue("gid"), r.PathValue("memberKind"), r.PathValue("memberId"))
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, groupConversationResponse{OK: true, Group: conv})
}

// DissolveGroup 处理 POST /groups/{gid}/dissolve（owner；无 body）。
func (h *GroupHandlers) DissolveGroup(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.identity(w, r)
	if !ok {
		return
	}
	if err := h.deps.Service.DissolveGroup(r.Context(), identity, r.PathValue("gid")); err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, dissolveGroupResponse{OK: true})
}

// ---- 请求解析 / 公共助手 ----

// toInput 把 POST /groups 的 RawMessage 字段转为领域入参；字段类型错误映射为契约错误码。
func (p createGroupPayload) toInput() (domain.CreateGroupInput, error) {
	name, err := decodeGroupNameField(p.Name)
	if err != nil {
		return domain.CreateGroupInput{}, err
	}
	agentIDs := []string{}
	if rawPresent(p.AgentIDs) {
		if err := json.Unmarshal(p.AgentIDs, &agentIDs); err != nil {
			return domain.CreateGroupInput{}, domain.ErrInvalidMember()
		}
	}
	var patch domain.GroupSettingsPatch
	if rawPresent(p.Settings) {
		patch, err = decodeGroupSettingsPatch(p.Settings)
		if err != nil {
			return domain.CreateGroupInput{}, err
		}
	}
	return domain.CreateGroupInput{Name: name, AgentIDs: agentIDs, Settings: patch}, nil
}

// decodeGroupNameField 解析 name（缺失/非字符串都落到 invalid_group_name，由领域统一校验）。
func decodeGroupNameField(raw json.RawMessage) (string, error) {
	if !rawPresent(raw) {
		return "", nil
	}
	var name string
	if err := json.Unmarshal(raw, &name); err != nil {
		return "", domain.ErrInvalidGroupName()
	}
	return name, nil
}

// decodeGroupAgentID 解析 add-member 的 agentId；缺失/非字符串/形状非法统一 invalid_member。
func decodeGroupAgentID(raw json.RawMessage) (string, error) {
	if !rawPresent(raw) {
		return "", domain.ErrInvalidMember()
	}
	var agentID string
	if err := json.Unmarshal(raw, &agentID); err != nil || !domain.ValidAgentID(agentID) {
		return "", domain.ErrInvalidMember()
	}
	return agentID, nil
}

// decodeGroupSettingsPatch 严格解析两个可写开关：未知键与 maxMembers 都拒绝（400 invalid_request）。
func decodeGroupSettingsPatch(raw json.RawMessage) (domain.GroupSettingsPatch, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return domain.GroupSettingsPatch{}, domain.NewError(domain.CodeInvalidRequest, "settings 必须是对象").WithField("settings")
	}
	var patch domain.GroupSettingsPatch
	for key, value := range fields {
		switch key {
		case "userInvitePolicy":
			var policy string
			if err := json.Unmarshal(value, &policy); err != nil {
				return domain.GroupSettingsPatch{}, domain.NewError(domain.CodeInvalidRequest, "userInvitePolicy 必须是字符串").WithField("userInvitePolicy")
			}
			patch.UserInvitePolicy = &policy
		case "agentInviteEnabled":
			var enabled bool
			if err := json.Unmarshal(value, &enabled); err != nil {
				return domain.GroupSettingsPatch{}, domain.NewError(domain.CodeInvalidRequest, "agentInviteEnabled 必须是布尔值").WithField("agentInviteEnabled")
			}
			patch.AgentInviteEnabled = &enabled
		case "maxMembers":
			return domain.GroupSettingsPatch{}, domain.NewError(domain.CodeInvalidRequest, "maxMembers 本期不可修改").WithField("maxMembers")
		default:
			return domain.GroupSettingsPatch{}, domain.NewError(domain.CodeInvalidRequest, "不支持的群设置字段").WithField(key)
		}
	}
	return patch, nil
}

// identity 解析请求身份；缺失/未认证统一 401 invalid_token（与 ConvHandlers 同口径）。
func (h *GroupHandlers) identity(w http.ResponseWriter, r *http.Request) (domain.Identity, bool) {
	if h.deps.Principal == nil {
		h.fail(w, r, NewError(codeInvalidToken, "未认证"))
		return domain.Identity{}, false
	}
	identity, ok := h.deps.Principal(r)
	if !ok || identity.Role == "" {
		h.fail(w, r, NewError(codeInvalidToken, "未认证"))
		return domain.Identity{}, false
	}
	return identity, true
}

// decodeJSON 解码 JSON 请求体（同 ConvHandlers 的 1 MiB 上限/契约错误口径）。
func (h *GroupHandlers) decodeJSON(w http.ResponseWriter, r *http.Request, destination any) bool {
	if r.ContentLength > maxRequestBodyBytes {
		h.fail(w, r, domain.NewError(domain.CodePayloadTooLarge, "请求体超过 1 MiB"))
		return false
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRequestBodyBytes))
	if err := decoder.Decode(destination); err != nil {
		var maxBytesError *http.MaxBytesError
		if errors.As(err, &maxBytesError) {
			h.fail(w, r, domain.NewError(domain.CodePayloadTooLarge, "请求体超过 1 MiB"))
			return false
		}
		h.fail(w, r, domain.NewError(domain.CodeInvalidJSON, "请求体 JSON 非法"))
		return false
	}
	return true
}

func (h *GroupHandlers) fail(w http.ResponseWriter, r *http.Request, err error) {
	h.srv.WriteError(w, r, toAPIError(err))
}
