// 本文件是 P5 接入域（harness / agent / attach / detach / heartbeat / acks）与
// `GET /sync` 的 HTTP handler 集合（草案 §8、§6；端点总索引 §10）。
//
// 设计（与 conv_handlers.go 一致）：
//   - handler 只做 JSON 解码/编码与错误信封映射，业务判定在 internal/access；
//   - 路由统一在 router.go 注册（本文件不注册）；身份由 auth 中间件写入 context 的
//     *auth.Principal 经 AccessDeps.Principal 适配为 access.Principal（不采信 body）；
//   - 字段类型错误映射到域级码（invalid_harness_type/invalid_agent_name/...），不误用 invalid_json；
//   - 失败信封唯一实现仍是 api/reply.go（domain.Error → api.Error → writeFailure）。
package api

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"

	"pod-server-go/internal/access"
	"pod-server-go/internal/auth"
	"pod-server-go/internal/domain"
)

// AccessPrincipal 是接入域身份适配结果（由 main 注入，默认从 auth.Principal 复制）。
type AccessPrincipal func(*http.Request) (access.Principal, bool)

// AccessDeps 是 harness/agent/sync handler 的注入依赖（由 main 装配）。
type AccessDeps struct {
	// Service 是 P5 接入域用例服务（必填；同时提供 /sync 聚合）。
	Service *access.Service
	// Principal 从请求解析身份；为空时使用 defaultAccessPrincipal。
	Principal AccessPrincipal
}

// AccessHandlers 持有接入域 handler 集合。
type AccessHandlers struct {
	srv  *Server
	deps AccessDeps
}

// NewAccessHandlers 绑定 api.Server 与接入域服务（复用统一信封/日志/错误映射）。
func NewAccessHandlers(srv *Server, deps AccessDeps) *AccessHandlers {
	if deps.Principal == nil {
		deps.Principal = defaultAccessPrincipal
	}
	return &AccessHandlers{srv: srv, deps: deps}
}

// defaultAccessPrincipal 把 auth.Principal 映射为 access.Principal（唯一可信来源）。
func defaultAccessPrincipal(r *http.Request) (access.Principal, bool) {
	principal, ok := auth.PrincipalFromContext(r.Context())
	if !ok {
		return access.Principal{}, false
	}
	return access.Principal{
		AccountID: principal.AccountID,
		DeviceID:  principal.DeviceID,
		Role:      string(principal.Role),
	}, true
}

// ---- 请求 DTO（RawMessage 接字段：类型非法要映射到域级 400 码而非 invalid_json） ----

type registerHarnessPayload struct {
	Type         json.RawMessage `json:"type"`
	Name         json.RawMessage `json:"name"`
	Version      json.RawMessage `json:"version"`
	Capabilities json.RawMessage `json:"capabilities"`
}

type patchHarnessPayload struct {
	Name         json.RawMessage `json:"name"`
	Version      json.RawMessage `json:"version"`
	Capabilities json.RawMessage `json:"capabilities"`
}

type createAgentPayload struct {
	Name       json.RawMessage `json:"name"`
	Avatar     json.RawMessage `json:"avatar"`
	Visibility json.RawMessage `json:"visibility"`
}

type patchAgentPayload struct {
	Name       json.RawMessage `json:"name"`
	Avatar     json.RawMessage `json:"avatar"`
	Visibility json.RawMessage `json:"visibility"`
}

// ---- 响应 DTO（camelCase；成功信封补 ok:true） ----

type harnessRegisterResponse struct {
	OK      bool              `json:"ok"`
	Created bool              `json:"created"`
	Harness access.HarnessDTO `json:"harness"`
}

type harnessListResponse struct {
	OK        bool                `json:"ok"`
	Harnesses []access.HarnessDTO `json:"harnesses"`
}

type harnessResponse struct {
	OK      bool              `json:"ok"`
	Harness access.HarnessDTO `json:"harness"`
}

type harnessDeleteResponse struct {
	OK             bool                     `json:"ok"`
	DetachedAgents []access.HarnessAgentRef `json:"detachedAgents"`
}

type harnessHeartbeatResponse struct {
	OK bool `json:"ok"`
	access.HeartbeatResult
}

type harnessAcksResponse struct {
	OK   bool                   `json:"ok"`
	Acks []access.HarnessAckDTO `json:"acks"`
}

type agentResponse struct {
	OK        bool            `json:"ok"`
	Agent     access.AgentDTO `json:"agent"`
	Duplicate bool            `json:"duplicate,omitempty"`
}

type agentListResponse struct {
	OK     bool              `json:"ok"`
	Agents []access.AgentDTO `json:"agents"`
}

type agentDeleteResponse struct {
	OK        bool   `json:"ok"`
	AgentID   string `json:"agentId"`
	DeletedAt int64  `json:"deletedAt"`
}

type syncResponse struct {
	OK        bool            `json:"ok"`
	Rev       int64           `json:"rev"`
	Unchanged bool            `json:"unchanged,omitempty"`
	Truncated bool            `json:"truncated,omitempty"`
	Doc       *access.SyncDoc `json:"doc,omitempty"`
}

// ---- handlers ----

// RegisterHarness 处理 POST /harnesses（仅 harnessToken；deviceId 幂等）。
func (h *AccessHandlers) RegisterHarness(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	var payload registerHarnessPayload
	if !h.decodeJSON(w, r, &payload) {
		return
	}
	harnessType, err := decodeStringField(payload.Type, domain.CodeInvalidHarnessType, "type")
	if err != nil {
		h.fail(w, r, err)
		return
	}
	name, err := decodeStringField(payload.Name, domain.CodeInvalidHarnessName, "name")
	if err != nil {
		h.fail(w, r, err)
		return
	}
	version, err := decodeStringField(payload.Version, domain.CodeInvalidHarnessName, "version")
	if err != nil {
		h.fail(w, r, err)
		return
	}
	created, harness, err := h.deps.Service.RegisterHarness(r.Context(), principal, access.RegisterHarnessInput{
		Type:         harnessType,
		Name:         name,
		Version:      version,
		Capabilities: payload.Capabilities,
	})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, harnessRegisterResponse{OK: true, Created: created, Harness: harness})
}

// ListHarnesses 处理 GET /harnesses（仅 app；本账号未删除 harness）。
func (h *AccessHandlers) ListHarnesses(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	harnesses, err := h.deps.Service.ListHarnesses(r.Context(), principal)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, harnessListResponse{OK: true, Harnesses: harnesses})
}

// GetHarness 处理 GET /harnesses/{id}（app owner 或 harness 自身；含 agents[]）。
func (h *AccessHandlers) GetHarness(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	harness, err := h.deps.Service.GetHarness(r.Context(), principal, r.PathValue("id"))
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, harnessResponse{OK: true, Harness: harness})
}

// PatchHarness 处理 PATCH /harnesses/{id}（仅 harness 自身）。
func (h *AccessHandlers) PatchHarness(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	var payload patchHarnessPayload
	if !h.decodeJSON(w, r, &payload) {
		return
	}
	input := access.PatchHarnessInput{Capabilities: payload.Capabilities}
	if rawPresent(payload.Name) {
		name, err := decodeStringField(payload.Name, domain.CodeInvalidHarnessName, "name")
		if err != nil {
			h.fail(w, r, err)
			return
		}
		input.Name = &name
	}
	if rawPresent(payload.Version) {
		version, err := decodeStringField(payload.Version, domain.CodeInvalidHarnessName, "version")
		if err != nil {
			h.fail(w, r, err)
			return
		}
		input.Version = &version
	}
	harness, err := h.deps.Service.PatchHarness(r.Context(), principal, r.PathValue("id"), input)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, harnessResponse{OK: true, Harness: harness})
}

// DeleteHarness 处理 DELETE /harnesses/{id}（owner app 或 harness 自身；级联 detach）。
func (h *AccessHandlers) DeleteHarness(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	detached, err := h.deps.Service.DeleteHarness(r.Context(), principal, r.PathValue("id"))
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, harnessDeleteResponse{OK: true, DetachedAgents: detached})
}

// Heartbeat 处理 POST /harnesses/{id}/heartbeat（仅 harness 自身；最小间隔 10s → 429）。
func (h *AccessHandlers) Heartbeat(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	result, err := h.deps.Service.Heartbeat(r.Context(), principal, r.PathValue("id"))
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, harnessHeartbeatResponse{OK: true, HeartbeatResult: result})
}

// ListHarnessAcks 处理 GET /harnesses/{id}/acks（R1 通常为空数组）。
func (h *AccessHandlers) ListHarnessAcks(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	acks, err := h.deps.Service.ListHarnessAcks(r.Context(), principal, r.PathValue("id"),
		r.URL.Query().Get("conversationId"))
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, harnessAcksResponse{OK: true, Acks: acks})
}

// CreateAgent 处理 POST /agents（仅 app；owner=创建者）。
func (h *AccessHandlers) CreateAgent(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	var payload createAgentPayload
	if !h.decodeJSON(w, r, &payload) {
		return
	}
	name, err := decodeStringField(payload.Name, domain.CodeInvalidAgentName, "name")
	if err != nil {
		h.fail(w, r, err)
		return
	}
	avatar, err := decodeStringField(payload.Avatar, domain.CodeInvalidAvatar, "avatar")
	if err != nil {
		h.fail(w, r, err)
		return
	}
	visibility, err := decodeStringField(payload.Visibility, domain.CodeInvalidVisibility, "visibility")
	if err != nil {
		h.fail(w, r, err)
		return
	}
	agent, createErr := h.deps.Service.CreateAgent(r.Context(), principal, access.CreateAgentInput{
		Name:       name,
		Avatar:     avatar,
		Visibility: visibility,
	})
	if createErr != nil {
		h.fail(w, r, createErr)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, agentResponse{OK: true, Agent: agent})
}

// ListAgents 处理 GET /agents（仅 app；只返回自己 owner 的 agent）。
func (h *AccessHandlers) ListAgents(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	agents, err := h.deps.Service.ListAgents(r.Context(), principal)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, agentListResponse{OK: true, Agents: agents})
}

// GetAgent 处理 GET /agents/{id}（owner / 承载 harness 完整 DTO；其它 404）。
func (h *AccessHandlers) GetAgent(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	agent, err := h.deps.Service.GetAgent(r.Context(), principal, r.PathValue("id"))
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, agentResponse{OK: true, Agent: agent})
}

// PatchAgent 处理 PATCH /agents/{id}（仅 owner app）。
func (h *AccessHandlers) PatchAgent(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	var payload patchAgentPayload
	if !h.decodeJSON(w, r, &payload) {
		return
	}
	input := access.PatchAgentInput{}
	if rawPresent(payload.Name) {
		name, err := decodeStringField(payload.Name, domain.CodeInvalidAgentName, "name")
		if err != nil {
			h.fail(w, r, err)
			return
		}
		input.Name = &name
	}
	if rawPresent(payload.Avatar) {
		avatar, err := decodeStringField(payload.Avatar, domain.CodeInvalidAvatar, "avatar")
		if err != nil {
			h.fail(w, r, err)
			return
		}
		input.Avatar = &avatar
	}
	if rawPresent(payload.Visibility) {
		visibility, err := decodeStringField(payload.Visibility, domain.CodeInvalidVisibility, "visibility")
		if err != nil {
			h.fail(w, r, err)
			return
		}
		input.Visibility = &visibility
	}
	agent, err := h.deps.Service.PatchAgent(r.Context(), principal, r.PathValue("id"), input)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, agentResponse{OK: true, Agent: agent})
}

// DeleteAgent 处理 DELETE /agents/{id}（仅 owner app；只软删 agent，不 detach/不通知 harness）。
func (h *AccessHandlers) DeleteAgent(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	agentID, deletedAt, err := h.deps.Service.DeleteAgent(r.Context(), principal, r.PathValue("id"))
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, agentDeleteResponse{OK: true, AgentID: agentID, DeletedAt: deletedAt})
}

// AttachAgent 处理 POST /agents/{id}/attach（仅 harnessToken；独占 409 / 幂等 200）。
func (h *AccessHandlers) AttachAgent(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	// body 可省略/为 {}；attach 不携带任何会话标识（未知字段一律忽略）。
	if !h.drainOptionalBody(w, r) {
		return
	}
	agent, duplicate, err := h.deps.Service.AttachAgent(r.Context(), principal, r.PathValue("id"))
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, agentResponse{OK: true, Agent: agent, Duplicate: duplicate})
}

// DetachAgent 处理 POST /agents/{id}/detach（承载 harness 或 owner force）。
func (h *AccessHandlers) DetachAgent(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	if !h.drainOptionalBody(w, r) {
		return
	}
	agent, duplicate, err := h.deps.Service.DetachAgent(r.Context(), principal, r.PathValue("id"))
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, agentResponse{OK: true, Agent: agent, Duplicate: duplicate})
}

// Sync 处理 GET /sync?sinceRev=（结构文档；rev 相同 → unchanged:true 不带 doc）。
func (h *AccessHandlers) Sync(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	sinceRev, err := parseSinceRev(r.URL.Query().Get("sinceRev"))
	if err != nil {
		h.fail(w, r, err)
		return
	}
	result, syncErr := h.deps.Service.Sync(r.Context(), principal, sinceRev)
	if syncErr != nil {
		h.fail(w, r, syncErr)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, syncResponse{
		OK:        true,
		Rev:       result.Rev,
		Unchanged: result.Unchanged,
		Truncated: result.Truncated,
		Doc:       result.Doc,
	})
}

// ---- 助手 ----

// principal 解析请求身份；缺失/未认证统一 401 invalid_token。
func (h *AccessHandlers) principal(w http.ResponseWriter, r *http.Request) (access.Principal, bool) {
	if h.deps.Principal == nil {
		h.fail(w, r, NewError(codeInvalidToken, "未认证"))
		return access.Principal{}, false
	}
	principal, ok := h.deps.Principal(r)
	if !ok || principal.AccountID == "" || principal.Role == "" {
		h.fail(w, r, NewError(codeInvalidToken, "未认证"))
		return access.Principal{}, false
	}
	return principal, true
}

// decodeJSON 解码 JSON 请求体（1 MiB 上限）：解析失败 400 invalid_json，超限 413 payload_too_large。
func (h *AccessHandlers) decodeJSON(w http.ResponseWriter, r *http.Request, destination any) bool {
	// 先按声明长度拦截（A13：体超 1 MiB 统一 413 payload_too_large）。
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

// drainOptionalBody 接受空 body 或单个 JSON 对象（attach/detach 的 body 可为空，内容忽略）。
func (h *AccessHandlers) drainOptionalBody(w http.ResponseWriter, r *http.Request) bool {
	if r.Body == nil || r.ContentLength == 0 {
		return true
	}
	if r.ContentLength > maxRequestBodyBytes {
		h.fail(w, r, domain.NewError(domain.CodePayloadTooLarge, "请求体超过 1 MiB"))
		return false
	}
	var ignored map[string]json.RawMessage
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRequestBodyBytes))
	if err := decoder.Decode(&ignored); err != nil {
		if errors.Is(err, io.EOF) {
			return true
		}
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

// fail 把领域错误映射为协议失败信封（domain *Error → api *Error → 统一输出）。
func (h *AccessHandlers) fail(w http.ResponseWriter, r *http.Request, err error) {
	h.srv.WriteError(w, r, toAPIError(err))
}

// parseSinceRev 解析 sinceRev：缺省 0（全量）；非整数/负数 → 400 invalid_seq（details.field=sinceRev）。
func parseSinceRev(raw string) (int64, error) {
	if raw == "" {
		return 0, nil
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || value < 0 {
		return 0, domain.NewError(domain.CodeInvalidSeq, "sinceRev 非法").WithField("sinceRev")
	}
	return value, nil
}
