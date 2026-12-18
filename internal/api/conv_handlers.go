// 本文件是会话/消息端点的 handler 集合（P1-B2G3）：只做 DTO 解码/编码与错误信封映射，
// 业务判定在 internal/domain。路由**不在此注册**，由 Batch 2 集成任务把 Routes() 挂到
// api.Server 的 ServeMux 上（本文件不修改 api 既有文件，新增文件独立）。
//
// 端点（草案 §10 端点总索引）：
//
//	POST   /conversations
//	GET    /conversations
//	GET    /conversations/{id}
//	GET    /conversations/{id}/messages
//	POST   /conversations/{id}/messages
//	POST   /conversations/{id}/read
//	POST   /conversations/{id}/typing
//
// 装配方式（main）：构造 domain 服务 → NewConvHandlers(server, ConvDeps{...}) →
// 把 Routes() 的 pattern→handler 逐个 mux.Handle；身份由 Principal 回调从 auth 中间件
// 写入的 context 读取（未认证返回 401 invalid_token，不采信请求体）。
package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"

	"pod-server-go/internal/domain"
)

// maxRequestBodyBytes 是 JSON 请求体上限（草案 §1.5：超过 1 MiB → 413 payload_too_large）。
const maxRequestBodyBytes = 1 << 20

// codeInvalidToken 是未认证/身份缺失的协议码（草案 §1.5，401）。
const codeInvalidToken = "invalid_token"

// ConversationService 是会话用例的消费端接口（domain.ConversationService 实现它）。
type ConversationService interface {
	Create(ctx context.Context, identity domain.Identity, in domain.CreateConversationInput) (domain.Conversation, bool, error)
	Get(ctx context.Context, identity domain.Identity, conversationID string) (domain.Conversation, error)
	List(ctx context.Context, identity domain.Identity, query domain.ListConversationsQuery) (domain.ConversationPage, error)
}

// MessageService 是消息用例的消费端接口（domain.MessageService 实现它）。
type MessageService interface {
	Send(ctx context.Context, identity domain.Identity, conversationID string, in domain.SendMessageInput) (domain.SendMessageResult, error)
	List(ctx context.Context, identity domain.Identity, conversationID string, query domain.ListMessagesQuery) (domain.MessagePage, error)
	Read(ctx context.Context, identity domain.Identity, conversationID string, in domain.ReadInput) (domain.ReadState, error)
	Typing(ctx context.Context, identity domain.Identity, conversationID string, in domain.TypingInput) (domain.TypingResult, error)
}

// ConvDeps 是会话/消息 handler 的注入依赖，由 main 装配（便于 httptest + fake 单测）。
type ConvDeps struct {
	// Conversations 是会话用例服务（必填）。
	Conversations ConversationService
	// Messages 是消息用例服务（必填）。
	Messages MessageService
	// Principal 从请求解析已认证身份（由 auth 中间件写入的 context 提供）；为空时一律 401。
	Principal func(*http.Request) (domain.Identity, bool)
}

// ConvHandlers 持有依赖并暴露 7 个 handler；不自行注册路由。
type ConvHandlers struct {
	srv  *Server
	deps ConvDeps
}

// NewConvHandlers 绑定 api.Server 与领域服务；srv 用于复用统一的信封/日志/错误映射。
func NewConvHandlers(srv *Server, deps ConvDeps) *ConvHandlers {
	return &ConvHandlers{srv: srv, deps: deps}
}

// Routes 返回 pattern→handler 映射（pattern 使用 Go 1.22 ServeMux 语法，路径参数名为 id）。
// 集成任务把每个 pattern 交给 api.Server 的 ServeMux 即可，响应统一走既有中间件链与信封；
// 本文件不注册任何路由（避免修改 api 既有文件）。
func (h *ConvHandlers) Routes() map[string]http.Handler {
	return map[string]http.Handler{
		"POST /conversations":               http.HandlerFunc(h.CreateConversation),
		"GET /conversations":                http.HandlerFunc(h.ListConversations),
		"GET /conversations/{id}":           http.HandlerFunc(h.GetConversation),
		"GET /conversations/{id}/messages":  http.HandlerFunc(h.ListMessages),
		"POST /conversations/{id}/messages": http.HandlerFunc(h.SendMessage),
		"POST /conversations/{id}/read":     http.HandlerFunc(h.ReadConversation),
		"POST /conversations/{id}/typing":   http.HandlerFunc(h.Typing),
	}
}

// ---- 请求/响应 DTO（camelCase，字段以草案 §4.1/§4.3/§4.5/§4.6/§4.7 为准） ----

// createConversationPayload 用 RawMessage 接字段：字段「类型非法」要映射到域级 400 码
// （invalid_type/invalid_peer/invalid_request），而不是统一 invalid_json（草案 §1.5/§1.6）。
type createConversationPayload struct {
	Type          json.RawMessage `json:"type"`
	PeerAccountID json.RawMessage `json:"peerAccountId"`
	AgentID       json.RawMessage `json:"agentId"`
}

// toInput 把原始字段解析为领域入参，并把类型错误映射到对应协议码。
func (p createConversationPayload) toInput() (domain.CreateConversationInput, error) {
	conversationType, err := decodeStringField(p.Type, domain.CodeInvalidType, "type")
	if err != nil {
		return domain.CreateConversationInput{}, err
	}
	peerAccountID, err := decodeStringField(p.PeerAccountID, domain.CodeInvalidPeer, "peerAccountId")
	if err != nil {
		return domain.CreateConversationInput{}, err
	}
	agentID, err := decodeStringField(p.AgentID, domain.CodeInvalidRequest, "agentId")
	if err != nil {
		return domain.CreateConversationInput{}, err
	}
	return domain.CreateConversationInput{Type: conversationType, PeerAccountID: peerAccountID, AgentID: agentID}, nil
}

type createConversationResponse struct {
	OK           bool                `json:"ok"`
	Conversation domain.Conversation `json:"conversation"`
	Created      bool                `json:"created"`
}

type listConversationsResponse struct {
	OK bool `json:"ok"`
	domain.ConversationPage
}

type getConversationResponse struct {
	OK           bool                `json:"ok"`
	Conversation domain.Conversation `json:"conversation"`
}

type listMessagesResponse struct {
	OK bool `json:"ok"`
	domain.MessagePage
}

// sendMessagePayload 用 RawMessage 接字段，保证「字段类型非法」映射到草案 §1.5 的域级码
// （A13：消息体附件引用错误用 invalid_attachments，而不是统一 invalid_json）。
type sendMessagePayload struct {
	ClientMsgID json.RawMessage `json:"clientMsgId"`
	Text        json.RawMessage `json:"text"`
	Attachments json.RawMessage `json:"attachments"`
	Mentions    json.RawMessage `json:"mentions"`
	ReplyTo     json.RawMessage `json:"replyTo"`
	AsAgentID   json.RawMessage `json:"asAgentId"`
}

// toInput 把原始字段解析为领域入参；缺省字段按零值处理（是否必填由 domain 校验）。
func (p sendMessagePayload) toInput() (domain.SendMessageInput, error) {
	clientMsgID, err := decodeStringField(p.ClientMsgID, domain.CodeInvalidClientMsgID, "clientMsgId")
	if err != nil {
		return domain.SendMessageInput{}, err
	}
	text, err := decodeStringField(p.Text, domain.CodeInvalidRequest, "text")
	if err != nil {
		return domain.SendMessageInput{}, err
	}
	asAgentID, err := decodeStringField(p.AsAgentID, domain.CodeInvalidRequest, "asAgentId")
	if err != nil {
		return domain.SendMessageInput{}, err
	}
	var attachments []domain.AttachmentRef
	if rawPresent(p.Attachments) {
		if err := json.Unmarshal(p.Attachments, &attachments); err != nil {
			return domain.SendMessageInput{}, domain.NewError(domain.CodeInvalidAttachments, "附件引用结构非法").WithField("attachments")
		}
	}
	var mentions []domain.MemberRef
	if rawPresent(p.Mentions) {
		if err := json.Unmarshal(p.Mentions, &mentions); err != nil {
			return domain.SendMessageInput{}, domain.NewError(domain.CodeInvalidMentions, "mentions 结构非法").WithField("mentions")
		}
	}
	var replyTo *domain.ReplyTo
	if rawPresent(p.ReplyTo) {
		if err := json.Unmarshal(p.ReplyTo, &replyTo); err != nil {
			return domain.SendMessageInput{}, domain.NewError(domain.CodeInvalidReply, "replyTo 结构非法").WithField("replyTo")
		}
	}
	return domain.SendMessageInput{
		ClientMsgID: clientMsgID,
		Text:        text,
		Attachments: attachments,
		Mentions:    mentions,
		ReplyTo:     replyTo,
		AsAgentID:   asAgentID,
	}, nil
}

type sendMessageResponse struct {
	OK        bool           `json:"ok"`
	Message   domain.Message `json:"message"`
	Duplicate bool           `json:"duplicate"`
}

// readPayload 的 seq 用 RawMessage 接：缺失/非整数/负数一律 400 invalid_seq（草案 §1.5 分页域，
// 而不是 JSON 解析失败的 invalid_json；fixtures read-invalid-text-seq 依赖该口径）。
type readPayload struct {
	Seq json.RawMessage `json:"seq"`
}

type readResponse struct {
	OK             bool   `json:"ok"`
	ConversationID string `json:"conversationId"`
	ReadSeq        int64  `json:"readSeq"`
	LastSeq        int64  `json:"lastSeq"`
	Unread         int64  `json:"unread"`
}

type typingPayload struct {
	State string `json:"state"`
}

type typingResponse struct {
	OK        bool  `json:"ok"`
	ExpiresAt int64 `json:"expiresAt"`
}

// ---- handlers ----

// CreateConversation 处理 POST /conversations（仅 app；成功 200，created:true/false 均 200）。
func (h *ConvHandlers) CreateConversation(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.identity(w, r)
	if !ok {
		return
	}
	var payload createConversationPayload
	if !h.decodeJSON(w, r, &payload) {
		return
	}
	input, err := payload.toInput()
	if err != nil {
		h.fail(w, r, err)
		return
	}
	if h.deps.Conversations == nil {
		h.fail(w, r, domain.ErrInternal(errors.New("会话服务未装配")))
		return
	}
	conversation, created, err := h.deps.Conversations.Create(r.Context(), identity, input)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, createConversationResponse{OK: true, Conversation: conversation, Created: created})
}

// ListConversations 处理 GET /conversations（limit 默认 50、上限 200；cursor 不透明）。
func (h *ConvHandlers) ListConversations(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.identity(w, r)
	if !ok {
		return
	}
	limit, err := parseLimit(r.URL.Query().Get("limit"))
	if err != nil {
		h.fail(w, r, err)
		return
	}
	if h.deps.Conversations == nil {
		h.fail(w, r, domain.ErrInternal(errors.New("会话服务未装配")))
		return
	}
	page, err := h.deps.Conversations.List(r.Context(), identity, domain.ListConversationsQuery{
		Cursor: r.URL.Query().Get("cursor"),
		Limit:  limit,
	})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, listConversationsResponse{OK: true, ConversationPage: page})
}

// GetConversation 处理 GET /conversations/{id}（成员可读；非成员/不存在统一 404）。
func (h *ConvHandlers) GetConversation(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.identity(w, r)
	if !ok {
		return
	}
	if h.deps.Conversations == nil {
		h.fail(w, r, domain.ErrInternal(errors.New("会话服务未装配")))
		return
	}
	conversation, err := h.deps.Conversations.Get(r.Context(), identity, pathConversationID(r))
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, getConversationResponse{OK: true, Conversation: conversation})
}

// ListMessages 处理 GET /conversations/{id}/messages（beforeSeq/afterSeq 互斥，cursor 与锚互斥）。
func (h *ConvHandlers) ListMessages(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.identity(w, r)
	if !ok {
		return
	}
	values := r.URL.Query()
	cursor := values.Get("cursor")
	beforeSeq, beforePresent, err := parseSeq(values.Get("beforeSeq"))
	if err != nil {
		h.fail(w, r, err)
		return
	}
	afterSeq, afterPresent, err := parseSeq(values.Get("afterSeq"))
	if err != nil {
		h.fail(w, r, err)
		return
	}
	// 互斥判定优先于 cursor 解码（草案 §4.5/N2 #5）。
	if beforePresent && afterPresent {
		h.fail(w, r, domain.ErrInvalidSeq())
		return
	}
	if cursor != "" && (beforePresent || afterPresent) {
		h.fail(w, r, domain.ErrInvalidCursor())
		return
	}
	limit, err := parseLimit(values.Get("limit"))
	if err != nil {
		h.fail(w, r, err)
		return
	}
	query := domain.ListMessagesQuery{Cursor: cursor, Limit: limit}
	if beforePresent {
		query.BeforeSeq = &beforeSeq
	}
	if afterPresent {
		query.AfterSeq = &afterSeq
	}
	if h.deps.Messages == nil {
		h.fail(w, r, domain.ErrInternal(errors.New("消息服务未装配")))
		return
	}
	page, err := h.deps.Messages.List(r.Context(), identity, pathConversationID(r), query)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, listMessagesResponse{OK: true, MessagePage: page})
}

// SendMessage 处理 POST /conversations/{id}/messages（幂等 + 完整 message 响应）。
func (h *ConvHandlers) SendMessage(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.identity(w, r)
	if !ok {
		return
	}
	var payload sendMessagePayload
	if !h.decodeJSON(w, r, &payload) {
		return
	}
	input, err := payload.toInput()
	if err != nil {
		h.fail(w, r, err)
		return
	}
	if h.deps.Messages == nil {
		h.fail(w, r, domain.ErrInternal(errors.New("消息服务未装配")))
		return
	}
	result, err := h.deps.Messages.Send(r.Context(), identity, pathConversationID(r), input)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, sendMessageResponse{OK: true, Message: result.Message, Duplicate: result.Duplicate})
}

// ReadConversation 处理 POST /conversations/{id}/read（仅 app；缺失/非法 seq → invalid_seq）。
func (h *ConvHandlers) ReadConversation(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.identity(w, r)
	if !ok {
		return
	}
	var payload readPayload
	if !h.decodeJSON(w, r, &payload) {
		return
	}
	seq, err := parseReadSeq(payload.Seq)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	if h.deps.Messages == nil {
		h.fail(w, r, domain.ErrInternal(errors.New("消息服务未装配")))
		return
	}
	state, err := h.deps.Messages.Read(r.Context(), identity, pathConversationID(r), domain.ReadInput{Seq: seq})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, readResponse{
		OK:             true,
		ConversationID: state.ConversationID,
		ReadSeq:        state.ReadSeq,
		LastSeq:        state.LastSeq,
		Unread:         state.Unread,
	})
}

// Typing 处理 POST /conversations/{id}/typing（成员；服务端不持久化，默认 5s TTL）。
func (h *ConvHandlers) Typing(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.identity(w, r)
	if !ok {
		return
	}
	var payload typingPayload
	if !h.decodeJSON(w, r, &payload) {
		return
	}
	if h.deps.Messages == nil {
		h.fail(w, r, domain.ErrInternal(errors.New("消息服务未装配")))
		return
	}
	result, err := h.deps.Messages.Typing(r.Context(), identity, pathConversationID(r), domain.TypingInput{State: payload.State})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.srv.writeJSON(w, r, http.StatusOK, typingResponse{OK: true, ExpiresAt: result.ExpiresAt})
}

// ---- 公共助手 ----

// identity 解析请求身份；缺失/未认证统一 401 invalid_token（不回显原因）。
func (h *ConvHandlers) identity(w http.ResponseWriter, r *http.Request) (domain.Identity, bool) {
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

// decodeJSON 解码 JSON 请求体（1 MiB 上限）：解析失败 400 invalid_json，超限 413 payload_too_large。
func (h *ConvHandlers) decodeJSON(w http.ResponseWriter, r *http.Request, destination any) bool {
	// 先按声明长度拦截：body 首字节非法时 json.Decoder 可能早于 MaxBytesReader 报 invalid_json，
	// 而 A13/§1.5 要求「体超 1 MiB」统一 413 payload_too_large（fixtures matrix-conv-payload-too-large）。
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

// fail 把领域错误映射为协议失败信封（domain *Error → api *Error → 统一输出）。
func (h *ConvHandlers) fail(w http.ResponseWriter, r *http.Request, err error) {
	h.srv.WriteError(w, r, toAPIError(err))
}

// toAPIError 把 domain.Error 的三段式信息（code/message/details）转成 api.Error；
// 非领域错误原样交给 WriteError（500 internal，原因只进日志）。
func toAPIError(err error) error {
	var domainErr *domain.Error
	if !errors.As(err, &domainErr) {
		return err
	}
	apiErr := NewError(domainErr.Code, domainErr.Message)
	apiErr.Err = domainErr.Cause
	if details := toErrorDetails(domainErr); details != nil {
		apiErr.WithDetails(details)
	}
	return apiErr
}

// toErrorDetails 只映射草案 §1.2 白名单中的 details 字段；全空返回 nil（信封省略 details）。
func toErrorDetails(domainErr *domain.Error) *ErrorDetails {
	if domainErr.Field == "" && domainErr.Reason == "" && domainErr.Resource == "" &&
		domainErr.Scope == "" && domainErr.RetryAfterMs == nil && domainErr.CurrentHarnessID == "" {
		return nil
	}
	return &ErrorDetails{
		Field:            domainErr.Field,
		Reason:           domainErr.Reason,
		Resource:         domainErr.Resource,
		Scope:            domainErr.Scope,
		RetryAfterMs:     domainErr.RetryAfterMs,
		CurrentHarnessID: domainErr.CurrentHarnessID,
	}
}

// pathConversationID 读取 ServeMux 路径参数 {id}。
func pathConversationID(r *http.Request) string { return r.PathValue("id") }

// rawPresent 判断 RawMessage 字段是否实际出现（缺失与 JSON null 都视为「未提供」）。
func rawPresent(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	return string(raw) != "null"
}

// decodeStringField 解析 JSON 字符串字段：缺失返回空串（是否必填由 domain 校验），
// 类型非法映射到该字段的域级 400 码（如 invalid_client_msg_id），避免误用 invalid_json。
func decodeStringField(raw json.RawMessage, code, field string) (string, error) {
	if !rawPresent(raw) {
		return "", nil
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return "", domain.NewError(code, "字段类型或取值非法").WithField(field)
	}
	return value, nil
}

// parseReadSeq 解析 read 请求的 seq：缺失/非整数/负数一律 400 invalid_seq（草案 §1.5 分页域）。
func parseReadSeq(raw json.RawMessage) (int64, error) {
	if !rawPresent(raw) {
		return 0, domain.ErrInvalidSeq()
	}
	var number json.Number
	if err := json.Unmarshal(raw, &number); err != nil {
		return 0, domain.ErrInvalidSeq()
	}
	value, err := number.Int64()
	if err != nil || value < 0 {
		return 0, domain.ErrInvalidSeq()
	}
	return value, nil
}

// parseLimit 解析 limit：缺省 50；非整数/≤0/>200 → 400 invalid_limit（草案 §4.5）。
func parseLimit(raw string) (int, error) {
	if raw == "" {
		return domain.DefaultPageLimit, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value <= 0 || value > domain.MaxPageLimit {
		return 0, domain.ErrInvalidLimit()
	}
	return value, nil
}

// parseSeq 解析非负整数 seq 锚：缺省返回 present=false；非整数/负数 → 400 invalid_seq。
func parseSeq(raw string) (value int64, present bool, err error) {
	if raw == "" {
		return 0, false, nil
	}
	parsed, parseErr := strconv.ParseInt(raw, 10, 64)
	if parseErr != nil || parsed < 0 {
		return 0, false, domain.ErrInvalidSeq()
	}
	return parsed, true, nil
}
