// 本文件是 /auth/* 端点的 HTTP handler 集合（认证域的唯一 HTTP 入口）。
//
// 设计（S1 §3.2/§5.4、S4 §2/§3）：
//   - 本文件**不注册路由**：由 Batch 2 集成任务在 api.New 中统一挂载（见文件末尾「集成挂载」注释）；
//   - handler 很薄：解析 JSON → 调 auth.Service 用例 → 用 api 既有助手写成功/失败信封；
//   - 依赖经 AuthDeps 注入：store 由 auth.Service 内部持有（api 不 import store，S1 §6.2 硬规则），
//     config/logger/clock 亦从 AuthDeps 注入；
//   - 失败信封唯一实现仍是 api/reply.go：auth 层通过 FailureWriter 回调，本文件把它接到
//     s.writeFailure（草案 §1.2：429 自动补 Retry-After 头，retryAfterMs 只在 details）；
//   - 请求体上限 1 MiB → 413 payload_too_large；JSON 解析失败 → 400 invalid_json（草案 §1.5）。
package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"pod-server-go/internal/auth"
	"pod-server-go/internal/config"
)

// maxAuthBodyBytes 是认证端点请求体上限（草案 §1.5：>1 MiB → 413 payload_too_large）。
const maxAuthBodyBytes int64 = 1 << 20

// AuthDeps 是 /auth/* handler 的依赖束；全部由 main 装配。
type AuthDeps struct {
	// Service 是认证用例服务（*auth.Service）；必填。
	Service *auth.Service
	// Config 是生效配置（只读；供 handler 层读取门禁/上限等展示或校验参数）。
	Config config.Config
	// Logger 是结构化日志；为空时使用 Server 的 logger。
	Logger *slog.Logger
	// Now 是时钟注入点；为空时使用 Server 的时钟。
	Now func() time.Time
	// PurgeAccount 是注销成功后的 blob 清理回调（files.PurgeAccount + drive.PurgeAccount）；
	// 可选：nil 时跳过（元数据已由注销事务清理，字节留待对账回收，S5 §4.3）。
	PurgeAccount func(ctx context.Context, accountID string) error
}

// AuthHandlers 是 /auth/* 的 handler 集合；由 Server.NewAuth 构造，集成任务负责挂载。
type AuthHandlers struct {
	server       *Server
	service      *auth.Service
	logger       *slog.Logger
	now          func() time.Time
	purgeAccount func(ctx context.Context, accountID string) error
}

// successResponse 是仅含 ok 字段的成功信封（登出等无业务字段端点）。
type successResponse struct {
	OK bool `json:"ok"`
}

// registerResponse 是 POST /auth/register 成功响应（ok + 业务字段）。
type registerResponse struct {
	OK bool `json:"ok"`
	auth.RegisterResult
}

// challengeResponse 是 POST /auth/challenge 成功响应。
type challengeResponse struct {
	OK bool `json:"ok"`
	auth.ChallengeResult
}

// loginResponse 是 POST /auth/login 成功响应。
type loginResponse struct {
	OK bool `json:"ok"`
	auth.LoginResult
}

// tokenResponse 是 POST /auth/token/rotate 成功响应。
type tokenResponse struct {
	OK bool `json:"ok"`
	auth.TokenResult
}

// pairingResponse 是 POST /auth/pairings 成功响应。
type pairingResponse struct {
	OK bool `json:"ok"`
	auth.PairingResult
}

// deviceRegisterResponse 是 POST /auth/devices 成功响应。
type deviceRegisterResponse struct {
	OK bool `json:"ok"`
	auth.DeviceRegisterResult
}

// deviceListResponse 是 GET /auth/devices 成功响应。
type deviceListResponse struct {
	OK bool `json:"ok"`
	auth.DeviceListResult
}

// devicePatchResponse 是 PATCH /auth/devices/{deviceId} 成功响应。
type devicePatchResponse struct {
	OK bool `json:"ok"`
	auth.DevicePatchResult
}

// devicePurgeResponse 是 POST /auth/devices/{deviceId}/purge 成功响应（M4 契约 §3.1：仅 ok+deviceId）。
type devicePurgeResponse struct {
	OK       bool   `json:"ok"`
	DeviceID string `json:"deviceId"`
}

// meResponse 是 GET /auth/me 成功响应。
type meResponse struct {
	OK bool `json:"ok"`
	auth.MeResult
}

// NewAuth 构造 /auth/* handler 集合；依赖缺失时早失败（返回 error）。
//
// 返回的 *AuthHandlers 同时提供 Middleware/RequireRole，保证鉴权失败与 handler 失败使用同一信封实现。
func (s *Server) NewAuth(deps AuthDeps) (*AuthHandlers, error) {
	if deps.Service == nil {
		return nil, errors.New("api: NewAuth 需要 auth.Service")
	}
	logger := deps.Logger
	if logger == nil {
		logger = s.log
	}
	now := deps.Now
	if now == nil {
		now = s.now
	}
	return &AuthHandlers{
		server:       s,
		service:      deps.Service,
		logger:       logger,
		now:          now,
		purgeAccount: deps.PurgeAccount,
	}, nil
}

// failureWriter 返回 auth 层的失败信封写出器（绑定 api 的唯一信封实现）。
func (h *AuthHandlers) failureWriter() auth.FailureWriter {
	return h.server.writeAuthFailure
}

// Middleware 返回 Bearer 鉴权中间件；集成任务把它插在 CORS 之后、限流之前（S1 §3.2 固定顺序）。
func (h *AuthHandlers) Middleware() (func(http.Handler) http.Handler, error) {
	return h.service.Middleware(auth.MiddlewareOptions{OnFailure: h.failureWriter()})
}

// RequireRole 返回角色门禁中间件（app-only 端点用；harness → 403 forbidden_role，S4 §7）。
func (h *AuthHandlers) RequireRole(roles ...auth.Role) (func(http.Handler) http.Handler, error) {
	return h.service.RequireRole(h.failureWriter(), roles...)
}

// Register 是 POST /auth/register：注册门禁 + 账号/首设备/首 token 原子创建。
func (h *AuthHandlers) Register(w http.ResponseWriter, r *http.Request) {
	var request auth.RegisterRequest
	if !h.decodeJSON(w, r, &request) {
		return
	}
	result, authErr := h.service.Register(r.Context(), request, h.server.clientIP(r))
	if authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	h.server.writeJSON(w, r, http.StatusOK, registerResponse{OK: true, RegisterResult: *result})
}

// Challenge 是 POST /auth/challenge：先记录 IP 桶（不单独拒绝），任何格式合法组合恒返回 200 + 随机 nonce。
func (h *AuthHandlers) Challenge(w http.ResponseWriter, r *http.Request) {
	clientIP := h.server.clientIP(r)
	h.service.NoteChallengeIP(clientIP)
	var request auth.ChallengeRequest
	if !h.decodeJSON(w, r, &request) {
		return
	}
	result, authErr := h.service.Challenge(r.Context(), request, clientIP)
	if authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	h.server.writeJSON(w, r, http.StatusOK, challengeResponse{OK: true, ChallengeResult: *result})
}

// Login 是 POST /auth/login：签名结构 → nonce → 验签 → 状态 → 签发 token（顺序固定在 auth.Service）。
func (h *AuthHandlers) Login(w http.ResponseWriter, r *http.Request) {
	clientIP := h.server.clientIP(r)
	h.service.NoteLoginIP(clientIP)
	var request auth.LoginRequest
	if !h.decodeJSON(w, r, &request) {
		return
	}
	result, authErr := h.service.Login(r.Context(), request, clientIP)
	if authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	h.server.writeJSON(w, r, http.StatusOK, loginResponse{OK: true, LoginResult: *result})
}

// PasswordLogin 是 POST /auth/login/password：密码 + 已信任 app 设备签名。
func (h *AuthHandlers) PasswordLogin(w http.ResponseWriter, r *http.Request) {
	clientIP := h.server.clientIP(r)
	h.service.NoteLoginIP(clientIP)
	var request auth.PasswordLoginRequest
	if !h.decodeJSON(w, r, &request) {
		return
	}
	result, authErr := h.service.PasswordLogin(r.Context(), request, clientIP)
	if authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	h.server.writeJSON(w, r, http.StatusOK, loginResponse{OK: true, LoginResult: *result})
}

// CreatePairing 是 POST /auth/pairings（app-only）：创建新设备配对码。
func (h *AuthHandlers) CreatePairing(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	var request auth.PairingCreateRequest
	if !h.decodeOptionalJSON(w, r, &request) {
		return
	}
	result, authErr := h.service.CreatePairing(r.Context(), principal, request)
	if authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	h.server.writeJSON(w, r, http.StatusOK, pairingResponse{OK: true, PairingResult: *result})
}

// RegisterDevice 是 POST /auth/devices（公开、凭配对码）：增补设备，不签发 token。
func (h *AuthHandlers) RegisterDevice(w http.ResponseWriter, r *http.Request) {
	clientIP := h.server.clientIP(r)
	if authErr := h.service.CheckPairingRedeemIP(clientIP); authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	var request auth.DeviceRegisterRequest
	if !h.decodeJSON(w, r, &request) {
		return
	}
	result, authErr := h.service.RegisterDevice(r.Context(), request)
	if authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	h.server.writeJSON(w, r, http.StatusOK, deviceRegisterResponse{OK: true, DeviceRegisterResult: *result})
}

// ListDevices 是 GET /auth/devices（仅 app，v0.4 §7）：本账号全部设备（含已吊销）。
func (h *AuthHandlers) ListDevices(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	result, authErr := h.service.ListDevices(r.Context(), principal)
	if authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	h.server.writeJSON(w, r, http.StatusOK, deviceListResponse{OK: true, DeviceListResult: *result})
}

// RenameDevice 是 PATCH /auth/devices/{deviceId}（app-only；仅当前设备可改名，改别的设备 → 403 forbidden_device）。
func (h *AuthHandlers) RenameDevice(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	deviceID := r.PathValue("deviceId")
	if deviceID == "" {
		h.writeAuthError(w, r, &auth.Error{Code: auth.CodeDeviceNotFound, Message: "设备不存在"})
		return
	}
	var request auth.DevicePatchRequest
	if !h.decodeJSON(w, r, &request) {
		return
	}
	result, authErr := h.service.RenameDevice(r.Context(), principal, deviceID, request.Name)
	if authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	h.server.writeJSON(w, r, http.StatusOK, devicePatchResponse{OK: true, DevicePatchResult: *result})
}

// RevokeDevice 是 DELETE /auth/devices/{deviceId}（app-only）：吊销设备 + 删该设备全部 token。
func (h *AuthHandlers) RevokeDevice(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	deviceID := r.PathValue("deviceId")
	if deviceID == "" {
		h.writeAuthError(w, r, &auth.Error{Code: auth.CodeDeviceNotFound, Message: "设备不存在"})
		return
	}
	if authErr := h.service.RevokeDevice(r.Context(), principal, deviceID); authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	h.server.writeJSON(w, r, http.StatusOK, successResponse{OK: true})
}

// PurgeDevice 是 POST /auth/devices/{deviceId}/purge（app-only）：硬删已吊销设备及其级联。
// 空请求体；成功 200 {ok:true, deviceId}；错误码见 auth.Service.PurgeDevice。
func (h *AuthHandlers) PurgeDevice(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	deviceID := r.PathValue("deviceId")
	if deviceID == "" {
		h.writeAuthError(w, r, &auth.Error{Code: auth.CodeDeviceNotFound, Message: "设备不存在"})
		return
	}
	if authErr := h.service.PurgeDevice(r.Context(), principal, deviceID); authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	h.server.writeJSON(w, r, http.StatusOK, devicePurgeResponse{OK: true, DeviceID: deviceID})
}

// RotateToken 是 POST /auth/token/rotate：同 role 新 token，旧 token 立即失效。
func (h *AuthHandlers) RotateToken(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	result, authErr := h.service.RotateToken(r.Context(), principal)
	if authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	h.server.writeJSON(w, r, http.StatusOK, tokenResponse{OK: true, TokenResult: *result})
}

// Logout 是 POST /auth/logout：吊销当前 token、设备保留。
func (h *AuthHandlers) Logout(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	if authErr := h.service.Logout(r.Context(), principal); authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	h.server.writeJSON(w, r, http.StatusOK, successResponse{OK: true})
}

// Me 是 GET /auth/me：当前账号/设备/token 只读信息。
func (h *AuthHandlers) Me(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	result, authErr := h.service.Me(r.Context(), principal)
	if authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	h.server.writeJSON(w, r, http.StatusOK, meResponse{OK: true, MeResult: *result})
}

// updateProfilePayload 是 PATCH /auth/me 的原样 JSON 字段（区分缺失与类型错误）。
type updateProfilePayload struct {
	Nickname json.RawMessage `json:"nickname"`
	Avatar   json.RawMessage `json:"avatar"`
}

// updateProfileResponse 是 PATCH /auth/me 成功响应：{ok:true, account: AccountDTO}。
type updateProfileResponse struct {
	OK bool `json:"ok"`
	auth.UpdateProfileResult
}

// UpdateProfile 是 PATCH /auth/me：app 本人更新昵称/头像（两个字段可选但至少一项；app-only）。
func (h *AuthHandlers) UpdateProfile(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	var payload updateProfilePayload
	if !h.decodeJSON(w, r, &payload) {
		return
	}
	input := auth.UpdateProfileInput{}
	if rawPresent(payload.Nickname) {
		var value string
		if err := json.Unmarshal(payload.Nickname, &value); err != nil {
			h.writeAuthError(w, r, &auth.Error{Code: auth.CodeInvalidNickname, Message: "昵称需为 1–32 个字符"})
			return
		}
		input.Nickname = &value
	}
	if rawPresent(payload.Avatar) {
		var value string
		if err := json.Unmarshal(payload.Avatar, &value); err != nil {
			h.writeAuthError(w, r, &auth.Error{Code: auth.CodeInvalidAvatar, Message: "头像格式不正确"})
			return
		}
		input.Avatar = &value
	}
	result, authErr := h.service.UpdateProfile(r.Context(), principal, input)
	if authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	h.server.writeJSON(w, r, http.StatusOK, updateProfileResponse{OK: true, UpdateProfileResult: *result})
}

// recoverChallengeResponse 是 POST /auth/recover/challenge 成功响应。
type recoverChallengeResponse struct {
	OK bool `json:"ok"`
	auth.RecoverChallengeResult
}

type deviceRequestCreateResponse struct {
	OK bool `json:"ok"`
	auth.DeviceRequestCreateResult
}

type deviceRequestListResponse struct {
	OK       bool                             `json:"ok"`
	Requests []auth.DeviceRequestStatusResult `json:"requests"`
}

type deviceRequestApproveResponse struct {
	OK bool `json:"ok"`
	auth.DeviceRequestApproveResult
}

type deviceRequestStatusResponse struct {
	OK bool `json:"ok"`
	auth.DeviceRequestStatusResult
}

// CreateDeviceRequest 是 POST /auth/device-requests（公开，密码只在 roles 含 app 时校验）。
func (h *AuthHandlers) CreateDeviceRequest(w http.ResponseWriter, r *http.Request) {
	var request auth.DeviceRequestCreateRequest
	if !h.decodeJSON(w, r, &request) {
		return
	}
	result, authErr := h.service.CreateDeviceRequest(r.Context(), request, h.server.clientIP(r))
	if authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	h.server.writeJSON(w, r, http.StatusOK, deviceRequestCreateResponse{OK: true, DeviceRequestCreateResult: *result})
}

// PollDeviceRequest 是 GET /auth/device-requests/{requestId}（Authorization: Bearer requestToken）。
func (h *AuthHandlers) PollDeviceRequest(w http.ResponseWriter, r *http.Request) {
	token := strings.TrimSpace(r.Header.Get("X-Device-Request-Token"))
	if token == "" {
		// 过渡兼容：旧调试脚本用 Bearer；协议正本要求 X-Device-Request-Token。
		token = bearerFromRequest(r)
	}
	result, authErr := h.service.PollDeviceRequest(r.Context(), r.PathValue("requestId"), token)
	if authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	h.server.writeJSON(w, r, http.StatusOK, deviceRequestStatusResponse{OK: true, DeviceRequestStatusResult: *result})
}

// ListDeviceRequests 是 GET /auth/device-requests（app token）。
func (h *AuthHandlers) ListDeviceRequests(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	requests, authErr := h.service.ListDeviceRequests(r.Context(), principal)
	if authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	h.server.writeJSON(w, r, http.StatusOK, deviceRequestListResponse{OK: true, Requests: requests})
}

// ApproveDeviceRequest 是 POST /auth/device-requests/{requestId}/approve（app token）。
func (h *AuthHandlers) ApproveDeviceRequest(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	var request auth.DeviceRequestApproveRequest
	if !h.decodeJSON(w, r, &request) {
		return
	}
	result, authErr := h.service.ApproveDeviceRequest(r.Context(), principal, r.PathValue("requestId"), request)
	if authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	h.server.writeJSON(w, r, http.StatusOK, deviceRequestApproveResponse{OK: true, DeviceRequestApproveResult: *result})
}

// RejectDeviceRequest 是 POST /auth/device-requests/{requestId}/reject（app token）。
func (h *AuthHandlers) RejectDeviceRequest(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	var request auth.DeviceRequestRejectRequest
	if !h.decodeJSON(w, r, &request) {
		return
	}
	if authErr := h.service.RejectDeviceRequest(r.Context(), principal, r.PathValue("requestId"), request); authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	h.server.writeJSON(w, r, http.StatusOK, map[string]any{"ok": true})
}

// bearerFromRequest 只用于 requestToken 轮询；业务 API 身份仍走鉴权中间件。
func bearerFromRequest(r *http.Request) string {
	header := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(header) <= len("Bearer ") || !strings.EqualFold(header[:len("Bearer ")], "Bearer ") {
		return ""
	}
	return strings.TrimSpace(header[len("Bearer "):])
}

// RecoverChallenge 是 POST /auth/recover/challenge：公开、强限流，返回恢复签名 challenge。
func (h *AuthHandlers) RecoverChallenge(w http.ResponseWriter, r *http.Request) {
	clientIP := h.server.clientIP(r)
	if authErr := h.service.CheckRecoverIP(clientIP); authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	var request auth.RecoverChallengeRequest
	if !h.decodeJSON(w, r, &request) {
		return
	}
	result, authErr := h.service.RecoverChallenge(r.Context(), request)
	if authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	h.server.writeJSON(w, r, http.StatusOK, recoverChallengeResponse{
		OK: true, RecoverChallengeResult: *result,
	})
}

// Recover 是 POST /auth/recover（公开、强限流）：旧恢复私钥签名找回。
func (h *AuthHandlers) Recover(w http.ResponseWriter, r *http.Request) {
	clientIP := h.server.clientIP(r)
	if authErr := h.service.CheckRecoverIP(clientIP); authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	var request auth.RecoverRequest
	if !h.decodeJSON(w, r, &request) {
		return
	}
	result, authErr := h.service.Recover(r.Context(), request)
	if authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	// 找回响应与注册同形（不含恢复种子；新种子只在本机展示）。
	h.server.writeJSON(w, r, http.StatusOK, registerResponse{OK: true, RegisterResult: *result})
}

// DeleteAccount 是 POST /auth/account/delete（仅 app）：注销 tombstone + 级联清理 + 断 SSE。
// 提交成功后尽力清理附件/网盘 blob（S5 §4.3：失败留待对账，不影响注销结果）。
func (h *AuthHandlers) DeleteAccount(w http.ResponseWriter, r *http.Request) {
	principal, ok := h.principal(w, r)
	if !ok {
		return
	}
	var request auth.DeleteAccountRequest
	if !h.decodeJSON(w, r, &request) {
		return
	}
	if authErr := h.service.DeleteAccount(r.Context(), principal, request); authErr != nil {
		h.writeAuthError(w, r, authErr)
		return
	}
	if h.purgeAccount != nil {
		purgeCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), accountPurgeTimeout)
		if err := h.purgeAccount(purgeCtx, principal.AccountID); err != nil {
			h.logger.Warn("注销后 blob 清理失败（留待对账回收）",
				"request_id", requestIDFrom(r), "account_id", principal.AccountID, "err", err)
		}
		cancel()
	}
	h.server.writeJSON(w, r, http.StatusOK, successResponse{OK: true})
}

// accountPurgeTimeout 是注销后 blob 清理的预算（超出即放弃，留待对账）。
const accountPurgeTimeout = 30 * time.Second

// principal 从 context 取鉴权中间件注入的 Principal；缺失时按 401 invalid_token fail closed。
func (h *AuthHandlers) principal(w http.ResponseWriter, r *http.Request) (*auth.Principal, bool) {
	principal, ok := auth.PrincipalFromContext(r.Context())
	if !ok {
		h.server.writeAuthFailure(w, r, auth.InvalidTokenFailure())
		return nil, false
	}
	return principal, true
}

// writeAuthError 把 auth 层 typed error 映射为失败信封（HTTP 状态由 api 错误矩阵唯一推导）。
func (h *AuthHandlers) writeAuthError(w http.ResponseWriter, r *http.Request, authErr *auth.Error) {
	if authErr == nil {
		return
	}
	if authErr.Code == auth.CodeInternal && authErr.Cause != nil {
		h.logger.Error("认证端点内部错误", "request_id", requestIDFrom(r), "err", authErr.Cause)
	}
	h.server.writeAuthFailure(w, r, auth.Failure{
		Code:         authErr.Code,
		Message:      authErr.Message,
		RetryAfterMs: authErr.RetryAfterMs,
	})
}

// decodeJSON 解析请求体：>1 MiB → 413 payload_too_large；解析失败 → 400 invalid_json。
// 返回 false 表示已写出失败信封，调用方应立即返回。
func (h *AuthHandlers) decodeJSON(w http.ResponseWriter, r *http.Request, target any) bool {
	// 先按声明长度拦截（A13：体超 1 MiB 统一 413，即使内容不是合法 JSON）。
	if r.ContentLength > maxAuthBodyBytes {
		h.server.writeFailure(w, r, http.StatusRequestEntityTooLarge, "payload_too_large", "请求体过大", nil)
		return false
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxAuthBodyBytes)
	decoder := json.NewDecoder(r.Body)
	if err := decoder.Decode(target); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			h.server.writeFailure(w, r, http.StatusRequestEntityTooLarge, "payload_too_large", "请求体过大", nil)
			return false
		}
		h.server.writeAuthFailure(w, r, auth.Failure{Code: auth.CodeInvalidJSON, Message: "请求格式不正确"})
		return false
	}
	// 拒绝第二个 JSON 值/尾随非空内容（保持「body 只能是单个 JSON 对象」）。
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		h.server.writeAuthFailure(w, r, auth.Failure{Code: auth.CodeInvalidJSON, Message: "请求格式不正确"})
		return false
	}
	return true
}

// decodeOptionalJSON 用于「请求体可选」的端点：空 body 视为零值，非空时按 decodeJSON 规则解析。
func (h *AuthHandlers) decodeOptionalJSON(w http.ResponseWriter, r *http.Request, target any) bool {
	if r.Body == nil || r.ContentLength == 0 {
		return true
	}
	return h.decodeJSON(w, r, target)
}

// writeAuthFailure 是 FailureWriter 的 api 侧实现：复用错误矩阵与信封唯一实现。
//
// 注意：writeFailure 只在 details 带 retryAfterMs 且状态为 429/503 时补 Retry-After 头（草案 §1.2）。
func (s *Server) writeAuthFailure(w http.ResponseWriter, r *http.Request, failure auth.Failure) {
	apiErr := NewError(failure.Code, failure.Message)
	if failure.RetryAfterMs != nil {
		apiErr.Details = &ErrorDetails{RetryAfterMs: failure.RetryAfterMs}
	}
	s.WriteError(w, r, apiErr)
}

// 集成挂载（由 Batch 2 集成任务在 api.New 中完成；本文件不注册路由）：
//
//	handlers, err := srv.NewAuth(api.AuthDeps{Service: authService, Config: cfg, Logger: logger})
//	authMiddleware, _ := handlers.Middleware()
//	appOnly, _ := handlers.RequireRole(auth.RoleApp)
//	mux.Handle("POST /auth/register", http.HandlerFunc(handlers.Register))
//	mux.Handle("POST /auth/challenge", http.HandlerFunc(handlers.Challenge))
//	mux.Handle("POST /auth/login", http.HandlerFunc(handlers.Login))
//	mux.Handle("POST /auth/devices", http.HandlerFunc(handlers.RegisterDevice))
//	mux.Handle("POST /auth/pairings", authMiddleware(appOnly(http.HandlerFunc(handlers.CreatePairing))))
//	mux.Handle("GET /auth/devices", authMiddleware(http.HandlerFunc(handlers.ListDevices)))
//	mux.Handle("PATCH /auth/devices/{deviceId}", authMiddleware(appOnly(http.HandlerFunc(handlers.RenameDevice))))
//	mux.Handle("DELETE /auth/devices/{deviceId}", authMiddleware(appOnly(http.HandlerFunc(handlers.RevokeDevice))))
//	mux.Handle("POST /auth/devices/{deviceId}/purge", authMiddleware(appOnly(http.HandlerFunc(handlers.PurgeDevice))))
//	mux.Handle("POST /auth/token/rotate", authMiddleware(http.HandlerFunc(handlers.RotateToken)))
//	mux.Handle("POST /auth/logout", authMiddleware(http.HandlerFunc(handlers.Logout)))
//	mux.Handle("GET /auth/me", authMiddleware(http.HandlerFunc(handlers.Me)))
