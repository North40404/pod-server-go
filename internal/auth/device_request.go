// 新设备/桥接入网 pending 与批准（v0.4 §6）。
//
// 创建：新设备自签 proof（roles + newDevicePubkey + at）；roles 含 app 时必须同时提供密码。
// 轮询：只凭 requestToken（128-bit，服务端只存 sha256）查看自己那条 pending。
// 批准/拒绝：仅 trusted app 设备；批准 canonical 绑定 requestId/newDevicePubkey/fingerprint/roles。
package auth

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"pod-server-go/internal/store"
)

const (
	// DeviceRequestTTL 是 pending 有效期（v0.4 §6.1：10 分钟）。
	DeviceRequestTTL = 10 * 60 * 1000
	// deviceRequestsPerAccount 是同账号 pending 上限（v0.4 §6.1：≤2）。
	deviceRequestsPerAccount = 2
)

// DeviceRequestDeviceInput 是 pending create 请求体里的 device 对象（与注册的 device{} 同形）。
type DeviceRequestDeviceInput struct {
	// Pubkey 是新设备 Ed25519 公钥（base64url 无填充 32 字节）。
	Pubkey string `json:"pubkey"`
	// Name 可选：未提供/空白时由服务端按 Platform 分配默认名；非空沿用 1–32 字符校验
	// （给 harness/桥接自报名字留口；app 客户端不再上传）。
	Name string `json:"name,omitempty"`
	// Platform 是平台展示字段（可选；决定服务端默认设备名）。
	Platform string `json:"platform"`
}

// DeviceRequestCreateRequest 是 POST /auth/device-requests 请求体（v0.4 §6.1：device 嵌套）。
type DeviceRequestCreateRequest struct {
	AccountID string                   `json:"accountId"`
	Password  string                   `json:"password"`
	Roles     []string                 `json:"roles"`
	Device    DeviceRequestDeviceInput `json:"device"`
	Proof     RecoveryProofInput       `json:"proof"`
}

// DeviceRequestCreateResult 是创建 pending 的响应。
type DeviceRequestCreateResult struct {
	RequestID    string   `json:"requestId"`
	RequestToken string   `json:"requestToken"`
	DeviceID     string   `json:"deviceId"`
	Fingerprint  string   `json:"fingerprint"`
	Roles        []string `json:"roles"`
	ExpiresAt    int64    `json:"expiresAt"`
	ServerTime   int64    `json:"serverTime"`
}

// DeviceRequestStatusResult 是轮询/列表中的 pending 状态。
type DeviceRequestStatusResult struct {
	RequestID       string                   `json:"requestId"`
	State           store.DeviceRequestState `json:"state"`
	DeviceID        string                   `json:"deviceId"`
	NewDevicePubkey string                   `json:"newDevicePubkey"`
	DeviceName      string                   `json:"deviceName"`
	Platform        *string                  `json:"platform"`
	Fingerprint     string                   `json:"fingerprint"`
	Roles           []string                 `json:"roles"`
	ExpiresAt       int64                    `json:"expiresAt"`
	CreatedAt       int64                    `json:"createdAt"`
}

// DeviceRequestApproveRequest 是 POST /auth/device-requests/{id}/approve 请求体。
type DeviceRequestApproveRequest struct {
	At        int64  `json:"at"`
	Signature string `json:"signature"`
}

// DeviceRequestApproveResult 是批准响应。
type DeviceRequestApproveResult struct {
	RequestID string                   `json:"requestId"`
	DeviceID  string                   `json:"deviceId"`
	State     store.DeviceRequestState `json:"state"`
}

// DeviceRequestRejectRequest 是拒绝请求体。
type DeviceRequestRejectRequest struct {
	Reason string `json:"reason"`
}

// CreatePendingCommand 是创建 pending 的事务入参（服务端已生成 requestToken 摘要）。
type CreatePendingCommand struct {
	AccountID        string
	Roles            []string
	RolesJSON        string
	Pubkey           string
	Fingerprint      string
	Name             string
	Platform         *string
	RequestTokenHash string
	Now              int64
	ExpiresAt        int64
	MaxDevices       int
}

// CreatePendingResult 是创建 pending 的事务结果。
type CreatePendingResult struct {
	RequestID string
	DeviceID  string
	ExpiresAt int64
}

// ApprovePendingCommand 是批准事务入参。
type ApprovePendingCommand struct {
	AccountID        string
	RequestID        string
	ApproverDeviceID string
	Now              int64
	MaxDevices       int
}

// ApprovePendingResult 是批准事务结果。
type ApprovePendingResult struct {
	DeviceID string
	Roles    []string
}

// DeviceRequestAdmin 是 pending 的复合写事务端口（store 适配器见 repo_device_requests.go）。
type DeviceRequestAdmin interface {
	CreatePending(ctx context.Context, cmd CreatePendingCommand) (CreatePendingResult, error)
	ApprovePending(ctx context.Context, cmd ApprovePendingCommand) (ApprovePendingResult, error)
	RejectPending(ctx context.Context, accountID, requestID, approverDeviceID string, now int64) error
}

// CreateDeviceRequest 实现 POST /auth/device-requests。
func (s *Service) CreateDeviceRequest(ctx context.Context, req DeviceRequestCreateRequest, clientIP string) (*DeviceRequestCreateResult, *Error) {
	// 先扣 IP + 全站尝试预算（早于验 proof/密码，挡住 Argon2/Ed25519 消耗）；
	// 不按 accountId 做硬拒绝：accountId 公开，不能成为锁死账号主人的工具。
	if authErr := s.checkDeviceRequestCreateBudget(clientIP); authErr != nil {
		return nil, authErr
	}
	accountID, ok := NormalizeAccountID(req.AccountID)
	if !ok {
		return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
	}
	roles, authErr := normalizeRoles(req.Roles)
	if authErr != nil {
		return nil, authErr
	}
	if isHarnessOnlyRoles(roles) {
		if authErr := s.allow(limiterKeyDeviceRequestCreateHarnessIP+clientIP,
			s.cfg.RateLimits.DeviceRequestCreateHarnessIP, s.cfg.RateLimits.DeviceRequestCreateHarnessIPWindow); authErr != nil {
			return nil, authErr
		}
	}
	publicKey, authErr := ParseDevicePubkey(req.Device.Pubkey)
	if authErr != nil {
		return nil, authErr
	}
	devicePubkey := EncodePublicKey(publicKey)
	if authErr := s.verifyDeviceRequestProof(accountID, roles, devicePubkey, req.Proof); authErr != nil {
		return nil, authErr
	}
	// 设备名：未提供/空白 → 按 platform 分配服务端默认名；非空沿用既有校验（桥接可自报名字）。
	deviceName := DefaultDeviceName(req.Device.Platform)
	if strings.TrimSpace(req.Device.Name) != "" {
		deviceName, authErr = NormalizeDeviceName(req.Device.Name)
		if authErr != nil {
			return nil, authErr
		}
	}
	platform := NormalizePlatform(req.Device.Platform)

	account, err := s.repo.GetAccount(ctx, accountID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
		}
		return nil, internalError(err)
	}
	if account.DeletedAt != nil || account.BannedAt != nil {
		return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
	}
	if containsRole(roles, string(RoleApp)) {
		if s.passwords == nil || account.PasswordHash == nil {
			return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
		}
		verified, err := s.passwords.Verify(*account.PasswordHash, req.Password)
		if err != nil {
			return nil, internalError(err)
		}
		if !verified {
			s.log.Warn("auth.device_request.fail", "reason", "bad_password", "account_id", accountID)
			s.noteDeviceRequestAccountFailure(accountID)
			return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
		}
	}
	if s.deviceRequests == nil {
		return nil, internalError(errors.New("auth: 未注入 DeviceRequestAdmin"))
	}
	tokenPlain, tokenDigest, err := GenerateRequestToken(s.random)
	if err != nil {
		return nil, internalError(err)
	}
	rolesJSON, err := json.Marshal(roles)
	if err != nil {
		return nil, internalError(err)
	}
	now := s.nowMillis()
	created, err := s.deviceRequests.CreatePending(ctx, CreatePendingCommand{
		AccountID:        accountID,
		Roles:            roles,
		RolesJSON:        string(rolesJSON),
		Pubkey:           devicePubkey,
		Fingerprint:      Fingerprint(publicKey),
		Name:             deviceName,
		Platform:         platform,
		RequestTokenHash: tokenDigest,
		Now:              now,
		ExpiresAt:        now + DeviceRequestTTL,
		MaxDevices:       s.cfg.MaxDevicesPerAccount,
	})
	if err != nil {
		var authErr *Error
		if errors.As(err, &authErr) {
			return nil, authErr
		}
		return nil, internalError(err)
	}
	s.emitEvent(Event{
		Kind:      EventDeviceRequestCreated,
		AccountID: accountID,
		DeviceRequest: &DeviceRequestStatusResult{
			RequestID: created.RequestID, State: store.DeviceRequestStatePending, DeviceID: created.DeviceID,
			NewDevicePubkey: devicePubkey, DeviceName: deviceName, Platform: platform,
			Fingerprint: Fingerprint(publicKey), Roles: roles,
			ExpiresAt: created.ExpiresAt, CreatedAt: now,
		},
	})
	return &DeviceRequestCreateResult{
		RequestID:    created.RequestID,
		RequestToken: tokenPlain,
		DeviceID:     created.DeviceID,
		Fingerprint:  Fingerprint(publicKey),
		Roles:        roles,
		ExpiresAt:    created.ExpiresAt,
		ServerTime:   now,
	}, nil
}

// PollDeviceRequest 实现 GET /auth/device-requests/{requestId}（Authorization: requestToken）。
func (s *Service) PollDeviceRequest(ctx context.Context, requestID, requestToken string) (*DeviceRequestStatusResult, *Error) {
	if strings.TrimSpace(requestToken) == "" {
		return nil, newError(CodeDeviceRequestNotFound, messageDeviceRequestNotFound)
	}
	hash := TokenDigest(requestToken)
	request, err := s.repo.GetDeviceRequestByTokenHash(ctx, hash)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, newError(CodeDeviceRequestNotFound, messageDeviceRequestNotFound)
		}
		return nil, internalError(err)
	}
	if request.ID != requestID {
		return nil, newError(CodeDeviceRequestNotFound, messageDeviceRequestNotFound)
	}
	// 正常新设备固定每 2s 轮询一次（约 30/min）；按 request 限 60/min，留 2 倍余量，
	// 不与创建桶共用，也不按 IP 连坐共享出口。
	if authErr := s.allow(limiterKeyDeviceRequestPoll+request.ID,
		s.cfg.RateLimits.DeviceRequestPoll, s.cfg.RateLimits.DeviceRequestPollWindow); authErr != nil {
		return nil, authErr
	}
	now := s.nowMillis()
	if request.State == store.DeviceRequestStatePending && request.ExpiresAt <= now {
		request.State = store.DeviceRequestStateExpired
	}
	return deviceRequestStatus(request), nil
}

// requireTrustedApp 校验 app-only 设备请求入口：principal 非空 → role=app → 该设备 roles 含 app。
// 错误码保持不变：invalid_token / forbidden_role / forbidden_device；repo 失败→internal。
func (s *Service) requireTrustedApp(ctx context.Context, principal *Principal) *Error {
	if principal == nil {
		return newError(CodeInvalidToken, messageInvalidToken)
	}
	if principal.Role != RoleApp {
		return newError(CodeForbiddenRole, messageForbiddenRole)
	}
	roles, err := s.repo.ListDeviceRoles(ctx, principal.DeviceID)
	if err != nil {
		return internalError(err)
	}
	if !containsRole(roles, string(RoleApp)) {
		return newError(CodeForbiddenDevice, messageForbiddenDevice)
	}
	return nil
}

// ListDeviceRequests 实现 GET /auth/device-requests（app token）。
func (s *Service) ListDeviceRequests(ctx context.Context, principal *Principal) ([]DeviceRequestStatusResult, *Error) {
	if authErr := s.requireTrustedApp(ctx, principal); authErr != nil {
		return nil, authErr
	}
	if authErr := s.checkTrustedDeviceRequestBudget(principal); authErr != nil {
		return nil, authErr
	}
	requests, err := s.repo.ListPendingDeviceRequests(ctx, principal.AccountID)
	if err != nil {
		return nil, internalError(err)
	}
	now := s.nowMillis()
	out := make([]DeviceRequestStatusResult, 0, len(requests))
	for index := range requests {
		request := &requests[index]
		if request.ExpiresAt <= now {
			continue
		}
		out = append(out, *deviceRequestStatus(request))
	}
	return out, nil
}

// ApproveDeviceRequest 实现 POST /auth/device-requests/{id}/approve（app token）。
func (s *Service) ApproveDeviceRequest(ctx context.Context, principal *Principal, requestID string, req DeviceRequestApproveRequest) (*DeviceRequestApproveResult, *Error) {
	if authErr := s.requireTrustedApp(ctx, principal); authErr != nil {
		return nil, authErr
	}
	if authErr := s.checkTrustedDeviceRequestBudget(principal); authErr != nil {
		return nil, authErr
	}
	request, err := s.repo.GetDeviceRequest(ctx, principal.AccountID, requestID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, newError(CodeDeviceRequestNotFound, messageDeviceRequestNotFound)
		}
		return nil, internalError(err)
	}
	if request.State == store.DeviceRequestStateApproved {
		// 已批准：幂等 200，返回同一 deviceId（v0.4 §6.4）。
		return &DeviceRequestApproveResult{
			RequestID: request.ID,
			DeviceID:  request.DeviceID,
			State:     store.DeviceRequestStateApproved,
		}, nil
	}
	if request.State != store.DeviceRequestStatePending {
		return nil, newError(CodeDeviceRequestAlreadyResolved, messageDeviceRequestResolved)
	}
	now := s.nowMillis()
	if req.At < now-recoveryProofWindowMS || req.At > now+recoveryProofWindowMS {
		return nil, newError(CodeInvalidProof, messageInvalidProof)
	}
	approver, err := s.repo.GetDevice(ctx, principal.AccountID, principal.DeviceID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, newError(CodeForbiddenDevice, messageForbiddenDevice)
		}
		return nil, internalError(err)
	}
	signature, sigErr := DecodeSignature(req.Signature)
	if sigErr != nil {
		return nil, newError(CodeInvalidSignature, messageInvalidSignature)
	}
	roles, authErr := rolesFromJSON(request.RolesJSON)
	if authErr != nil {
		return nil, authErr
	}
	canonical, authErr := CanonicalApproveDevice(principal.AccountID, request.ID,
		request.Pubkey, request.Fingerprint, roles, req.At)
	if authErr != nil {
		return nil, authErr
	}
	publicKey, authErr := ParseDevicePubkey(approver.Pubkey)
	if authErr != nil {
		return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
	}
	if !VerifyCanonical(publicKey, canonical, signature) {
		return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
	}
	if s.deviceRequests == nil {
		return nil, internalError(errors.New("auth: 未注入 DeviceRequestAdmin"))
	}
	result, err := s.deviceRequests.ApprovePending(ctx, ApprovePendingCommand{
		AccountID:        principal.AccountID,
		RequestID:        request.ID,
		ApproverDeviceID: principal.DeviceID,
		Now:              s.nowMillis(),
		MaxDevices:       s.cfg.MaxDevicesPerAccount,
	})
	if err != nil {
		var e *Error
		if errors.As(err, &e) {
			return nil, e
		}
		return nil, internalError(err)
	}
	s.emitEvent(Event{
		Kind:      EventDeviceRequestResolved,
		AccountID: principal.AccountID,
		DeviceRequest: &DeviceRequestStatusResult{
			RequestID: request.ID, State: store.DeviceRequestStateApproved, DeviceID: result.DeviceID,
			NewDevicePubkey: request.Pubkey, DeviceName: request.Name, Platform: request.Platform,
			Fingerprint: request.Fingerprint, Roles: result.Roles, ExpiresAt: request.ExpiresAt,
			CreatedAt: request.CreatedAt,
		},
	})
	return &DeviceRequestApproveResult{
		RequestID: request.ID,
		DeviceID:  result.DeviceID,
		State:     store.DeviceRequestStateApproved,
	}, nil
}

// RejectDeviceRequest 实现 POST /auth/device-requests/{id}/reject（app token）。
func (s *Service) RejectDeviceRequest(ctx context.Context, principal *Principal, requestID string, req DeviceRequestRejectRequest) *Error {
	if authErr := s.requireTrustedApp(ctx, principal); authErr != nil {
		return authErr
	}
	if authErr := s.checkTrustedDeviceRequestBudget(principal); authErr != nil {
		return authErr
	}
	request, err := s.repo.GetDeviceRequest(ctx, principal.AccountID, requestID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return newError(CodeDeviceRequestNotFound, messageDeviceRequestNotFound)
		}
		return internalError(err)
	}
	if request.State == store.DeviceRequestStateRejected {
		return nil // 已拒绝：幂等 200（v0.4 §6.4）。
	}
	if s.deviceRequests == nil {
		return internalError(errors.New("auth: 未注入 DeviceRequestAdmin"))
	}
	if err := s.deviceRequests.RejectPending(ctx, principal.AccountID, requestID, principal.DeviceID, s.nowMillis()); err != nil {
		var e *Error
		if errors.As(err, &e) {
			return e
		}
		return internalError(err)
	}
	roles, _ := rolesFromJSON(request.RolesJSON)
	s.emitEvent(Event{
		Kind:      EventDeviceRequestResolved,
		AccountID: principal.AccountID,
		DeviceRequest: &DeviceRequestStatusResult{
			RequestID: request.ID, State: store.DeviceRequestStateRejected, DeviceID: request.DeviceID,
			NewDevicePubkey: request.Pubkey, DeviceName: request.Name, Platform: request.Platform,
			Fingerprint: request.Fingerprint, Roles: roles, ExpiresAt: request.ExpiresAt,
			CreatedAt: request.CreatedAt,
		},
	})
	return nil
}

func (s *Service) verifyDeviceRequestProof(accountID string, roles []string, pubkey string, proof RecoveryProofInput) *Error {
	now := s.nowMillis()
	if proof.At < now-recoveryProofWindowMS || proof.At > now+recoveryProofWindowMS {
		return newError(CodeInvalidProof, messageInvalidProof)
	}
	signature, err := DecodeSignature(proof.Signature)
	if err != nil {
		return newError(CodeInvalidProof, messageInvalidProof)
	}
	canonical, authErr := CanonicalDeviceRequest(accountID, roles, pubkey, proof.At)
	if authErr != nil {
		return authErr
	}
	key, authErr := ParseDevicePubkey(pubkey)
	if authErr != nil {
		return authErr
	}
	if !VerifyCanonical(key, canonical, signature) {
		return newError(CodeInvalidProof, messageInvalidProof)
	}
	return nil
}

// checkDeviceRequestCreateBudget 是 POST /auth/device-requests 的通用尝试预算：
// 每 IP 分钟桶 + 小时桶 + 全站小时桶；不设账号硬桶（公开 accountId 防锁死）。
func (s *Service) checkDeviceRequestCreateBudget(clientIP string) *Error {
	if authErr := s.allow(limiterKeyDeviceRequestCreateIP+clientIP,
		s.cfg.RateLimits.DeviceRequestCreateIP, s.cfg.RateLimits.DeviceRequestCreateIPWindow); authErr != nil {
		return authErr
	}
	if authErr := s.allow(limiterKeyDeviceRequestCreateIPHour+clientIP,
		s.cfg.RateLimits.DeviceRequestCreateIPHour, s.cfg.RateLimits.DeviceRequestCreateIPHourWindow); authErr != nil {
		return authErr
	}
	return s.allow(limiterKeyDeviceRequestCreateGlobal,
		s.cfg.RateLimits.DeviceRequestCreateGlobal, s.cfg.RateLimits.DeviceRequestCreateGlobalWindow)
}

// isHarnessOnlyRoles 判断是否纯 harness（不需要密码的申请路径，适用更严 IP 桶）。
func isHarnessOnlyRoles(roles []string) bool {
	return len(roles) == 1 && roles[0] == string(RoleHarness)
}

// noteDeviceRequestAccountFailure 只计数/告警，**不作为拒绝条件**：
// 攻击者不能靠公开 accountId 消耗账号桶来阻断主人带正确凭据的申请。
func (s *Service) noteDeviceRequestAccountFailure(accountID string) {
	allowed, retryAfter := s.limiter.Allow(limiterKeyDeviceRequestAccountFailure+accountID,
		s.cfg.RateLimits.DeviceRequestAccountFailure, s.cfg.RateLimits.DeviceRequestAccountFailureWindow)
	if !allowed {
		s.log.Warn("auth.device_request.account_failure_burst", "account_id", accountID,
			"retry_after_ms", retryAfter.Milliseconds())
	}
}

// checkTrustedDeviceRequestBudget 是已认证 app 设备的 pending 列表/批准/拒绝共享宽限桶。
func (s *Service) checkTrustedDeviceRequestBudget(principal *Principal) *Error {
	key := principal.AccountID + "\x00" + principal.DeviceID
	return s.allow(limiterKeyDeviceRequestTrusted+key,
		s.cfg.RateLimits.DeviceRequestTrusted, s.cfg.RateLimits.DeviceRequestTrustedWindow)
}

func deviceRequestStatus(request *store.DeviceRequest) *DeviceRequestStatusResult {
	roles, err := rolesFromJSON(request.RolesJSON)
	if err != nil {
		roles = nil
	}
	return &DeviceRequestStatusResult{
		RequestID:       request.ID,
		State:           request.State,
		DeviceID:        request.DeviceID,
		NewDevicePubkey: request.Pubkey,
		DeviceName:      request.Name,
		Platform:        request.Platform,
		Fingerprint:     request.Fingerprint,
		Roles:           roles,
		ExpiresAt:       request.ExpiresAt,
		CreatedAt:       request.CreatedAt,
	}
}

func normalizeRoles(raw []string) ([]string, *Error) {
	roles := make([]string, 0, len(raw))
	for _, role := range raw {
		switch role {
		case string(RoleApp), string(RoleHarness):
			roles = append(roles, role)
		default:
			return nil, newError(CodeInvalidRoles, messageInvalidRoles)
		}
	}
	canonical, err := CanonicalRoles(roles)
	if err != nil {
		return nil, err
	}
	return strings.Split(canonical, ","), nil
}

func rolesFromJSON(raw string) ([]string, *Error) {
	var roles []string
	if err := json.Unmarshal([]byte(raw), &roles); err != nil {
		return nil, newError(CodeInvalidRoles, messageInvalidRoles)
	}
	return normalizeRoles(roles)
}
