// 本文件实现 Principal、请求上下文传递与 Bearer 鉴权中间件（草案 §2.4、S4 §2.1/§2.2/§7）。
//
// 固定校验顺序（错误码稳定，S4 §2.2）：
//  1. Authorization 头缺失/格式错 → 401 invalid_token；
//  2. 摘要查 token 行不存在 → 401 invalid_token；
//  3. token 已吊销 → 401 invalid_token；
//  4. token 已被替换（轮换/再登录）→ 401 invalid_token；
//  5. token 已过期（开启 token.ttl 时）→ 401 invalid_token；
//  6. token 行设备不存在或设备已吊销 → 401 invalid_token；
//  7. 带 X-Device-Id 且与 token 设备不符 → 401 device_mismatch；
//  8. 账号已注销/被封禁 → 401 invalid_token（封禁原因只在登录验签后以 403 返回）。
//
// 依赖倒置：本包不 import internal/api（否则与 api→auth 形成循环依赖），失败信封由 api 层通过
// FailureWriter 注入；信封的唯一实现仍是 internal/api/reply.go（S1 §8）。
package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"pod-server-go/internal/store"
)

// Principal 是鉴权成功后的请求身份（唯一可信来源，草案 §2.1/§2.4）。
//
// handler 一律从 Principal 推导身份字段，不采信 body/path 里的 sender/ownerAccountId/role（S4 §1）。
type Principal struct {
	// AccountID 是 token 绑定账号。
	AccountID string
	// DeviceID 是 token 绑定设备。
	DeviceID string
	// TokenID 是 tokens 内部流水号（不对外；SSE 断连定位用）。
	TokenID int64
	// Role 是 token 角色（app|harness）。
	Role Role
	// Digest 是当前 token 的 sha256 摘要（内部字段：仅供登出吊销；不对外、不写日志）。
	Digest string
}

// principalContextKey 是 Principal 在 context 中的键。
type principalContextKey struct{}

// WithPrincipal 把 Principal 放入 context（鉴权中间件内部使用）。
func WithPrincipal(ctx context.Context, principal *Principal) context.Context {
	return context.WithValue(ctx, principalContextKey{}, principal)
}

// PrincipalFromContext 取出 Principal；未经过鉴权中间件时返回 (nil, false)。
func PrincipalFromContext(ctx context.Context) (*Principal, bool) {
	principal, ok := ctx.Value(principalContextKey{}).(*Principal)
	return principal, ok && principal != nil
}

// Failure 是鉴权/角色失败的协议描述；HTTP 状态由 code 经 api.StatusForCode 唯一推导。
type Failure struct {
	// Code 是草案 §1.5 错误码。
	Code string
	// Message 是中文用户文案。
	Message string
	// RetryAfterMs 仅 429 使用（写进 details 并补 Retry-After 头）。
	RetryAfterMs *int64
}

// FailureWriter 由 api 层实现：用既有助手写出失败信封（api 的 writeFailure/WriteError）。
type FailureWriter func(w http.ResponseWriter, r *http.Request, failure Failure)

// MiddlewareOptions 配置 Bearer 鉴权中间件。
type MiddlewareOptions struct {
	// OnFailure 必填：写出失败信封（api 层实现，避免 auth→api 循环依赖）。
	OnFailure FailureWriter
	// DisableTouchLastSeen 为 true 时不更新 devices.last_seen_at（默认更新，≥60s 节流）。
	DisableTouchLastSeen bool
}

// InvalidTokenFailure 是「缺少/失效凭证」的标准失败描述（api 层 handler 兜底用）。
func InvalidTokenFailure() Failure {
	return Failure{Code: CodeInvalidToken, Message: messageInvalidToken}
}

// Middleware 返回 Bearer 鉴权中间件：成功时把 Principal 注入 request context。
//
// 挂载位置（S1 §3.2 固定中间件顺序）：requestId → 日志 → recover → CORS → **鉴权** → 限流 → handler。
func (s *Service) Middleware(opts MiddlewareOptions) (func(http.Handler) http.Handler, error) {
	if opts.OnFailure == nil {
		return nil, errors.New("auth: Middleware 需要 OnFailure（由 api 层注入失败信封实现）")
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			bearer, ok := parseBearerHeader(r.Header.Get("Authorization"))
			if !ok {
				opts.OnFailure(w, r, InvalidTokenFailure())
				return
			}
			principal, authErr := s.Authenticate(r.Context(), bearer, strings.TrimSpace(r.Header.Get("X-Device-Id")))
			if authErr != nil {
				if authErr.Code == CodeInternal {
					s.log.Error("auth.authenticate.internal", "err", authErr.Cause)
				}
				opts.OnFailure(w, r, Failure{
					Code:         authErr.Code,
					Message:      authErr.Message,
					RetryAfterMs: authErr.RetryAfterMs,
				})
				return
			}
			if !opts.DisableTouchLastSeen {
				s.touchLastSeen(principal.AccountID, principal.DeviceID, s.nowMillis())
			}
			next.ServeHTTP(w, r.WithContext(WithPrincipal(r.Context(), principal)))
		})
	}, nil
}

// RequireRole 返回角色门禁中间件：Principal 缺失 → 401 invalid_token；角色不允许 → 403 forbidden_role（S4 §7）。
//
// 角色差异只表现为端点可用集，不进入 ACL 数据结构；挂载在鉴权中间件之后。
func (s *Service) RequireRole(onFailure FailureWriter, roles ...Role) (func(http.Handler) http.Handler, error) {
	if onFailure == nil {
		return nil, errors.New("auth: RequireRole 需要 onFailure（由 api 层注入失败信封实现）")
	}
	allowed := make(map[Role]struct{}, len(roles))
	for _, role := range roles {
		allowed[role] = struct{}{}
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			principal, ok := PrincipalFromContext(r.Context())
			if !ok {
				onFailure(w, r, InvalidTokenFailure())
				return
			}
			if len(allowed) > 0 {
				if _, ok := allowed[principal.Role]; !ok {
					onFailure(w, r, Failure{Code: CodeForbiddenRole, Message: messageForbiddenRole})
					return
				}
			}
			next.ServeHTTP(w, r)
		})
	}, nil
}

// Authenticate 校验 Bearer token 并按固定顺序复验设备与账号状态，成功返回 Principal。
func (s *Service) Authenticate(ctx context.Context, bearer, deviceHeader string) (*Principal, *Error) {
	// token 形态：base64url(无填充) 43 字符；形态不符直接 401（避免无谓查库）。
	if len(bearer) != TokenLength {
		return nil, newError(CodeInvalidToken, messageInvalidToken)
	}
	now := s.nowMillis()
	digest := TokenDigest(bearer)

	token, err := s.repo.FindToken(ctx, digest)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, newError(CodeInvalidToken, messageInvalidToken)
		}
		return nil, internalError(err)
	}
	if !DigestEqual(token.Digest, digest) {
		// 防御性冗余：库内摘要与计算摘要不一致视为无效（不应发生）。
		return nil, newError(CodeInvalidToken, messageInvalidToken)
	}
	if authErr := CheckTokenUsable(token, now); authErr != nil {
		return nil, authErr
	}

	device, err := s.repo.GetDevice(ctx, token.AccountID, token.DeviceID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, newError(CodeInvalidToken, messageInvalidToken)
		}
		return nil, internalError(err)
	}
	if device.RevokedAt != nil {
		return nil, newError(CodeInvalidToken, messageInvalidToken)
	}

	// X-Device-Id 可选：带了必须等于 token 绑定设备（token 是设备归属唯一权威）。
	if deviceHeader != "" && deviceHeader != token.DeviceID {
		return nil, newError(CodeDeviceMismatch, messageDeviceMismatch)
	}

	account, err := s.repo.GetAccount(ctx, token.AccountID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, newError(CodeInvalidToken, messageInvalidToken)
		}
		return nil, internalError(err)
	}
	if account.DeletedAt != nil || account.BannedAt != nil {
		return nil, newError(CodeInvalidToken, messageInvalidToken)
	}

	return &Principal{
		AccountID: token.AccountID,
		DeviceID:  token.DeviceID,
		TokenID:   token.ID,
		Role:      Role(token.Role),
		Digest:    digest,
	}, nil
}

// parseBearerHeader 解析 Authorization: Bearer <token>；scheme 大小写不敏感，token 不可为空。
func parseBearerHeader(header string) (string, bool) {
	const scheme = "bearer "
	if len(header) <= len(scheme) || !strings.EqualFold(header[:len(scheme)], scheme) {
		return "", false
	}
	token := strings.TrimSpace(header[len(scheme):])
	if token == "" {
		return "", false
	}
	return token, true
}
