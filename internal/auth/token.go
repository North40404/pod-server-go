// 本文件实现 token 原语与生命周期：32 字节 CSPRNG 明文 → sha256 hex 摘要、恒时比较、
// 状态判定，以及「签发时替换同设备同 role 旧 token」的写入路径。
//
// 契约（草案 §2.4、01 §7.1/§7.3、S4 §2.1）：
//   - token = 32 字节 CSPRNG → base64url（无填充，43 字符）；明文只在签发响应出现一次；
//   - 库内只存 sha256(token) hex 摘要（64 字符），比较恒时；
//   - token 绑定 (account_id, device_id, role)，同设备同 role 至多一条活动 token：
//     再登录/轮换 = 旧行置 superseded_at（部分唯一索引 ux_tokens_active 兜底）；
//   - v4.0 无过期（expires_at 恒 NULL）；保留过期判定以支持 token.ttl 配置位。
package auth

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"io"

	"pod-server-go/internal/store"
)

// Role 是 token 角色（草案 §2.4：app=人/桌面/安卓，harness=桥接/DSH）。
type Role string

// 角色取值（与 store.TokenRoleApp / store.TokenRoleHarness 一致）。
const (
	// RoleApp 是用户设备角色（缺省值）。
	RoleApp Role = store.TokenRoleApp
	// RoleHarness 是桥接/harness 角色。
	RoleHarness Role = store.TokenRoleHarness
)

// ParseRole 解析登录请求声明的 role：空串缺省 app，非法取值 → 400 invalid_role。
func ParseRole(raw string) (Role, *Error) {
	switch Role(raw) {
	case "":
		return RoleApp, nil
	case RoleApp:
		return RoleApp, nil
	case RoleHarness:
		return RoleHarness, nil
	default:
		return "", newError(CodeInvalidRole, messageInvalidRole)
	}
}

// ValidRole 判断角色取值是否合法。
func ValidRole(role Role) bool {
	return role == RoleApp || role == RoleHarness
}

// containsRole 判断设备角色集合是否包含目标角色。
func containsRole(roles []string, want string) bool {
	for _, role := range roles {
		if role == want {
			return true
		}
	}
	return false
}

// issuedToken 是一次成功签发的结果（明文只出现一次，摘要落库）。
type issuedToken struct {
	// Plain 是返回给客户端的 token 明文（base64url 无填充，43 字符）。
	Plain string
	// Digest 是落库的 sha256 摘要（hex，64 字符）。
	Digest string
	// ID 是 tokens 内部流水号（不对外）。
	ID int64
	// CreatedAt 是签发时间（UTC 毫秒）。
	CreatedAt int64
}

// GenerateToken 生成 32 字节 CSPRNG token 明文与 sha256 hex 摘要（01 §7.1）。
func GenerateToken(random io.Reader) (plain, digest string, err error) {
	buffer := make([]byte, SecretBytes)
	if _, err := io.ReadFull(random, buffer); err != nil {
		return "", "", wrapError(CodeInternal, messageInternal, err)
	}
	plain = EncodeBase64URL(buffer)
	return plain, TokenDigest(plain), nil
}

// GenerateRequestToken 生成 128-bit requestToken（base64url 无填充 22 字符）与 sha256 摘要。
// 它只用于新设备轮询自己那条 pending，不是访问 token。
func GenerateRequestToken(random io.Reader) (plain, digest string, err error) {
	buffer := make([]byte, 16)
	if _, err := io.ReadFull(random, buffer); err != nil {
		return "", "", wrapError(CodeInternal, messageInternal, err)
	}
	plain = EncodeBase64URL(buffer)
	return plain, TokenDigest(plain), nil
}

// TokenDigest 返回 sha256(token) 的小写 hex 摘要（64 字符；库内唯一约束 UNIQUE(tokens.digest)）。
func TokenDigest(plain string) string {
	return sha256Hex([]byte(plain))
}

// DigestEqual 恒时比较两个 sha256 hex 摘要（长度/编码不同视为不相等）。
func DigestEqual(stored, computed string) bool {
	storedBytes, err := hex.DecodeString(stored)
	if err != nil {
		return false
	}
	computedBytes, err := hex.DecodeString(computed)
	if err != nil {
		return false
	}
	return subtle.ConstantTimeCompare(storedBytes, computedBytes) == 1
}

// ConstantTimeStringEqual 恒时比较两个短字符串（邀请码等低熵口令；长度不同直接 false）。
func ConstantTimeStringEqual(expected, actual string) bool {
	return subtle.ConstantTimeCompare([]byte(expected), []byte(actual)) == 1
}

// CheckTokenUsable 按草案 §2.2 校验 token 行的可用性：
// 不存在的行（nil）、已吊销、已被替换、已过期 → 401 invalid_token（不向外复述原因，避免探测）。
//
// 设备/账号状态复验不在这里：由中间件在 token 行通过后继续校验（同一错误码，顺序固定）。
func CheckTokenUsable(token *store.Token, now int64) *Error {
	switch {
	case token == nil:
		return newError(CodeInvalidToken, messageInvalidToken)
	case token.RevokedAt != nil:
		return newError(CodeInvalidToken, messageInvalidToken)
	case token.SupersededAt != nil:
		return newError(CodeInvalidToken, messageInvalidToken)
	case token.ExpiresAt != nil && now >= *token.ExpiresAt:
		return newError(CodeInvalidToken, messageInvalidToken)
	default:
		return nil
	}
}

// issueToken 在同一写事务内「先替换同 (deviceId, role) 的活动 token，再插入新 token」。
//
// 顺序不可颠倒：部分唯一索引 ux_tokens_active(device_id, role) WHERE 活动 要求旧行先失效；
// 事务保证「要么旧 token 失效且有新 token，要么什么都没发生」（S2 §3.3、草案 §2.4）。
func (s *Service) issueToken(ctx context.Context, accountID, deviceID string, role Role) (issuedToken, error) {
	now := s.nowMillis()
	issued := issuedToken{}
	err := s.repo.WithinTx(ctx, func(tx TxRepository) error {
		if err := tx.SupersedeActiveTokens(ctx, deviceID, string(role), now); err != nil {
			return err
		}
		plain, digest, err := GenerateToken(s.random)
		if err != nil {
			return err
		}
		row := &store.Token{
			AccountID: accountID,
			DeviceID:  deviceID,
			Role:      string(role),
			Digest:    digest,
			CreatedAt: now,
		}
		if err := tx.InsertToken(ctx, row); err != nil {
			return err
		}
		issued = issuedToken{Plain: plain, Digest: digest, ID: row.ID, CreatedAt: now}
		return nil
	})
	if err != nil {
		var authErr *Error
		if errors.As(err, &authErr) {
			return issuedToken{}, authErr
		}
		return issuedToken{}, internalError(err)
	}
	return issued, nil
}

// revokeToken 吊销当前 token（登出）：置 revoked_at，使后续请求 401（01 §7.5「删当前 token」）。
func (s *Service) revokeToken(ctx context.Context, principal *Principal) error {
	if err := s.repo.RevokeToken(ctx, principal.Digest, s.nowMillis()); err != nil {
		return internalError(err)
	}
	return nil
}

// sha256Hex 返回字节序列 sha256 的小写 hex 表达（配对码/恢复口令/token 摘要共用）。
func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
