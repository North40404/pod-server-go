// 本文件实现账号注销（POST /auth/account/delete）与恢复种子找回（v0.4 §3.3）。
//
// 找回链路：
//  1. POST /auth/recover/challenge：绑定 (accountId,newDevicePubkey,newRecoveryPubkey,
//     newPasswordHash)，返回服务端 nonce/at（TTL 120s、一次性、失败也消费）；
//  2. 客户端用旧恢复私钥签 pod-v4-recover canonical；
//  3. POST /auth/recover：服务端从 challenge 记录重建 canonical，验签成功后事务内吊销全部旧设备/
//     token、建新 app 设备、替换密码与恢复公钥、作废全部 pending，响应不含恢复种子。
//
// 事务顺序（S4 §2.5「先落库失效、再断连接」）：持久化经 AccountAdmin 端口完成。
package auth

import (
	"context"
	"errors"
	"strings"

	"pod-server-go/internal/store"
)

// accountDeleteConfirmText 是注销二次确认文本（缺/错 → 400 invalid_confirm）。
const accountDeleteConfirmText = "DELETE"

// AccountAdmin 是注销/找回所需的复合写事务端口（由 store 适配器实现，见 repo_admin.go）。
type AccountAdmin interface {
	// RecoverAccount 在同一事务内吊销旧设备与 token、建立新首设备与新 token、换新凭证。
	RecoverAccount(ctx context.Context, cmd RecoverAccountCommand) (RecoverAccountResult, error)
	// DeleteAccount 在同一事务内完成注销 tombstone 与全部级联清理。
	DeleteAccount(ctx context.Context, cmd DeleteAccountCommand) error
}

// RecoverAccountCommand 是找回事务的入参（密码哈希/新公钥/新设备均已在 auth 层校验）。
type RecoverAccountCommand struct {
	AccountID         string
	PasswordHash      string
	RecoveryPubkey    string
	DevicePubkey      string
	DeviceFingerprint string
	DeviceName        string
	DevicePlatform    *string
	TokenDigest       string
	Now               int64
}

// RecoverAccountResult 是找回事务结果（新首设备 ID）。
type RecoverAccountResult struct {
	DeviceID string
}

// DeleteAccountCommand 是注销事务的入参。
type DeleteAccountCommand struct {
	AccountID string
	Now       int64
}

// RecoverChallengeRequest 是 POST /auth/recover/challenge 请求体（v0.4 §3.3）。
type RecoverChallengeRequest struct {
	// AccountID 是公开 accountId；与 RecoveryPubkey 二选一（都为空 → invalid_credentials）。
	AccountID string `json:"accountId"`
	// RecoveryPubkey 是旧恢复公钥；种子找回时由客户端从恢复种子派生。
	RecoveryPubkey string `json:"recoveryPubkey"`
	// NewDevicePubkey 是新设备 Ed25519 公钥（base64url 无填充 43）。
	NewDevicePubkey string `json:"newDevicePubkey"`
	// NewRecoveryPubkey 是新恢复公钥（base64url 无填充 43）。
	NewRecoveryPubkey string `json:"newRecoveryPubkey"`
	// NewPasswordHash 是 SHA-256(UTF-8 原样 newPassword) 的小写 hex 64。
	NewPasswordHash string `json:"newPasswordHash"`
}

// RecoverChallengeResult 是 challenge 响应。
type RecoverChallengeResult struct {
	// AccountID 是服务端按恢复公钥解析出的账号（种子找回用；accountId 流程原样回显）。
	AccountID string `json:"accountId"`
	Nonce     string `json:"nonce"`
	At        int64  `json:"at"`
	ExpiresAt int64  `json:"expiresAt"`
}

// RecoverRequest 是 POST /auth/recover 请求体（v0.4 §3.3）。
type RecoverRequest struct {
	AccountID         string             `json:"accountId"`
	Nonce             string             `json:"nonce"`
	At                int64              `json:"at"`
	Signature         string             `json:"signature"`
	NewPassword       string             `json:"newPassword"`
	NewRecoveryPubkey string             `json:"newRecoveryPubkey"`
	Device            RecoverDeviceInput `json:"device"`
}

// RecoverDeviceInput 是找回时提交的新设备凭证。
type RecoverDeviceInput struct {
	// Pubkey 是新设备 Ed25519 公钥（base64url 无填充 32 字节）。
	Pubkey string `json:"pubkey"`
	// Platform 是平台展示字段（可选；决定服务端默认设备名）。
	Platform string `json:"platform"`
}

// DeleteAccountRequest 是 POST /auth/account/delete 请求体。
type DeleteAccountRequest struct {
	// Password 是当前账号密码（注销确认）。
	Password string `json:"password"`
	// ConfirmText 必须是 "DELETE"（缺/错 → 400 invalid_confirm）。
	ConfirmText string `json:"confirmText"`
}

// CheckRecoverIP 在解析 body 前判定恢复端点的 IP/全站限流。
func (s *Service) CheckRecoverIP(clientIP string) *Error {
	if authErr := s.allow(limiterKeyRecoverIP+clientIP,
		s.cfg.RateLimits.RecoverIP, s.cfg.RateLimits.RecoverIPWindow); authErr != nil {
		return authErr
	}
	return s.allow(limiterKeyRecoverGlobal,
		s.cfg.RateLimits.RecoverGlobal, s.cfg.RateLimits.RecoverGlobalWindow)
}

// RecoverChallenge 实现 POST /auth/recover/challenge。
//
// 反枚举：accountId 形态正确即返回 200 + 随机 nonce；账号不存在时后续 /auth/recover 统一
// 401 invalid_credentials。challenge 绑定四元组，成功/失败都消费。
func (s *Service) RecoverChallenge(ctx context.Context, req RecoverChallengeRequest) (*RecoverChallengeResult, *Error) {
	accountID := ""
	if req.AccountID != "" {
		normalized, ok := NormalizeAccountID(req.AccountID)
		if !ok {
			return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
		}
		accountID = normalized
	}
	if req.RecoveryPubkey != "" {
		if _, authErr := ParseRecoveryPubkey(req.RecoveryPubkey); authErr != nil {
			return nil, newError(CodeInvalidRecoveryPubkey, messageInvalidRecoveryPubkey)
		}
		account, err := s.repo.GetAccountByRecoveryPubkey(ctx, req.RecoveryPubkey)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
			}
			return nil, internalError(err)
		}
		// 同时带 accountId 时两者必须指向同一账号，避免调用方误用。
		if accountID != "" && account.ID != accountID {
			return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
		}
		accountID = account.ID
	}
	if accountID == "" {
		return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
	}
	if _, authErr := ParseRecoveryPubkey(req.NewRecoveryPubkey); authErr != nil {
		return nil, newError(CodeInvalidRecoveryPubkey, messageInvalidRecoveryPubkey)
	}
	if _, authErr := ParseDevicePubkey(req.NewDevicePubkey); authErr != nil {
		return nil, authErr
	}
	if !validSHA256Hex(req.NewPasswordHash) {
		return nil, newError(CodeInvalidPassword, messageInvalidPassword)
	}
	challenge, authErr := s.recoveryChallenges.Issue(
		accountID, req.NewDevicePubkey, req.NewRecoveryPubkey, req.NewPasswordHash)
	if authErr != nil {
		return nil, authErr
	}
	return &RecoverChallengeResult{
		AccountID: accountID,
		Nonce:     challenge.Nonce,
		At:        challenge.At,
		ExpiresAt: challenge.ExpiresAt,
	}, nil
}

// Recover 实现 POST /auth/recover：旧恢复私钥签名 + challenge + 新设备/新恢复公钥/新密码。
func (s *Service) Recover(ctx context.Context, req RecoverRequest) (*RegisterResult, *Error) {
	accountID, ok := NormalizeAccountID(req.AccountID)
	if !ok {
		return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
	}

	account, err := s.repo.GetAccount(ctx, accountID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
		}
		return nil, internalError(err)
	}
	if account.DeletedAt != nil || account.RecoveryPubkey == nil {
		return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
	}

	challenge, err := s.recoveryChallenges.Consume(accountID, req.Nonce, req.At)
	if err != nil {
		return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
	}
	if challenge.NewDevicePubkey != req.Device.Pubkey ||
		challenge.NewRecoveryPubkey != req.NewRecoveryPubkey ||
		challenge.NewPasswordHash != NewPasswordHash(req.NewPassword) {
		return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
	}

	oldRecoveryKey, authErr := ParseRecoveryPubkey(*account.RecoveryPubkey)
	if authErr != nil {
		return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
	}
	signature, sigErr := DecodeSignature(req.Signature)
	if sigErr != nil {
		return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
	}
	canonical := CanonicalRecover(account.ID, challenge.NewDevicePubkey,
		challenge.NewRecoveryPubkey, challenge.NewPasswordHash, challenge.Nonce, challenge.At)
	if !VerifyCanonical(oldRecoveryKey, canonical, signature) {
		s.log.Warn("auth.recover.fail", "reason", "bad_signature", "account_id", account.ID)
		return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
	}

	if authErr := ValidatePassword(req.NewPassword); authErr != nil {
		return nil, authErr
	}
	newDeviceKey, authErr := ParseDevicePubkey(req.Device.Pubkey)
	if authErr != nil {
		return nil, authErr
	}
	if _, authErr := ParseRecoveryPubkey(req.NewRecoveryPubkey); authErr != nil {
		return nil, authErr
	}
	// 设备名权威在服务端：找回时客户端不再上传名字，按 platform 分配默认名。
	platform := NormalizePlatform(req.Device.Platform)
	deviceName := DefaultDeviceName(req.Device.Platform)
	if s.passwords == nil {
		return nil, internalError(errors.New("auth: 未注入 PasswordHasher"))
	}
	passwordHash, err := s.passwords.Hash(req.NewPassword)
	if err != nil {
		return nil, internalError(err)
	}
	tokenPlain, tokenDigest, err := GenerateToken(s.random)
	if err != nil {
		return nil, internalError(err)
	}

	if s.accountAdmin == nil {
		return nil, internalError(errors.New("auth: 未注入 AccountAdmin（注销/找回不可用）"))
	}
	now := s.nowMillis()
	result, txErr := s.accountAdmin.RecoverAccount(ctx, RecoverAccountCommand{
		AccountID:         account.ID,
		PasswordHash:      passwordHash,
		RecoveryPubkey:    req.NewRecoveryPubkey,
		DevicePubkey:      EncodePublicKey(newDeviceKey),
		DeviceFingerprint: Fingerprint(newDeviceKey),
		DeviceName:        deviceName,
		DevicePlatform:    platform,
		TokenDigest:       tokenDigest,
		Now:               now,
	})
	if txErr != nil {
		var authErr *Error
		if errors.As(txErr, &authErr) {
			return nil, authErr
		}
		return nil, internalError(txErr)
	}

	s.limiter.Clear(limiterKeyRecoverAccount + account.ID)
	s.emitEvent(Event{Kind: EventAccountRecovered, AccountID: account.ID})
	s.log.Info("auth.recover.success", "account_id", account.ID, "device_id", result.DeviceID)
	return &RegisterResult{
		AccountID:  account.ID,
		DeviceID:   result.DeviceID,
		Token:      tokenPlain,
		Role:       RoleApp,
		Account:    NewAccountDTO(account),
		ServerTime: now,
	}, nil
}

// validSHA256Hex 校验小写 hex 64（newPasswordHash）。
func validSHA256Hex(value string) bool {
	if len(value) != 64 {
		return false
	}
	return strings.Trim(value, "0123456789abcdef") == ""
}

// DeleteAccount 实现 POST /auth/account/delete（仅 app token）。
func (s *Service) DeleteAccount(ctx context.Context, principal *Principal, req DeleteAccountRequest) *Error {
	if principal == nil {
		return newError(CodeInvalidToken, messageInvalidToken)
	}
	if principal.Role != RoleApp {
		return newError(CodeForbiddenRole, messageForbiddenRole)
	}
	if req.ConfirmText != accountDeleteConfirmText {
		return newError(CodeInvalidConfirm, messageInvalidConfirm)
	}
	account, err := s.repo.GetAccount(ctx, principal.AccountID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return newError(CodeInvalidCredentials, messageInvalidCredentials)
		}
		return internalError(err)
	}
	if account.DeletedAt != nil || account.PasswordHash == nil {
		return newError(CodeInvalidCredentials, messageInvalidCredentials)
	}
	if s.passwords == nil {
		return internalError(errors.New("auth: 未注入 PasswordHasher"))
	}
	verified, err := s.passwords.Verify(*account.PasswordHash, req.Password)
	if err != nil {
		return internalError(err)
	}
	if !verified {
		s.log.Warn("auth.account.delete.fail", "reason", "bad_password", "account_id", account.ID)
		return newError(CodeInvalidCredentials, messageInvalidCredentials)
	}
	if s.accountAdmin == nil {
		return internalError(errors.New("auth: 未注入 AccountAdmin（注销/找回不可用）"))
	}
	now := s.nowMillis()
	if err := s.accountAdmin.DeleteAccount(ctx, DeleteAccountCommand{AccountID: account.ID, Now: now}); err != nil {
		var authErr *Error
		if errors.As(err, &authErr) {
			return authErr
		}
		return internalError(err)
	}
	s.emitEvent(Event{Kind: EventAccountDeleted, AccountID: account.ID})
	s.log.Info("auth.account.delete", "account_id", account.ID)
	return nil
}
