// 本文件实现 PATCH /auth/me（app 本人自助更新昵称/头像）。
// 规则：只使用 principal 自己的 accountId（不接受目标账号参数）；两个字段可选但至少一项；
// 昵称沿用 NormalizeNickname（trim，空→默认 Pod 用户，1–32 码点，禁控制字符）；
// 头像只按 domain.NormalizeAvatar/MaxAvatarBytes 做长度兜底（data URL 不解码；空串允许清空）。
// 成功后在同一个 BEGIN IMMEDIATE 事务内持久化并 BumpRev，提交后发 state 供客户端重拉 /sync。
package auth

import (
	"context"
	"errors"

	"pod-server-go/internal/domain"
	"pod-server-go/internal/store"
)

// UpdateProfile 实现 PATCH /auth/me（app-only、仅 principal 本人）。
func (s *Service) UpdateProfile(ctx context.Context, principal *Principal, in UpdateProfileInput) (*UpdateProfileResult, *Error) {
	if principal == nil {
		return nil, newError(CodeInvalidToken, messageInvalidToken)
	}
	if principal.Role != RoleApp {
		return nil, newError(CodeForbiddenRole, messageForbiddenRole)
	}
	if in.Nickname == nil && in.Avatar == nil {
		return nil, newError(CodeInvalidRequest, messageInvalidRequest)
	}

	var normalizedNickname, normalizedAvatar *string
	if in.Nickname != nil {
		value, authErr := NormalizeNickname(*in.Nickname)
		if authErr != nil {
			return nil, authErr
		}
		normalizedNickname = &value
	}
	if in.Avatar != nil {
		value, authErr := normalizeProfileAvatar(*in.Avatar)
		if authErr != nil {
			return nil, authErr
		}
		normalizedAvatar = &value
	}

	now := s.nowMillis()
	var updated store.Account
	var rev int64
	txErr := s.repo.WithinTx(ctx, func(tx TxRepository) error {
		account, err := tx.GetAccount(ctx, principal.AccountID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return newError(CodeInvalidToken, messageInvalidToken)
			}
			return err
		}
		if account.DeletedAt != nil || account.BannedAt != nil {
			return newError(CodeInvalidToken, messageInvalidToken)
		}
		nickname := account.Nickname
		if normalizedNickname != nil {
			nickname = *normalizedNickname
		}
		avatar := account.Avatar
		if normalizedAvatar != nil {
			avatar = *normalizedAvatar
		}
		if err := tx.UpdateAccountProfile(ctx, account.ID, nickname, avatar); err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return newError(CodeInvalidToken, messageInvalidToken)
			}
			return err
		}
		rev, err = tx.BumpRev(ctx, now)
		if err != nil {
			return err
		}
		account.Nickname = nickname
		account.Avatar = avatar
		updated = *account
		return nil
	})
	if txErr != nil {
		var authErr *Error
		if errors.As(txErr, &authErr) {
			return nil, authErr
		}
		return nil, internalError(txErr)
	}
	if rev > 0 {
		s.emitEvent(Event{Kind: EventStateChanged, AccountID: principal.AccountID, Rev: rev})
	}
	s.log.Info("auth.profile.update", "account_id", principal.AccountID, "rev", rev)
	return &UpdateProfileResult{Account: NewAccountDTO(&updated)}, nil
}

// normalizeProfileAvatar 复用 domain.NormalizeAvatar/MaxAvatarBytes，只做长度兜底。
func normalizeProfileAvatar(raw string) (string, *Error) {
	value, err := domain.NormalizeAvatar(raw)
	if err != nil {
		return "", newError(CodeInvalidAvatar, messageInvalidAvatar)
	}
	return value, nil
}
