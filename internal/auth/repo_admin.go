// 本文件是 AccountAdmin 端口的 store 适配器（注销/找回的复合写事务）。
//
// 分层：auth 定义端口（account.go），store 只提供基础查询函数；复合事务由本适配器用
// store.DB.WithinTx 组装（一个用例 = 一次 BEGIN IMMEDIATE），auth 不 import database/sql。
//
// 顺序约定（S4 §2.5 / 01 §9.2）：
//   - 先落库失效（token/设备/deleted_at），再断连接（事件由 Service 在提交后发出）；
//   - blob 清理（files/drive 的 PurgeAccount）不在本事务内，由 handler 层在提交后调用（S5 §4.3）。
package auth

import (
	"context"
	"errors"
	"fmt"

	"pod-server-go/internal/store"
)

// storeAccountAdmin 是 AccountAdmin 的 store 实现。
type storeAccountAdmin struct {
	db *store.DB
}

// NewAccountAdmin 用已迁移的 *store.DB 构造注销/找回事务端口（main 装配）。
func NewAccountAdmin(db *store.DB) AccountAdmin {
	return &storeAccountAdmin{db: db}
}

// RecoverAccount 实现 AccountAdmin：吊销全部旧 token/设备并删旧设备行 → 建新首设备（app 角色）
// + 新 token → 换密码/恢复公钥 → 作废 pending → bump rev（v0.4 §3.3：accountId 不变）。
func (a *storeAccountAdmin) RecoverAccount(ctx context.Context, cmd RecoverAccountCommand) (RecoverAccountResult, error) {
	if a == nil || a.db == nil {
		return RecoverAccountResult{}, errors.New("auth: AccountAdmin 未绑定 store.DB")
	}
	if cmd.AccountID == "" {
		return RecoverAccountResult{}, errors.New("auth: RecoverAccount 缺少 accountId")
	}
	var result RecoverAccountResult
	txErr := a.db.WithinTx(ctx, func(tx *store.Tx) error {
		account, err := store.GetAccountByID(ctx, tx, cmd.AccountID)
		if err != nil {
			return fmt.Errorf("auth: 找回读取账号 %q: %w", cmd.AccountID, err)
		}
		if account.DeletedAt != nil {
			return newError(CodeInvalidCredentials, messageInvalidCredentials)
		}
		// ① 吊销全部旧 token，吊销并删除全部旧设备行（tokens/cursors/harnesses 级联删除；
		//    账号系统 v0.3 §3.3：找回成功后删旧设备行，新设备可用相同公钥）。
		if err := store.RevokeAccountTokens(ctx, tx, cmd.AccountID, cmd.Now); err != nil {
			return err
		}
		if err := store.RevokeAccountDevices(ctx, tx, cmd.AccountID, cmd.Now); err != nil {
			return err
		}
		if _, err := store.DeleteAccountDevices(ctx, tx, cmd.AccountID); err != nil {
			return err
		}
		// ② 新首设备 + 新 app token。
		deviceID, err := store.NextID(ctx, tx, store.SeqDevice, cmd.Now)
		if err != nil {
			return err
		}
		device := &store.Device{
			ID:          deviceID,
			AccountID:   cmd.AccountID,
			Pubkey:      cmd.DevicePubkey,
			Fingerprint: cmd.DeviceFingerprint,
			Name:        cmd.DeviceName,
			Platform:    cmd.DevicePlatform,
			CreatedAt:   cmd.Now,
		}
		if err := store.CreateDevice(ctx, tx, device); err != nil {
			return err
		}
		if err := store.AddDeviceRole(ctx, tx, deviceID, store.TokenRoleApp, cmd.Now); err != nil {
			return err
		}
		// 找回后的新首设备是 app：初始化各未删除会话 readSeq=last_seq（新设备不回填历史未读）。
		if err := store.InitDeviceReadCursors(ctx, tx, cmd.AccountID, deviceID, cmd.Now); err != nil {
			return err
		}
		token := &store.Token{
			AccountID: cmd.AccountID,
			DeviceID:  deviceID,
			Role:      store.TokenRoleApp,
			Digest:    cmd.TokenDigest,
			CreatedAt: cmd.Now,
		}
		if err := store.InsertToken(ctx, tx, token); err != nil {
			return err
		}
		// ③ 新密码 + 新恢复公钥（旧恢复公钥作废）。
		if err := store.UpdateAccountSecrets(ctx, tx, cmd.AccountID,
			cmd.PasswordHash, cmd.RecoveryPubkey); err != nil {
			return err
		}
		// ④ 恢复后旧 pending 全部作废（v0.4 §3.3）。
		if err := store.InvalidatePendingDeviceRequests(ctx, tx, cmd.AccountID, cmd.Now); err != nil {
			return err
		}
		// ⑤ 设备集合变化 bump rev（草案 §6）。
		if _, err := store.BumpRev(ctx, tx, cmd.Now); err != nil {
			return err
		}
		result.DeviceID = deviceID
		return nil
	})
	if txErr != nil {
		return RecoverAccountResult{}, txErr
	}
	return result, nil
}

// DeleteAccount 实现 AccountAdmin：注销 tombstone + token/设备/harness 失效 + 级联 detach
// + 软删 agent + 删会话成员与消息 + bump rev（附件/网盘字节由 handler 提交后清理）。
func (a *storeAccountAdmin) DeleteAccount(ctx context.Context, cmd DeleteAccountCommand) error {
	if a == nil || a.db == nil {
		return errors.New("auth: AccountAdmin 未绑定 store.DB")
	}
	if cmd.AccountID == "" {
		return errors.New("auth: DeleteAccount 缺少 accountId")
	}
	return a.db.WithinTx(ctx, func(tx *store.Tx) error {
		// ① tombstone（清空个人信息与凭证摘要；accountId 永久占用）。
		if err := store.TombstoneAccount(ctx, tx, cmd.AccountID, cmd.Now); err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return newError(CodeInvalidCredentials, messageInvalidCredentials)
			}
			return err
		}
		// ② 全部 token / 设备 / harness 失效（行保留审计）。
		if err := store.RevokeAccountTokens(ctx, tx, cmd.AccountID, cmd.Now); err != nil {
			return err
		}
		if err := store.RevokeAccountDevices(ctx, tx, cmd.AccountID, cmd.Now); err != nil {
			return err
		}
		if err := store.RevokeAccountHarnesses(ctx, tx, cmd.AccountID, cmd.Now); err != nil {
			return err
		}
		// ③ 承载关系级联 detach（agent 删除/账号注销：attachment 置 detached，历史行保留）。
		if err := store.DetachAgentsByAccount(ctx, tx, cmd.AccountID, cmd.Now); err != nil {
			return err
		}
		// ④ agent 软删 + 会话成员/消息清理（消息引用与幂等键随消息级联删除）。
		if err := store.SoftDeleteAccountAgents(ctx, tx, cmd.AccountID, cmd.Now); err != nil {
			return err
		}
		if err := store.RemoveAccountMembers(ctx, tx, cmd.AccountID, cmd.Now); err != nil {
			return err
		}
		if _, err := store.DeleteAccountMessages(ctx, tx, cmd.AccountID); err != nil {
			return err
		}
		// ⑤ 结构 rev bump（客户端据此重拉 /sync）。
		if _, err := store.BumpRev(ctx, tx, cmd.Now); err != nil {
			return err
		}
		return nil
	})
}
