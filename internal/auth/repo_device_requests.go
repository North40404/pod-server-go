// DeviceRequestAdmin 的 store 适配器：pending 创建/批准/拒绝的复合写事务。
package auth

import (
	"context"
	"errors"

	"pod-server-go/internal/store"
)

type storeDeviceRequestAdmin struct {
	db *store.DB
}

// NewDeviceRequestAdmin 用已迁移的 *store.DB 构造 pending 事务端口。
func NewDeviceRequestAdmin(db *store.DB) DeviceRequestAdmin {
	return &storeDeviceRequestAdmin{db: db}
}

func (a *storeDeviceRequestAdmin) CreatePending(ctx context.Context, cmd CreatePendingCommand) (CreatePendingResult, error) {
	if a == nil || a.db == nil {
		return CreatePendingResult{}, errors.New("auth: DeviceRequestAdmin 未绑定 store.DB")
	}
	var result CreatePendingResult
	txErr := a.db.WithinTx(ctx, func(tx *store.Tx) error {
		account, err := store.GetAccountByID(ctx, tx, cmd.AccountID)
		if err != nil {
			return err
		}
		if account.DeletedAt != nil || account.BannedAt != nil {
			return newError(CodeInvalidCredentials, messageInvalidCredentials)
		}
		// 同事务先把已过 TTL 的 pending 落为 expired（EX-4）：
		//   - 同账号 pending 上限只数 state='pending'，过期行不先退出 pending 就会永久占配额；
		//   - 同 (accountId, pubkey) 的幂等创建只适用于「pending 未过期」（v0.4 §6.1），
		//     过期行必须先落 expired，才不会被当作幂等项轮换 token、或按 roles 不一致拒绝。
		// 仅更新既有行的 state/resolved_at，不新增表/协议/错误码；与后面的查询/插入同一个
		// BEGIN IMMEDIATE 事务（WithinTx），失败整体回滚。GET 列表/poll 仍保留读时兜底，不在此改动。
		if err := store.ExpirePendingDeviceRequests(ctx, tx, cmd.Now); err != nil {
			return err
		}
		// 同账号同公钥已有 pending：同 roles 幂等轮换 token，不同 roles 拒绝。
		if existing, err := store.GetPendingDeviceRequestByPubkey(ctx, tx, cmd.AccountID, cmd.Pubkey); err == nil {
			existingRoles, _ := rolesFromJSON(existing.RolesJSON)
			if string(existingRolesJSON(existingRoles)) != string(existingRolesJSON(cmd.Roles)) {
				return newError(CodeDeviceRequestExists, messageDeviceRequestExists)
			}
			if err := store.UpdateDeviceRequestToken(ctx, tx, existing.ID, cmd.RequestTokenHash); err != nil {
				return err
			}
			result.RequestID = existing.ID
			result.DeviceID = existing.DeviceID
			result.ExpiresAt = existing.ExpiresAt
			return nil
		} else if !errors.Is(err, store.ErrNotFound) {
			return err
		}
		pendingCount, err := store.CountPendingDeviceRequests(ctx, tx, cmd.AccountID)
		if err != nil {
			return err
		}
		if pendingCount >= deviceRequestsPerAccount {
			return newError(CodeDeviceRequestExists, messageDeviceRequestExists)
		}
		// H6-B：已入网设备追加角色时复用现有 deviceId，不占新设备额度。
		deviceID := ""
		if existingDevice, err := store.FindDeviceByPubkey(ctx, tx, cmd.AccountID, cmd.Pubkey); err == nil {
			if existingDevice.RevokedAt != nil {
				return newError(CodeDeviceAlreadyRegistered, messageDeviceAlreadyRegistered)
			}
			deviceID = existingDevice.ID
		} else if errors.Is(err, store.ErrNotFound) {
			active, err := store.CountActiveDevices(ctx, tx, cmd.AccountID)
			if err != nil {
				return err
			}
			if cmd.MaxDevices > 0 && active >= cmd.MaxDevices {
				return newError(CodeDeviceLimitReached, messageDeviceLimitReached)
			}
			deviceID, err = store.NextID(ctx, tx, store.SeqDevice, cmd.Now)
			if err != nil {
				return err
			}
		} else {
			return err
		}
		requestID, err := store.NextID(ctx, tx, store.SeqDeviceRequest, cmd.Now)
		if err != nil {
			return err
		}
		request := &store.DeviceRequest{
			ID:               requestID,
			AccountID:        cmd.AccountID,
			DeviceID:         deviceID,
			Pubkey:           cmd.Pubkey,
			Fingerprint:      cmd.Fingerprint,
			RolesJSON:        cmd.RolesJSON,
			Name:             cmd.Name,
			Platform:         cmd.Platform,
			State:            store.DeviceRequestStatePending,
			RequestTokenHash: cmd.RequestTokenHash,
			CreatedAt:        cmd.Now,
			ExpiresAt:        cmd.ExpiresAt,
		}
		if err := store.CreateDeviceRequest(ctx, tx, request); err != nil {
			return err
		}
		result.RequestID = requestID
		result.DeviceID = deviceID
		result.ExpiresAt = cmd.ExpiresAt
		return nil
	})
	return result, txErr
}

func (a *storeDeviceRequestAdmin) ApprovePending(ctx context.Context, cmd ApprovePendingCommand) (ApprovePendingResult, error) {
	if a == nil || a.db == nil {
		return ApprovePendingResult{}, errors.New("auth: DeviceRequestAdmin 未绑定 store.DB")
	}
	var result ApprovePendingResult
	txErr := a.db.WithinTx(ctx, func(tx *store.Tx) error {
		request, err := store.GetDeviceRequest(ctx, tx, cmd.AccountID, cmd.RequestID)
		if err != nil {
			return err
		}
		if request.State == store.DeviceRequestStateApproved {
			result.DeviceID = request.DeviceID
			result.Roles, _ = rolesFromJSON(request.RolesJSON)
			return nil
		}
		if request.State != store.DeviceRequestStatePending {
			return newError(CodeDeviceRequestAlreadyResolved, messageDeviceRequestResolved)
		}
		if request.ExpiresAt <= cmd.Now {
			_, _ = store.ResolveDeviceRequest(ctx, tx, request.ID, store.DeviceRequestStateExpired, nil, cmd.Now)
			return newError(CodeDeviceRequestAlreadyResolved, messageDeviceRequestResolved)
		}
		approver, err := store.GetDevice(ctx, tx, cmd.AccountID, cmd.ApproverDeviceID)
		if err != nil {
			return newError(CodeForbiddenDevice, messageForbiddenDevice)
		}
		approverRoles, err := store.ListDeviceRoles(ctx, tx, approver.ID)
		if err != nil {
			return err
		}
		if !containsRole(approverRoles, string(RoleApp)) {
			return newError(CodeForbiddenDevice, messageForbiddenDevice)
		}
		roles, authErr := rolesFromJSON(request.RolesJSON)
		if authErr != nil {
			return authErr
		}
		deviceID := request.DeviceID
		if existing, err := store.FindDeviceByPubkey(ctx, tx, cmd.AccountID, request.Pubkey); err == nil {
			if existing.RevokedAt != nil {
				return newError(CodeDeviceAlreadyRegistered, messageDeviceAlreadyRegistered)
			}
			deviceID = existing.ID
		} else if errors.Is(err, store.ErrNotFound) {
			active, err := store.CountActiveDevices(ctx, tx, cmd.AccountID)
			if err != nil {
				return err
			}
			if cmd.MaxDevices > 0 && active >= cmd.MaxDevices {
				return newError(CodeDeviceLimitReached, messageDeviceLimitReached)
			}
			device := &store.Device{
				ID:          deviceID,
				AccountID:   cmd.AccountID,
				Pubkey:      request.Pubkey,
				Fingerprint: request.Fingerprint,
				Name:        request.Name,
				Platform:    request.Platform,
				CreatedAt:   cmd.Now,
			}
			if err := store.CreateDevice(ctx, tx, device); err != nil {
				return err
			}
		} else {
			return err
		}
		priorRoles, err := store.ListDeviceRoles(ctx, tx, deviceID)
		if err != nil {
			return err
		}
		for _, role := range roles {
			if err := store.AddDeviceRole(ctx, tx, deviceID, role, cmd.Now); err != nil {
				return err
			}
		}
		// 首次取得 app 角色（新设备，或已入网 harness 设备追加 app）：该设备接下来会以 app
		// 身份首次看到会话列表，初始化各未删除会话 readSeq=last_seq，避免历史全变未读。
		if containsRole(roles, string(RoleApp)) && !containsRole(priorRoles, string(RoleApp)) {
			if err := store.InitDeviceReadCursors(ctx, tx, cmd.AccountID, deviceID, cmd.Now); err != nil {
				return err
			}
		}
		if _, err := store.ResolveDeviceRequest(ctx, tx, request.ID, store.DeviceRequestStateApproved, &cmd.ApproverDeviceID, cmd.Now); err != nil {
			return err
		}
		if _, err := store.BumpRev(ctx, tx, cmd.Now); err != nil {
			return err
		}
		result.DeviceID = deviceID
		result.Roles = roles
		return nil
	})
	return result, txErr
}

func (a *storeDeviceRequestAdmin) RejectPending(ctx context.Context, accountID, requestID, approverDeviceID string, now int64) error {
	if a == nil || a.db == nil {
		return errors.New("auth: DeviceRequestAdmin 未绑定 store.DB")
	}
	return a.db.WithinTx(ctx, func(tx *store.Tx) error {
		request, err := store.GetDeviceRequest(ctx, tx, accountID, requestID)
		if err != nil {
			return err
		}
		if request.State != store.DeviceRequestStatePending {
			return newError(CodeDeviceRequestAlreadyResolved, messageDeviceRequestResolved)
		}
		approver, err := store.GetDevice(ctx, tx, accountID, approverDeviceID)
		if err != nil {
			return newError(CodeForbiddenDevice, messageForbiddenDevice)
		}
		roles, err := store.ListDeviceRoles(ctx, tx, approver.ID)
		if err != nil {
			return err
		}
		if !containsRole(roles, string(RoleApp)) {
			return newError(CodeForbiddenDevice, messageForbiddenDevice)
		}
		_, err = store.ResolveDeviceRequest(ctx, tx, request.ID, store.DeviceRequestStateRejected, &approverDeviceID, now)
		return err
	})
}

func existingRolesJSON(roles []string) []byte {
	canonical, err := CanonicalRoles(roles)
	if err != nil {
		return nil
	}
	return []byte(canonical)
}
