// 本文件实现设备相关用例：配对码创建、凭配对码增补设备、设备列表、改名、吊销。
//
// 契约（草案 §2.2、01 §5、S4 §3.3/§3.5）：
//   - 配对码：8 字符 Crockford base32、TTL 120s、一次性、同账号最多 3 个未用（新码挤掉最旧）；
//   - POST /auth/pairings：app token、受设备上限预检、账号维度限流 5/h；
//   - POST /auth/devices（公开）：校验顺序冻结为 配对码 → pubkey → 设备名 → 设备上限
//     （草案 §2.2 N2 #6）；只建设备行、不签发 token；
//   - DELETE /auth/devices/{deviceId}：置 revoked_at + 删该设备全部 token → 事件断连（device_revoked），
//     **不可撤销**、不设「最后一台设备」限制（草案 §1.5 无该码）。
package auth

import (
	"context"
	"errors"
	"sort"

	"pod-server-go/internal/store"
)

// CreatePairing 实现 POST /auth/pairings（app-only，受设备上限与账号限流约束）。
func (s *Service) CreatePairing(ctx context.Context, principal *Principal, _ PairingCreateRequest) (*PairingResult, *Error) {
	if principal == nil {
		return nil, newError(CodeInvalidToken, messageInvalidToken)
	}
	if principal.Role != RoleApp {
		return nil, newError(CodeForbiddenRole, messageForbiddenRole)
	}
	// 设备管理端点同时受 device_limit_reached 预检（S4 §3.3）。
	if authErr := s.checkActiveDeviceLimit(ctx, principal.AccountID); authErr != nil {
		return nil, authErr
	}
	if authErr := s.allow(limiterKeyPairingCreate+principal.AccountID,
		s.cfg.RateLimits.PairingCreate, s.cfg.RateLimits.PairingCreateWindow); authErr != nil {
		return nil, authErr
	}
	code, expiresAt, err := s.pairings.Issue(ctx, principal.AccountID, s.nowMillis())
	if err != nil {
		return nil, internalError(err)
	}
	s.log.Info("auth.pairing.create", "account_id", principal.AccountID)
	return &PairingResult{PairingCode: code, ExpiresAt: expiresAt}, nil
}

// CheckPairingRedeemIP 在解析 body 前判定 POST /auth/devices 的 IP 维度限流（S4 §4.2）。
func (s *Service) CheckPairingRedeemIP(clientIP string) *Error {
	return s.allow(limiterKeyPairingRedeemIP+clientIP,
		s.cfg.RateLimits.PairingRedeemIP, s.cfg.RateLimits.PairingRedeemIPWindow)
}

// RegisterDevice 实现 POST /auth/devices：凭配对码增补设备（公开、不签发 token）。
func (s *Service) RegisterDevice(ctx context.Context, req DeviceRegisterRequest) (*DeviceRegisterResult, *Error) {
	now := s.nowMillis()

	// 1. 配对码（第一步；不存在/过期/已用不区分，防探测）。
	accountID, err := s.pairings.Check(ctx, req.PairingCode, now)
	if err != nil {
		return nil, newError(CodeInvalidPairingCode, messageInvalidPairingCode)
	}

	// 2. pubkey：解码后必须 32 字节；落库用规范化 base64url（无填充）表达。
	publicKey, authErr := ParseDevicePubkey(req.Pubkey)
	if authErr != nil {
		return nil, authErr
	}
	pubkey := EncodePublicKey(publicKey)

	// 3. 设备名。
	deviceName, authErr := NormalizeDeviceName(req.Name)
	if authErr != nil {
		return nil, authErr
	}
	platform := NormalizePlatform(req.Platform)

	// 4. 设备上限。
	if authErr := s.checkActiveDeviceLimit(ctx, accountID); authErr != nil {
		return nil, authErr
	}

	// 5. 同账号公钥唯一（跨账号允许同公钥）。
	if _, err := s.repo.FindDeviceByPubkey(ctx, accountID, pubkey); err == nil {
		return nil, newError(CodeDeviceAlreadyRegistered, messageDeviceAlreadyRegistered)
	} else if !errors.Is(err, store.ErrNotFound) {
		return nil, internalError(err)
	}

	// 6. 原子消费配对码（一次性；并发兑换只有一个成功）。
	if _, err := s.pairings.Redeem(ctx, req.PairingCode, now); err != nil {
		return nil, newError(CodeInvalidPairingCode, messageInvalidPairingCode)
	}

	// 7. 事务内再校验上限/公钥并创建设备行（BEGIN IMMEDIATE 串行化写，兜底并发）。
	var deviceID string
	txErr := s.repo.WithinTx(ctx, func(tx TxRepository) error {
		count, err := tx.CountActiveDevices(ctx, accountID)
		if err != nil {
			return err
		}
		if s.cfg.MaxDevicesPerAccount > 0 && count >= s.cfg.MaxDevicesPerAccount {
			return newError(CodeDeviceLimitReached, messageDeviceLimitReached)
		}
		if _, err := tx.FindDeviceByPubkey(ctx, accountID, pubkey); err == nil {
			return newError(CodeDeviceAlreadyRegistered, messageDeviceAlreadyRegistered)
		} else if !errors.Is(err, store.ErrNotFound) {
			return err
		}
		id, err := tx.NextID(ctx, store.SeqDevice, now)
		if err != nil {
			return err
		}
		device := &store.Device{
			ID:        id,
			AccountID: accountID,
			Pubkey:    pubkey,
			Name:      deviceName,
			Platform:  platform,
			CreatedAt: now,
		}
		if err := tx.CreateDevice(ctx, device); err != nil {
			return err
		}
		deviceID = id
		return nil
	})
	if txErr != nil {
		var authErr *Error
		if errors.As(txErr, &authErr) {
			return nil, authErr
		}
		return nil, internalError(txErr)
	}
	s.log.Info("auth.device.register", "account_id", accountID, "device_id", deviceID)
	return &DeviceRegisterResult{DeviceID: deviceID, AccountID: accountID}, nil
}

// ListDevices 实现 GET /auth/devices：仅 app（v0.4 §7），返回本账号全部设备（含已吊销，升序）。
func (s *Service) ListDevices(ctx context.Context, principal *Principal) (*DeviceListResult, *Error) {
	if principal == nil {
		return nil, newError(CodeInvalidToken, messageInvalidToken)
	}
	if principal.Role != RoleApp {
		return nil, newError(CodeForbiddenRole, messageForbiddenRole)
	}
	devices, err := s.repo.ListDevices(ctx, principal.AccountID)
	if err != nil {
		return nil, internalError(err)
	}
	// 存储层按 created_at 升序返回；这里再稳定排序一次，保证响应顺序契约（01 §5.2）。
	sort.SliceStable(devices, func(left, right int) bool {
		if devices[left].CreatedAt != devices[right].CreatedAt {
			return devices[left].CreatedAt < devices[right].CreatedAt
		}
		return devices[left].ID < devices[right].ID
	})
	list := make([]DeviceInfoDTO, 0, len(devices))
	for index := range devices {
		roles, err := s.repo.ListDeviceRoles(ctx, devices[index].ID)
		if err != nil {
			return nil, internalError(err)
		}
		list = append(list, NewDeviceInfoDTO(&devices[index], devices[index].ID == principal.DeviceID, roles...))
	}
	return &DeviceListResult{Devices: list, Limit: s.cfg.MaxDevicesPerAccount}, nil
}

// RenameDevice 实现 PATCH /auth/devices/{deviceId}（app-only；**仅当前设备自己**可改名）。
//
// 设备名权威在服务端；改名是修改设备名的唯一渠道。仅 deviceID == principal.DeviceID 允许；
// 本账号其它未吊销设备 → 403 forbidden_device；不存在/跨账号/已吊销设备沿用 404 device_not_found。
func (s *Service) RenameDevice(ctx context.Context, principal *Principal, deviceID, name string) (*DevicePatchResult, *Error) {
	if principal == nil {
		return nil, newError(CodeInvalidToken, messageInvalidToken)
	}
	if principal.Role != RoleApp {
		return nil, newError(CodeForbiddenRole, messageForbiddenRole)
	}
	device, authErr := s.getOwnDevice(ctx, principal.AccountID, deviceID)
	if authErr != nil {
		return nil, authErr
	}
	if device.RevokedAt != nil {
		// 已吊销行保留审计、不可再编辑：按「设备不存在」处理（不区分）。
		return nil, newError(CodeDeviceNotFound, messageDeviceNotFound)
	}
	if device.ID != principal.DeviceID {
		// 改名唯一渠道且只能改当前设备自己；其它设备（本账号或他账号）不提供改名。
		return nil, newError(CodeForbiddenDevice, messageForbiddenDevice)
	}
	newName, authErr := NormalizeDeviceName(name)
	if authErr != nil {
		return nil, authErr
	}
	if err := s.repo.UpdateDeviceName(ctx, principal.AccountID, deviceID, newName, s.nowMillis()); err != nil {
		return nil, internalError(err)
	}
	device.Name = newName
	s.log.Info("auth.device.rename", "account_id", principal.AccountID, "device_id", deviceID)
	return &DevicePatchResult{Device: NewDeviceInfoDTO(device, device.ID == principal.DeviceID)}, nil
}

// RevokeDevice 实现 DELETE /auth/devices/{deviceId}（app-only）：置 revoked_at + 吊销该设备全部 token，
// 并在同一事务内级联解除该设备 harness 承载的全部 agent（置 detached，保留历史行）。
//
// 语义（S4 §3.5、05 §2.1/§4.5）：不可撤销；吊销自己等价「退出并移除本机」；设备行保留审计；
// 先落库、再发事件断连；bump rev 并推 state 让同账号其它连接刷新。重复吊销幂等（不重复发事件/不 bump）。
func (s *Service) RevokeDevice(ctx context.Context, principal *Principal, deviceID string) *Error {
	if principal == nil {
		return newError(CodeInvalidToken, messageInvalidToken)
	}
	if principal.Role != RoleApp {
		return newError(CodeForbiddenRole, messageForbiddenRole)
	}
	device, authErr := s.getOwnDevice(ctx, principal.AccountID, deviceID)
	if authErr != nil {
		return authErr
	}
	if device.RevokedAt != nil {
		return nil // 幂等：已吊销视为成功（不重复发事件）
	}
	now := s.nowMillis()
	var rev int64
	var detached int
	txErr := s.repo.WithinTx(ctx, func(tx TxRepository) error {
		if err := tx.RevokeDevice(ctx, principal.AccountID, deviceID, now); err != nil {
			return err
		}
		if _, err := tx.RevokeDeviceTokens(ctx, principal.AccountID, deviceID, now); err != nil {
			return err
		}
		count, err := tx.DetachAgentsByDevice(ctx, principal.AccountID, deviceID, now)
		if err != nil {
			return err
		}
		detached = count
		rev, err = tx.BumpRev(ctx, now)
		return err
	})
	if txErr != nil {
		return internalError(txErr)
	}
	s.emitEvent(Event{
		Kind:      EventDeviceRevoked,
		AccountID: principal.AccountID,
		DeviceID:  deviceID,
	})
	if rev > 0 {
		s.emitEvent(Event{Kind: EventStateChanged, AccountID: principal.AccountID, Rev: rev})
	}
	s.log.Info("auth.device.revoke", "account_id", principal.AccountID, "device_id", deviceID,
		"detached_attachments", detached, "rev", rev)
	return nil
}

// PurgeDevice 实现 POST /auth/devices/{deviceId}/purge（app-only）：硬删除已吊销设备行。
//
// 语义（M4 契约 §3.1）：
//   - 仅本账号自己的设备；不存在/跨账号统一 404 device_not_found（不泄露存在性）；
//   - 当前设备不可删除 → 400 cannot_purge_current_device（显式专用码；当前设备必未吊销）；
//   - 必须是已吊销设备（revoked_at IS NOT NULL）→ 否则 409 device_not_revoked；
//   - 事务内校验并硬删 devices 行：tokens/device_roles/cursors 以及 harnesses→
//     agent_attachments/harness_acks 由外键 ON DELETE CASCADE 清理；device_requests.approved_by
//     由 ON DELETE SET NULL 置空（device_requests.device_id 非外键，保留）；messages 的 sender 快照
//     与 audit_log 不引用 devices，保持不变；
//   - 成功 bump rev 并推 state 供同账号其它 app 设备刷新；不向已吊销设备发任何事件
//     （其 token 已吊销、连接早已断开）；
//   - 重复删除已不存在 → 404 device_not_found（不存在统一）。
func (s *Service) PurgeDevice(ctx context.Context, principal *Principal, deviceID string) *Error {
	if principal == nil {
		return newError(CodeInvalidToken, messageInvalidToken)
	}
	if principal.Role != RoleApp {
		return newError(CodeForbiddenRole, messageForbiddenRole)
	}
	if deviceID == "" {
		return newError(CodeDeviceNotFound, messageDeviceNotFound)
	}
	now := s.nowMillis()
	var rev int64
	txErr := s.repo.WithinTx(ctx, func(tx TxRepository) error {
		device, err := tx.GetDevice(ctx, principal.AccountID, deviceID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return newError(CodeDeviceNotFound, messageDeviceNotFound)
			}
			return err
		}
		if device.ID == principal.DeviceID {
			return newError(CodeCannotPurgeCurrentDevice, messageCannotPurgeCurrentDevice)
		}
		if device.RevokedAt == nil {
			return newError(CodeDeviceNotRevoked, messageDeviceNotRevoked)
		}
		deleted, err := tx.PurgeDevice(ctx, principal.AccountID, deviceID)
		if err != nil {
			return err
		}
		if deleted == 0 {
			return newError(CodeDeviceNotFound, messageDeviceNotFound)
		}
		rev, err = tx.BumpRev(ctx, now)
		return err
	})
	if txErr != nil {
		var authErr *Error
		if errors.As(txErr, &authErr) {
			return authErr
		}
		return internalError(txErr)
	}
	if rev > 0 {
		s.emitEvent(Event{Kind: EventStateChanged, AccountID: principal.AccountID, Rev: rev})
	}
	s.log.Info("auth.device.purge", "account_id", principal.AccountID, "device_id", deviceID, "rev", rev)
	return nil
}

// checkActiveDeviceLimit 判定活动设备数是否已达上限（默认 10；已吊销行不计入）。
func (s *Service) checkActiveDeviceLimit(ctx context.Context, accountID string) *Error {
	count, err := s.repo.CountActiveDevices(ctx, accountID)
	if err != nil {
		return internalError(err)
	}
	if s.cfg.MaxDevicesPerAccount > 0 && count >= s.cfg.MaxDevicesPerAccount {
		return newError(CodeDeviceLimitReached, messageDeviceLimitReached)
	}
	return nil
}

// getOwnDevice 查本账号设备；不存在/不属于本账号统一 404 device_not_found（不区分）。
func (s *Service) getOwnDevice(ctx context.Context, accountID, deviceID string) (*store.Device, *Error) {
	device, err := s.repo.GetDevice(ctx, accountID, deviceID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, newError(CodeDeviceNotFound, messageDeviceNotFound)
		}
		return nil, internalError(err)
	}
	return device, nil
}
