// 本文件补齐认证域集成所需的 5 个 store 查询（见 internal/auth/INTEGRATION.md §3）：
// CountAccounts / ListDevices / FindDeviceByPubkey / UpdateDeviceName / RevokeDeviceTokens。
//
// 约定与 queries.go 一致：
//   - 接收 Querier：传 *DB 走自动提交，传 *Tx 参与 WithinTx 事务；
//   - 未命中统一包装 ErrNotFound（auth 侧 errors.Is 判定）；
//   - 时间由调用方生成（UTC 毫秒），库端不取 now()；
//   - SQL 只出现在 store 包（S1 §6.2）。
//
// AuthExtras 是 auth.Extras 的结构适配器（auth 包只定义接口，不反向依赖 store）：
//
//	repo := auth.NewRepository(db, store.AuthExtras{})
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// CountAccounts 统计活动账号数（deleted_at IS NULL）：注册门禁与「空库首账号例外」用。
func CountAccounts(ctx context.Context, q Querier) (int, error) {
	var n int
	if err := q.queryRowContext(ctx,
		`SELECT count(*) FROM accounts WHERE deleted_at IS NULL`).Scan(&n); err != nil {
		return 0, fmt.Errorf("store: 统计活动账号数: %w", err)
	}
	return n, nil
}

// ListDevices 返回账号全部设备（含已吊销），按 created_at、id 升序（GET /auth/devices）。
func ListDevices(ctx context.Context, q Querier, accountID string) ([]Device, error) {
	rows, err := q.queryContext(ctx,
		`SELECT `+deviceColumns+` FROM devices WHERE account_id = ? ORDER BY created_at, id`, accountID)
	if err != nil {
		return nil, fmt.Errorf("store: 列出账号 %q 设备: %w", accountID, err)
	}
	defer func() { _ = rows.Close() }()

	devices := make([]Device, 0, 4)
	for rows.Next() {
		device, scanErr := scanDevice(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("store: 读取账号 %q 设备: %w", accountID, scanErr)
		}
		devices = append(devices, device)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: 遍历账号 %q 设备: %w", accountID, err)
	}
	return devices, nil
}

// FindDeviceByPubkey 按账号内公钥查设备（含已吊销行；调用方只用于 409 device_already_registered 判重）。
func FindDeviceByPubkey(ctx context.Context, q Querier, accountID, pubkey string) (*Device, error) {
	row := q.queryRowContext(ctx,
		`SELECT `+deviceColumns+` FROM devices WHERE account_id = ? AND pubkey = ?`, accountID, pubkey)
	device, err := scanDevice(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("store: 账号 %q 的设备公钥不存在: %w", accountID, ErrNotFound)
	}
	if err != nil {
		return nil, err
	}
	return &device, nil
}

// UpdateDeviceName 修改设备名（PATCH /auth/devices/{deviceId}）。
func UpdateDeviceName(ctx context.Context, q Querier, accountID, deviceID, name string, now int64) error {
	res, err := q.execContext(ctx,
		`UPDATE devices SET name = ? WHERE account_id = ? AND id = ?`, name, accountID, deviceID)
	if err != nil {
		return fmt.Errorf("store: 更新设备 %q 名称: %w", deviceID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("store: 读取设备 %q 更新行数: %w", deviceID, err)
	}
	if affected == 0 {
		return fmt.Errorf("store: 设备(account_id=%q, id=%q)不存在: %w", accountID, deviceID, ErrNotFound)
	}
	return nil
}

// RevokeDeviceTokens 吊销（置 revoked_at）该设备全部未吊销 token，返回受影响行数。
// 设备行本身由调用方在同一事务内用 RevokeDevice 置吊销（行保留审计）。
func RevokeDeviceTokens(ctx context.Context, q Querier, accountID, deviceID string, now int64) (int, error) {
	res, err := q.execContext(ctx, `
UPDATE tokens SET revoked_at = ?
WHERE account_id = ? AND device_id = ? AND revoked_at IS NULL`, now, accountID, deviceID)
	if err != nil {
		return 0, fmt.Errorf("store: 吊销设备 %q 的 token: %w", deviceID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("store: 读取设备 %q token 吊销行数: %w", deviceID, err)
	}
	return int(affected), nil
}

// PurgeDevice 硬删除账号内一台已吊销设备行，返回删除行数（M4 契约 §3.1）。
//
// 仅当设备属于 accountID 且 revoked_at IS NOT NULL 时删除（未吊销/不存在/跨账号均返回 0）。
// 依赖连接级 PRAGMA foreign_keys=ON（store.Open 强制校验）：
//   - tokens、device_roles、cursors 经 ON DELETE CASCADE 清理；
//   - harnesses 经复合外键 ON DELETE CASCADE 清理，其 agent_attachments / harness_acks 再级联清理；
//   - device_requests.approved_by 经 ON DELETE SET NULL 置空；device_requests.device_id 无外键，保留；
//   - audit_log 与 messages 不引用 devices（sender 为快照），保持不变。
func PurgeDevice(ctx context.Context, q Querier, accountID, deviceID string) (int, error) {
	res, err := q.execContext(ctx,
		`DELETE FROM devices WHERE account_id = ? AND id = ? AND revoked_at IS NOT NULL`, accountID, deviceID)
	if err != nil {
		return 0, fmt.Errorf("store: 删除已吊销设备 %q: %w", deviceID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("store: 读取设备 %q 删除行数: %w", deviceID, err)
	}
	return int(affected), nil
}

// scanDevice 读取一行设备；key/value 错误信息由调用方按语义包装（sql.ErrNoRows 原样返回）。
func scanDevice(scanner rowScanner) (Device, error) {
	var (
		device                Device
		platform              sql.NullString
		lastSeenAt, revokedAt sql.NullInt64
	)
	if err := scanner.Scan(&device.ID, &device.AccountID, &device.Pubkey, &device.Fingerprint,
		&device.Name, &platform, &device.CreatedAt, &lastSeenAt, &revokedAt); err != nil {
		return Device{}, err
	}
	device.Platform = nullStringPtr(platform)
	device.LastSeenAt = nullInt64Ptr(lastSeenAt)
	device.RevokedAt = nullInt64Ptr(revokedAt)
	return device, nil
}

// AuthExtras 是 auth.Extras 的 store 适配器（结构类型匹配，不引入 store→auth 依赖）。
type AuthExtras struct{}

// CountAccounts 实现 auth.Extras。
func (AuthExtras) CountAccounts(ctx context.Context, q Querier) (int, error) {
	return CountAccounts(ctx, q)
}

// ListDevices 实现 auth.Extras。
func (AuthExtras) ListDevices(ctx context.Context, q Querier, accountID string) ([]Device, error) {
	return ListDevices(ctx, q, accountID)
}

// FindDeviceByPubkey 实现 auth.Extras。
func (AuthExtras) FindDeviceByPubkey(ctx context.Context, q Querier, accountID, pubkey string) (*Device, error) {
	return FindDeviceByPubkey(ctx, q, accountID, pubkey)
}

// UpdateDeviceName 实现 auth.Extras。
func (AuthExtras) UpdateDeviceName(ctx context.Context, q Querier, accountID, deviceID, name string, now int64) error {
	return UpdateDeviceName(ctx, q, accountID, deviceID, name, now)
}

// RevokeDeviceTokens 实现 auth.Extras。
func (AuthExtras) RevokeDeviceTokens(ctx context.Context, q Querier, accountID, deviceID string, now int64) (int, error) {
	return RevokeDeviceTokens(ctx, q, accountID, deviceID, now)
}

// LookupHarnessID 按 (account_id, device_id) 读取未吊销 harness 的 id（h{n}）；
// 供集成层把 harness token 映射为 domain.Identity.HarnessID（P5 之前的只读查询）。
func LookupHarnessID(ctx context.Context, q Querier, accountID, deviceID string) (string, error) {
	var harnessID string
	err := q.queryRowContext(ctx, `
SELECT id FROM harnesses WHERE account_id = ? AND device_id = ? AND revoked_at IS NULL
ORDER BY created_at LIMIT 1`, accountID, deviceID).Scan(&harnessID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("store: 设备 %q 未注册 harness: %w", deviceID, ErrNotFound)
	}
	if err != nil {
		return "", fmt.Errorf("store: 查询设备 %q 的 harness: %w", deviceID, err)
	}
	return harnessID, nil
}

// ListHarnessAgents 返回 harness 当前 attached 的 agent id（hello.agents[] 与订阅过滤用）。
func ListHarnessAgents(ctx context.Context, q Querier, harnessID string) ([]string, error) {
	rows, err := q.queryContext(ctx, `
SELECT agent_id FROM agent_attachments WHERE harness_id = ? AND status = 'attached' AND detached_at IS NULL
ORDER BY attached_at`, harnessID)
	if err != nil {
		return nil, fmt.Errorf("store: 列出 harness %q 的 agent: %w", harnessID, err)
	}
	defer func() { _ = rows.Close() }()

	agents := make([]string, 0, 2)
	for rows.Next() {
		var agentID string
		if err := rows.Scan(&agentID); err != nil {
			return nil, fmt.Errorf("store: 读取 harness %q 的 agent: %w", harnessID, err)
		}
		agents = append(agents, agentID)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: 遍历 harness %q 的 agent: %w", harnessID, err)
	}
	return agents, nil
}
