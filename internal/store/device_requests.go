// device_requests 的持久化（登录系统 v0.4 §6/§9.2）。
//
// 状态机：pending → approved | rejected | expired | invalidated；终态行保留审计。
// requestToken 明文只返回创建者，库内只存 sha256 摘要；roles_json 仅存储，不参与 canonical。
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// F07：设备请求 state 的类型化 wire 值（避免裸字符串比较/赋值）。
type DeviceRequestState string

const (
	DeviceRequestStatePending     DeviceRequestState = "pending"
	DeviceRequestStateApproved    DeviceRequestState = "approved"
	DeviceRequestStateRejected    DeviceRequestState = "rejected"
	DeviceRequestStateExpired     DeviceRequestState = "expired"
	DeviceRequestStateInvalidated DeviceRequestState = "invalidated"
)

// DeviceRequest 对应 device_requests 一行。
type DeviceRequest struct {
	ID               string
	AccountID        string
	DeviceID         string
	Pubkey           string
	Fingerprint      string
	RolesJSON        string
	Name             string
	Platform         *string
	State            DeviceRequestState
	RequestTokenHash string
	CreatedAt        int64
	ExpiresAt        int64
	ResolvedAt       *int64
	ApprovedBy       *string
}

const deviceRequestColumns = `id, account_id, device_id, pubkey, fingerprint, roles_json,
	name, platform, state, request_token_hash, created_at, expires_at, resolved_at, approved_by`

func scanDeviceRequest(row *sql.Row, key, value string) (*DeviceRequest, error) {
	var (
		request    DeviceRequest
		platform   sql.NullString
		resolvedAt sql.NullInt64
		approvedBy sql.NullString
	)
	err := row.Scan(&request.ID, &request.AccountID, &request.DeviceID, &request.Pubkey,
		&request.Fingerprint, &request.RolesJSON, &request.Name, &platform,
		&request.State, &request.RequestTokenHash, &request.CreatedAt,
		&request.ExpiresAt, &resolvedAt, &approvedBy)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("store: 设备请求(%s=%q)不存在: %w", key, value, ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("store: 查询设备请求(%s=%q): %w", key, value, err)
	}
	request.Platform = nullStringPtr(platform)
	request.ResolvedAt = nullInt64Ptr(resolvedAt)
	request.ApprovedBy = nullStringPtr(approvedBy)
	return &request, nil
}

// CreateDeviceRequest 插入 pending 行。
func CreateDeviceRequest(ctx context.Context, q Querier, request *DeviceRequest) error {
	if request == nil {
		return errors.New("store: CreateDeviceRequest: request 不能为 nil")
	}
	_, err := q.execContext(ctx, `
INSERT INTO device_requests (id, account_id, device_id, pubkey, fingerprint, roles_json,
                             name, platform, state, request_token_hash, created_at,
                             expires_at, resolved_at, approved_by)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL)`,
		request.ID, request.AccountID, request.DeviceID, request.Pubkey, request.Fingerprint,
		request.RolesJSON, request.Name, request.Platform, request.State,
		request.RequestTokenHash, request.CreatedAt, request.ExpiresAt)
	if err != nil {
		return fmt.Errorf("store: 创建设备请求 %q: %w", request.ID, err)
	}
	return nil
}

// GetDeviceRequest 按 (account_id, id) 查请求。
func GetDeviceRequest(ctx context.Context, q Querier, accountID, requestID string) (*DeviceRequest, error) {
	row := q.queryRowContext(ctx,
		`SELECT `+deviceRequestColumns+` FROM device_requests WHERE account_id = ? AND id = ?`,
		accountID, requestID)
	return scanDeviceRequest(row, "account_id,id", accountID+","+requestID)
}

// GetDeviceRequestByTokenHash 按 requestToken 摘要查请求（公开轮询用）。
func GetDeviceRequestByTokenHash(ctx context.Context, q Querier, tokenHash string) (*DeviceRequest, error) {
	row := q.queryRowContext(ctx,
		`SELECT `+deviceRequestColumns+` FROM device_requests WHERE request_token_hash = ?`, tokenHash)
	return scanDeviceRequest(row, "request_token_hash", tokenHash)
}

// GetPendingDeviceRequestByPubkey 按 (account_id, pubkey) 查 pending（幂等创建）。
func GetPendingDeviceRequestByPubkey(ctx context.Context, q Querier, accountID, pubkey string) (*DeviceRequest, error) {
	row := q.queryRowContext(ctx,
		`SELECT `+deviceRequestColumns+`
		 FROM device_requests WHERE account_id = ? AND pubkey = ? AND state = 'pending'`,
		accountID, pubkey)
	return scanDeviceRequest(row, "account_id,pubkey", accountID+","+pubkey)
}

// ListPendingDeviceRequests 返回账号全部 pending（按创建时间升序）。
func ListPendingDeviceRequests(ctx context.Context, q Querier, accountID string) ([]DeviceRequest, error) {
	rows, err := q.queryContext(ctx,
		`SELECT `+deviceRequestColumns+`
		 FROM device_requests WHERE account_id = ? AND state = 'pending'
		 ORDER BY created_at ASC, id ASC`, accountID)
	if err != nil {
		return nil, fmt.Errorf("store: 查询账号 %q pending: %w", accountID, err)
	}
	defer rows.Close()
	requests := make([]DeviceRequest, 0, 2)
	for rows.Next() {
		var (
			request    DeviceRequest
			platform   sql.NullString
			resolvedAt sql.NullInt64
			approvedBy sql.NullString
		)
		if err := rows.Scan(&request.ID, &request.AccountID, &request.DeviceID, &request.Pubkey,
			&request.Fingerprint, &request.RolesJSON, &request.Name, &platform,
			&request.State, &request.RequestTokenHash, &request.CreatedAt,
			&request.ExpiresAt, &resolvedAt, &approvedBy); err != nil {
			return nil, fmt.Errorf("store: 读取账号 %q pending: %w", accountID, err)
		}
		request.Platform = nullStringPtr(platform)
		request.ResolvedAt = nullInt64Ptr(resolvedAt)
		request.ApprovedBy = nullStringPtr(approvedBy)
		requests = append(requests, request)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: 遍历账号 %q pending: %w", accountID, err)
	}
	return requests, nil
}

// CountPendingDeviceRequests 统计账号 pending 数。
func CountPendingDeviceRequests(ctx context.Context, q Querier, accountID string) (int, error) {
	var count int
	err := q.queryRowContext(ctx,
		`SELECT count(*) FROM device_requests WHERE account_id = ? AND state = 'pending'`,
		accountID).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("store: 统计账号 %q pending: %w", accountID, err)
	}
	return count, nil
}

// UpdateDeviceRequestToken 旋转 pending 的 requestToken 摘要（幂等重取）。
func UpdateDeviceRequestToken(ctx context.Context, q Querier, requestID, tokenHash string) error {
	if _, err := q.execContext(ctx,
		`UPDATE device_requests SET request_token_hash = ?
		 WHERE id = ? AND state = 'pending'`, tokenHash, requestID); err != nil {
		return fmt.Errorf("store: 旋转设备请求 %q token: %w", requestID, err)
	}
	return nil
}

// ResolveDeviceRequest 将 pending 置终态；返回是否实际更新。
func ResolveDeviceRequest(ctx context.Context, q Querier, requestID string, state DeviceRequestState, approvedBy *string, now int64) (bool, error) {
	res, err := q.execContext(ctx, `
UPDATE device_requests SET state = ?, resolved_at = ?, approved_by = ?
WHERE id = ? AND state = 'pending'`, state, now, approvedBy, requestID)
	if err != nil {
		return false, fmt.Errorf("store: 处理设备请求 %q: %w", requestID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("store: 读取设备请求 %q 处理行数: %w", requestID, err)
	}
	return affected > 0, nil
}

// ExpirePendingDeviceRequests 将已过 TTL 的 pending 置 expired（清扫/读时兜底）。
func ExpirePendingDeviceRequests(ctx context.Context, q Querier, now int64) error {
	if _, err := q.execContext(ctx, `
UPDATE device_requests SET state = 'expired', resolved_at = ?
WHERE state = 'pending' AND expires_at <= ?`, now, now); err != nil {
		return fmt.Errorf("store: 清扫过期设备请求: %w", err)
	}
	return nil
}
