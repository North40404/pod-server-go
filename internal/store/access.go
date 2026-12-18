// 本文件是 P5 接入域（harness / agent / attachment / harness_acks）的持久层实现，
// 以及 /sync 结构文档、账号注销/找回所需的补充查询（草案 §8、§6、§2；S2 §4.5）。
//
// 边界与既有 queries.go 一致：
//   - 接收 Querier：传 *DB 走自动提交，传 *Tx 参与 WithinTx 事务；
//   - store 不做业务判定（type/name/capabilities 校验、attach 独占语义、在线判定、ACL 都在
//     internal/access 服务层）；本文件只保证「按主键/账号收窄」的读写形状与唯一约束兜底；
//   - 时间一律 UTC 毫秒 int64，由调用方生成后写入；
//   - 未命中统一包装 ErrNotFound（调用方 errors.Is 判定并映射协议码）。
//
// 表说明（schema v3）：
//   - harnesses：一台设备一个 harness（account_id + device_id 复合外键）；删除用 revoked_at 软删
//     （保持 agent_attachments 历史与 detached 可读，GET 视为不存在）；
//   - agents：软删 deleted_at，agentId 不复用；
//   - agent_attachments：同一 agent 至多一条 status='attached'（部分唯一索引），detached 历史行保留；
//   - harness_acks：入站游标（本批只提供观测读取）。
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// Harness 对应 harnesses 一行。
type Harness struct {
	ID           string // h{n}，不可变
	AccountID    string
	DeviceID     string // 认证身份（token 绑定的设备）
	Type         string // dsh|other
	Name         string
	Version      string // 自由串，仅展示
	Capabilities string // capabilities_json 原文（服务层校验/序列化，store 不解释）
	CreatedAt    int64
	LastSeenAt   *int64
	RevokedAt    *int64
}

// AgentRecord 对应 agents 一行（含软删行；调用方按 DeletedAt 判定存在性）。
type AgentRecord struct {
	ID             string // a{n}
	OwnerAccountID string
	Name           string
	Avatar         string
	Visibility     string
	CreatedAt      int64
	UpdatedAt      int64
	DeletedAt      *int64
}

// AgentAttachmentRecord 对应 agent_attachments 一行。
type AgentAttachmentRecord struct {
	ID         int64
	AgentID    string
	HarnessID  string
	Status     string // attached|detached
	AttachedAt int64
	DetachedAt *int64
}

// HarnessAck 对应 harness_acks 一行（入站游标观测）。
type HarnessAck struct {
	HarnessID      string
	ConversationID string
	AckedSeq       int64
	AckedAt        int64
}

// CursorRow 是一条每设备已读游标（/sync 的 cursors[]）。
type CursorRow struct {
	ConversationID string
	ReadSeq        int64
}

const harnessColumns = `id, account_id, device_id, type, name, version, capabilities_json,
	created_at, last_seen_at, revoked_at`

const agentColumns = `id, owner_account_id, name, avatar, visibility, created_at, updated_at, deleted_at`

// scanHarness 读取一行 harness（rowScanner 由调用方按 sql.Row/*sql.Rows 传入）。
func scanHarness(scanner rowScanner) (Harness, error) {
	var (
		harness               Harness
		lastSeenAt, revokedAt sql.NullInt64
	)
	if err := scanner.Scan(&harness.ID, &harness.AccountID, &harness.DeviceID, &harness.Type,
		&harness.Name, &harness.Version, &harness.Capabilities, &harness.CreatedAt,
		&lastSeenAt, &revokedAt); err != nil {
		return Harness{}, err
	}
	harness.LastSeenAt = nullInt64Ptr(lastSeenAt)
	harness.RevokedAt = nullInt64Ptr(revokedAt)
	return harness, nil
}

// scanAgent 读取一行 agent。
func scanAgent(scanner rowScanner) (AgentRecord, error) {
	var (
		agent     AgentRecord
		deletedAt sql.NullInt64
	)
	if err := scanner.Scan(&agent.ID, &agent.OwnerAccountID, &agent.Name, &agent.Avatar,
		&agent.Visibility, &agent.CreatedAt, &agent.UpdatedAt, &deletedAt); err != nil {
		return AgentRecord{}, err
	}
	agent.DeletedAt = nullInt64Ptr(deletedAt)
	return agent, nil
}

// scanAgentAttachment 读取一行承载关系。
func scanAgentAttachment(scanner rowScanner) (AgentAttachmentRecord, error) {
	var (
		attachment AgentAttachmentRecord
		detachedAt sql.NullInt64
	)
	if err := scanner.Scan(&attachment.ID, &attachment.AgentID, &attachment.HarnessID,
		&attachment.Status, &attachment.AttachedAt, &detachedAt); err != nil {
		return AgentAttachmentRecord{}, err
	}
	attachment.DetachedAt = nullInt64Ptr(detachedAt)
	return attachment, nil
}

// CreateHarness 插入 harness 行（id/created_at 由调用方在事务内分配/生成）。
func CreateHarness(ctx context.Context, q Querier, harness *Harness) error {
	if harness == nil {
		return errors.New("store: CreateHarness: harness 不能为 nil")
	}
	_, err := q.execContext(ctx, `
INSERT INTO harnesses (id, account_id, device_id, type, name, version, capabilities_json,
                       created_at, last_seen_at, revoked_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		harness.ID, harness.AccountID, harness.DeviceID, harness.Type, harness.Name,
		harness.Version, harness.Capabilities, harness.CreatedAt, harness.LastSeenAt, harness.RevokedAt)
	if err != nil {
		return fmt.Errorf("store: 创建 harness %q（账号 %q）: %w", harness.ID, harness.AccountID, err)
	}
	return nil
}

// GetHarness 按主键读取 harness（含已软删行；调用方按 RevokedAt 判定可用性）。
func GetHarness(ctx context.Context, q Querier, harnessID string) (*Harness, error) {
	row := q.queryRowContext(ctx,
		`SELECT `+harnessColumns+` FROM harnesses WHERE id = ?`, harnessID)
	harness, err := scanHarness(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("store: harness %q 不存在: %w", harnessID, ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("store: 查询 harness %q: %w", harnessID, err)
	}
	return &harness, nil
}

// FindHarnessByDevice 按 (account_id, device_id) 读取未吊销 harness（注册幂等单元）。
func FindHarnessByDevice(ctx context.Context, q Querier, accountID, deviceID string) (*Harness, error) {
	row := q.queryRowContext(ctx, `
SELECT `+harnessColumns+` FROM harnesses
WHERE account_id = ? AND device_id = ? AND revoked_at IS NULL
ORDER BY created_at, id LIMIT 1`, accountID, deviceID)
	harness, err := scanHarness(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("store: 设备 %q 未注册 harness: %w", deviceID, ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("store: 查询设备 %q 的 harness: %w", deviceID, err)
	}
	return &harness, nil
}

// ListHarnessesByAccount 返回账号全部未吊销 harness（按 created_at、id 升序）。
func ListHarnessesByAccount(ctx context.Context, q Querier, accountID string) ([]Harness, error) {
	rows, err := q.queryContext(ctx, `
SELECT `+harnessColumns+` FROM harnesses
WHERE account_id = ? AND revoked_at IS NULL
ORDER BY created_at, id`, accountID)
	if err != nil {
		return nil, fmt.Errorf("store: 列出账号 %q harness: %w", accountID, err)
	}
	defer func() { _ = rows.Close() }()

	harnesses := make([]Harness, 0, 2)
	for rows.Next() {
		harness, scanErr := scanHarness(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("store: 读取账号 %q harness: %w", accountID, scanErr)
		}
		harnesses = append(harnesses, harness)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: 遍历账号 %q harness: %w", accountID, err)
	}
	return harnesses, nil
}

// CountHarnesses 统计账号未吊销 harness 数（上限 10 由服务层判定）。
func CountHarnesses(ctx context.Context, q Querier, accountID string) (int, error) {
	var n int
	if err := q.queryRowContext(ctx,
		`SELECT count(*) FROM harnesses WHERE account_id = ? AND revoked_at IS NULL`,
		accountID).Scan(&n); err != nil {
		return 0, fmt.Errorf("store: 统计账号 %q harness 数: %w", accountID, err)
	}
	return n, nil
}

// UpdateHarness 更新 name/version/capabilities（type/owner 不可改，由服务层保证）。
func UpdateHarness(ctx context.Context, q Querier, harnessID, name, version, capabilities string) error {
	res, err := q.execContext(ctx, `
UPDATE harnesses SET name = ?, version = ?, capabilities_json = ?
WHERE id = ? AND revoked_at IS NULL`, name, version, capabilities, harnessID)
	if err != nil {
		return fmt.Errorf("store: 更新 harness %q: %w", harnessID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("store: 读取 harness %q 更新行数: %w", harnessID, err)
	}
	if affected == 0 {
		return fmt.Errorf("store: harness %q 不存在或已删除: %w", harnessID, ErrNotFound)
	}
	return nil
}

// RevokeHarness 软删 harness（置 revoked_at；行保留以维持 agent_attachments 历史）。
func RevokeHarness(ctx context.Context, q Querier, harnessID string, now int64) error {
	if _, err := q.execContext(ctx,
		`UPDATE harnesses SET revoked_at = ? WHERE id = ? AND revoked_at IS NULL`,
		now, harnessID); err != nil {
		return fmt.Errorf("store: 删除 harness %q: %w", harnessID, err)
	}
	return nil
}

// TouchHarnessLastSeen 刷新 harness 最近活跃时间（心跳与任意 harnessToken 请求）。
func TouchHarnessLastSeen(ctx context.Context, q Querier, harnessID string, now int64) error {
	if _, err := q.execContext(ctx,
		`UPDATE harnesses SET last_seen_at = ? WHERE id = ? AND revoked_at IS NULL`,
		now, harnessID); err != nil {
		return fmt.Errorf("store: 更新 harness %q 最近活跃: %w", harnessID, err)
	}
	return nil
}

// ListHarnessAcks 读取 harness 入站游标（conversationID 为空表示全部），按 conversation_id 升序。
func ListHarnessAcks(ctx context.Context, q Querier, harnessID, conversationID string) ([]HarnessAck, error) {
	query := `SELECT harness_id, conversation_id, acked_seq, acked_at FROM harness_acks WHERE harness_id = ?`
	args := []any{harnessID}
	if conversationID != "" {
		query += ` AND conversation_id = ?`
		args = append(args, conversationID)
	}
	query += ` ORDER BY conversation_id`
	rows, err := q.queryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("store: 查询 harness %q acks: %w", harnessID, err)
	}
	defer func() { _ = rows.Close() }()

	acks := make([]HarnessAck, 0, 2)
	for rows.Next() {
		var ack HarnessAck
		if err := rows.Scan(&ack.HarnessID, &ack.ConversationID, &ack.AckedSeq, &ack.AckedAt); err != nil {
			return nil, fmt.Errorf("store: 读取 harness %q acks: %w", harnessID, err)
		}
		acks = append(acks, ack)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: 遍历 harness %q acks: %w", harnessID, err)
	}
	return acks, nil
}

// CreateAgent 插入 agent 行（含软删行在内由服务层校验数量上限）。
func CreateAgent(ctx context.Context, q Querier, agent *AgentRecord) error {
	if agent == nil {
		return errors.New("store: CreateAgent: agent 不能为 nil")
	}
	_, err := q.execContext(ctx, `
INSERT INTO agents (id, owner_account_id, name, avatar, visibility, created_at, updated_at, deleted_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		agent.ID, agent.OwnerAccountID, agent.Name, agent.Avatar, agent.Visibility,
		agent.CreatedAt, agent.UpdatedAt, agent.DeletedAt)
	if err != nil {
		return fmt.Errorf("store: 创建 agent %q（账号 %q）: %w", agent.ID, agent.OwnerAccountID, err)
	}
	return nil
}

// GetAgentRecord 按主键读取 agent（含软删行；调用方按 DeletedAt 判定存在性）。
func GetAgentRecord(ctx context.Context, q Querier, agentID string) (*AgentRecord, error) {
	row := q.queryRowContext(ctx,
		`SELECT `+agentColumns+` FROM agents WHERE id = ?`, agentID)
	agent, err := scanAgent(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("store: agent %q 不存在: %w", agentID, ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("store: 查询 agent %q: %w", agentID, err)
	}
	return &agent, nil
}

// ListAgentsByOwner 返回账号未软删 agent（按 created_at、id 升序）。
func ListAgentsByOwner(ctx context.Context, q Querier, accountID string) ([]AgentRecord, error) {
	rows, err := q.queryContext(ctx, `
SELECT `+agentColumns+` FROM agents
WHERE owner_account_id = ? AND deleted_at IS NULL
ORDER BY created_at, id`, accountID)
	if err != nil {
		return nil, fmt.Errorf("store: 列出账号 %q agent: %w", accountID, err)
	}
	defer func() { _ = rows.Close() }()

	agents := make([]AgentRecord, 0, 2)
	for rows.Next() {
		agent, scanErr := scanAgent(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("store: 读取账号 %q agent: %w", accountID, scanErr)
		}
		agents = append(agents, agent)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: 遍历账号 %q agent: %w", accountID, err)
	}
	return agents, nil
}

// CountAgents 统计账号未软删 agent 数（上限 20 由服务层判定）。
func CountAgents(ctx context.Context, q Querier, accountID string) (int, error) {
	var n int
	if err := q.queryRowContext(ctx,
		`SELECT count(*) FROM agents WHERE owner_account_id = ? AND deleted_at IS NULL`,
		accountID).Scan(&n); err != nil {
		return 0, fmt.Errorf("store: 统计账号 %q agent 数: %w", accountID, err)
	}
	return n, nil
}

// UpdateAgent 更新 name/avatar/visibility（owner 校验由服务层保证）。
func UpdateAgent(ctx context.Context, q Querier, agentID, name, avatar, visibility string, now int64) error {
	res, err := q.execContext(ctx, `
UPDATE agents SET name = ?, avatar = ?, visibility = ?, updated_at = ?
WHERE id = ? AND deleted_at IS NULL`, name, avatar, visibility, now, agentID)
	if err != nil {
		return fmt.Errorf("store: 更新 agent %q: %w", agentID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("store: 读取 agent %q 更新行数: %w", agentID, err)
	}
	if affected == 0 {
		return fmt.Errorf("store: agent %q 不存在或已删除: %w", agentID, ErrNotFound)
	}
	return nil
}

// SoftDeleteAgent 软删 agent（置 deleted_at；agentId 不复用）。
func SoftDeleteAgent(ctx context.Context, q Querier, agentID string, now int64) error {
	if _, err := q.execContext(ctx,
		`UPDATE agents SET deleted_at = ?, updated_at = ? WHERE id = ? AND deleted_at IS NULL`,
		now, now, agentID); err != nil {
		return fmt.Errorf("store: 删除 agent %q: %w", agentID, err)
	}
	return nil
}

// LatestAgentAttachment 读取 agent 最近一条承载关系（含 detached 历史）。
// 未命中返回 (nil, nil)：agent 从未 attach 过与基础设施错误区分开。
func LatestAgentAttachment(ctx context.Context, q Querier, agentID string) (*AgentAttachmentRecord, error) {
	row := q.queryRowContext(ctx, `
SELECT id, agent_id, harness_id, status, attached_at, detached_at
FROM agent_attachments
WHERE agent_id = ?
ORDER BY attached_at DESC, id DESC
LIMIT 1`, agentID)
	attachment, err := scanAgentAttachment(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("store: 查询 agent %q 承载关系: %w", agentID, err)
	}
	return &attachment, nil
}

// InsertAgentAttachment 插入一条 attached 承载关系（同一 agent 的 active 唯一索引兜底）。
func InsertAgentAttachment(ctx context.Context, q Querier, agentID, harnessID string, now int64) error {
	_, err := q.execContext(ctx, `
INSERT INTO agent_attachments (agent_id, harness_id, status, attached_at, detached_at)
VALUES (?, ?, 'attached', ?, NULL)`, agentID, harnessID, now)
	if err != nil {
		return fmt.Errorf("store: agent %q attach 到 %q: %w", agentID, harnessID, err)
	}
	return nil
}

// DetachAgentAttachment 把一条 attached 承载关系置 detached（保留 attached_at 历史）。
func DetachAgentAttachment(ctx context.Context, q Querier, attachmentID int64, now int64) error {
	res, err := q.execContext(ctx, `
UPDATE agent_attachments SET status = 'detached', detached_at = ?
WHERE id = ? AND status = 'attached'`, now, attachmentID)
	if err != nil {
		return fmt.Errorf("store: 解除承载关系 %d: %w", attachmentID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("store: 读取承载关系 %d 更新行数: %w", attachmentID, err)
	}
	if affected == 0 {
		return fmt.Errorf("store: 承载关系 %d 已不是 attached: %w", attachmentID, ErrNotFound)
	}
	return nil
}

// DetachAgentsByHarness 把该 harness 当前承载的全部 agent 置 detached，返回 agentId 列表。
func DetachAgentsByHarness(ctx context.Context, q Querier, harnessID string, now int64) ([]string, error) {
	rows, err := q.queryContext(ctx, `
SELECT agent_id FROM agent_attachments
WHERE harness_id = ? AND status = 'attached'
ORDER BY agent_id`, harnessID)
	if err != nil {
		return nil, fmt.Errorf("store: 读取 harness %q 承载 agent: %w", harnessID, err)
	}
	agentIDs := make([]string, 0, 2)
	for rows.Next() {
		var agentID string
		if err := rows.Scan(&agentID); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("store: 读取 harness %q 承载 agent: %w", harnessID, err)
		}
		agentIDs = append(agentIDs, agentID)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("store: 遍历 harness %q 承载 agent: %w", harnessID, err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("store: 关闭 harness %q 承载 agent 结果集: %w", harnessID, err)
	}
	if len(agentIDs) == 0 {
		return agentIDs, nil
	}
	if _, err := q.execContext(ctx, `
UPDATE agent_attachments SET status = 'detached', detached_at = ?
WHERE harness_id = ? AND status = 'attached'`, now, harnessID); err != nil {
		return nil, fmt.Errorf("store: 解除 harness %q 承载: %w", harnessID, err)
	}
	return agentIDs, nil
}

// DetachAgentsByDevice 把账号内该设备 harness 当前承载的全部 agent 置 detached（设备吊销级联，
// 05 §2.1/§4.5：与删除 harness 同口径，保留 detached 历史行），返回受影响行数。
func DetachAgentsByDevice(ctx context.Context, q Querier, accountID, deviceID string, now int64) (int, error) {
	res, err := q.execContext(ctx, `
UPDATE agent_attachments SET status = 'detached', detached_at = ?
WHERE status = 'attached'
  AND harness_id IN (SELECT id FROM harnesses WHERE account_id = ? AND device_id = ?)`,
		now, accountID, deviceID)
	if err != nil {
		return 0, fmt.Errorf("store: 解除设备 %q 承载关系: %w", deviceID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("store: 读取设备 %q 承载关系更新行数: %w", deviceID, err)
	}
	return int(affected), nil
}

// DetachAgentsByAccount 把账号下 agent 的 active 承载关系全部置 detached（账号注销/封禁级联）。
func DetachAgentsByAccount(ctx context.Context, q Querier, accountID string, now int64) error {
	if _, err := q.execContext(ctx, `
UPDATE agent_attachments SET status = 'detached', detached_at = ?
WHERE status = 'attached'
  AND (agent_id IN (SELECT id FROM agents WHERE owner_account_id = ?)
       OR harness_id IN (SELECT id FROM harnesses WHERE account_id = ?))`,
		now, accountID, accountID); err != nil {
		return fmt.Errorf("store: 解除账号 %q 的承载关系: %w", accountID, err)
	}
	return nil
}

// RevokeAccountHarnesses 软删账号全部 harness（账号注销/封禁级联）。
func RevokeAccountHarnesses(ctx context.Context, q Querier, accountID string, now int64) error {
	if _, err := q.execContext(ctx,
		`UPDATE harnesses SET revoked_at = ? WHERE account_id = ? AND revoked_at IS NULL`,
		now, accountID); err != nil {
		return fmt.Errorf("store: 吊销账号 %q harness: %w", accountID, err)
	}
	return nil
}

// SoftDeleteAccountAgents 软删账号全部 agent（账号注销级联；agentId 不复用）。
func SoftDeleteAccountAgents(ctx context.Context, q Querier, accountID string, now int64) error {
	if _, err := q.execContext(ctx, `
UPDATE agents SET deleted_at = ?, updated_at = ?
WHERE owner_account_id = ? AND deleted_at IS NULL`, now, now, accountID); err != nil {
		return fmt.Errorf("store: 软删账号 %q agent: %w", accountID, err)
	}
	return nil
}

// RemoveAccountMembers 删除账号及其 agent 的会话成员行（账号注销级联，草案 §2.2 事务顺序）。
func RemoveAccountMembers(ctx context.Context, q Querier, accountID string, now int64) error {
	if _, err := q.execContext(ctx, `
DELETE FROM conversation_members
WHERE (member_kind = 'account' AND member_id = ?)
   OR (member_kind = 'agent' AND member_id IN (SELECT id FROM agents WHERE owner_account_id = ?))`,
		accountID, accountID); err != nil {
		return fmt.Errorf("store: 删除账号 %q 会话成员: %w", accountID, err)
	}
	return nil
}

// DeleteAccountMessages 删除账号及其 agent 发送的消息（附件引用/幂等键随消息级联删除）。
func DeleteAccountMessages(ctx context.Context, q Querier, accountID string) (int64, error) {
	res, err := q.execContext(ctx, `
DELETE FROM messages
WHERE (sender_kind = 'account' AND sender_id = ?)
   OR (sender_kind = 'agent' AND sender_id IN (SELECT id FROM agents WHERE owner_account_id = ?))`,
		accountID, accountID)
	if err != nil {
		return 0, fmt.Errorf("store: 删除账号 %q 消息: %w", accountID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("store: 读取账号 %q 消息删除行数: %w", accountID, err)
	}
	return affected, nil
}

// TombstoneAccount 把账号置注销 tombstone（清空个人信息/凭证摘要；id 永久占用）。
func TombstoneAccount(ctx context.Context, q Querier, accountID string, now int64) error {
	res, err := q.execContext(ctx, `
UPDATE accounts
SET deleted_at = ?, nickname = '', avatar = '', password_hash = NULL,
    recovery_pubkey = NULL, recovery_email = NULL
WHERE id = ? AND deleted_at IS NULL`, now, accountID)
	if err != nil {
		return fmt.Errorf("store: 注销账号 %q: %w", accountID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("store: 读取账号 %q 注销行数: %w", accountID, err)
	}
	if affected == 0 {
		return fmt.Errorf("store: 账号 %q 不存在或已注销: %w", accountID, ErrNotFound)
	}
	return nil
}

// UpdateAccountSecrets 找回成功后更新密码哈希与恢复公钥（旧恢复公钥同时作废）。
func UpdateAccountSecrets(ctx context.Context, q Querier, accountID, passwordHash, recoveryPubkey string) error {
	res, err := q.execContext(ctx, `
UPDATE accounts
SET password_hash = ?, recovery_pubkey = ?
WHERE id = ? AND deleted_at IS NULL`, passwordHash, recoveryPubkey, accountID)
	if err != nil {
		return fmt.Errorf("store: 更新账号 %q 凭证: %w", accountID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("store: 读取账号 %q 凭证更新行数: %w", accountID, err)
	}
	if affected == 0 {
		return fmt.Errorf("store: 账号 %q 不存在或已注销: %w", accountID, ErrNotFound)
	}
	return nil
}

// DeleteAccountDevices 删除账号全部设备行（找回成功后的「删旧设备行」，账号系统 v0.3 §3.3）：
// tokens/cursors/harnesses/pairing_codes 经外键 ON DELETE CASCADE 一并删除；调用方需先发断连事件。
func DeleteAccountDevices(ctx context.Context, q Querier, accountID string) (int, error) {
	res, err := q.execContext(ctx, `DELETE FROM devices WHERE account_id = ?`, accountID)
	if err != nil {
		return 0, fmt.Errorf("store: 删除账号 %q 设备行: %w", accountID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("store: 读取账号 %q 设备删除行数: %w", accountID, err)
	}
	return int(affected), nil
}

// RevokeAccountTokens 吊销账号全部未吊销 token（账号注销/找回；行保留审计）。
func RevokeAccountTokens(ctx context.Context, q Querier, accountID string, now int64) error {
	if _, err := q.execContext(ctx,
		`UPDATE tokens SET revoked_at = ? WHERE account_id = ? AND revoked_at IS NULL`,
		now, accountID); err != nil {
		return fmt.Errorf("store: 吊销账号 %q token: %w", accountID, err)
	}
	return nil
}

// RevokeAccountDevices 吊销账号全部未吊销设备（账号注销/找回；行保留审计）。
func RevokeAccountDevices(ctx context.Context, q Querier, accountID string, now int64) error {
	if _, err := q.execContext(ctx,
		`UPDATE devices SET revoked_at = ? WHERE account_id = ? AND revoked_at IS NULL`,
		now, accountID); err != nil {
		return fmt.Errorf("store: 吊销账号 %q 设备: %w", accountID, err)
	}
	return nil
}

// ListDeviceCursors 返回本设备全部已读游标（/sync 的 cursors[]，按 conversation_id 升序）。
func ListDeviceCursors(ctx context.Context, q Querier, accountID, deviceID string) ([]CursorRow, error) {
	rows, err := q.queryContext(ctx, `
SELECT conversation_id, seq FROM cursors
WHERE account_id = ? AND device_id = ?
ORDER BY conversation_id`, accountID, deviceID)
	if err != nil {
		return nil, fmt.Errorf("store: 查询设备 %q 已读游标: %w", deviceID, err)
	}
	defer func() { _ = rows.Close() }()

	cursors := make([]CursorRow, 0, 4)
	for rows.Next() {
		var cursor CursorRow
		if err := rows.Scan(&cursor.ConversationID, &cursor.ReadSeq); err != nil {
			return nil, fmt.Errorf("store: 读取设备 %q 已读游标: %w", deviceID, err)
		}
		cursors = append(cursors, cursor)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: 遍历设备 %q 已读游标: %w", deviceID, err)
	}
	return cursors, nil
}
