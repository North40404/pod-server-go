// accounts / devices / tokens / revs / id_sequences 的基础读写（S2 §4.1、§5、§6）。
//
// 约定：
//   - 时间一律 UTC 毫秒 int64（S1 §3.8），由调用方生成后写入，库端不取 now()；
//   - 可空列用指针表示（nil = NULL）；
//   - 查询函数接收 Querier：传 *DB 走自动提交，传 *Tx 参与 WithinTx 事务；
//   - 唯一约束 / 外键冲突以驱动原始错误返回，业务错误码映射由 domain 负责；
//   - NextSeq / BumpRev 必须在 WithinTx 内调用（先读后写的原子性依赖 BEGIN IMMEDIATE）。

package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// token 角色（S2 §4.1：同设备同 role 至多一个活动 token，可同时持 1 app + 1 harness）。
const (
	TokenRoleApp     = "app"
	TokenRoleHarness = "harness"
)

// Account 对应 accounts 一行；注销 tombstone 保留 ID/deleted_at。
// 登录系统 v0.4：只有 accountId + nickname；恢复凭证是客户端恢复公钥，不是 recoveryCode。
type Account struct {
	ID             string // 13 字符 Crockford base32 小写；随机、不可变、不复用
	Nickname       string // 显示名；活动账号 1–32，注销后清空
	Avatar         string
	PasswordHash   *string // Argon2id PHC 字符串；注销后 NULL
	RecoveryPubkey *string // base64url 32B Ed25519 恢复公钥；活动账号必有，注销后 NULL
	RecoveryEmail  *string // R2 预留，仅存储不校验
	CreatedAt      int64
	BannedAt       *int64 // 封禁时间：删 token + 断 SSE，设备行保留（01 §9.1）
	DeletedAt      *int64 // 注销 tombstone（01 §9.2）
}

// Device 对应 devices 一行；已吊销设备行保留用于审计与登录提示。
type Device struct {
	ID          string // d{n}
	AccountID   string
	Pubkey      string  // base64url(no padding) 32B Ed25519，43 字符；账号内唯一
	Fingerprint string  // SHA-256(raw 32B pubkey) 前 8 字节，小写 16 hex
	Name        string  // 1–32 字符
	Platform    *string // windows|android|linux|macos|other，仅展示
	CreatedAt   int64
	LastSeenAt  *int64
	RevokedAt   *int64
}

// Token 对应 tokens 一行；只存 sha256(token) 摘要，明文只在响应中出现一次（01 §7.1）。
type Token struct {
	ID           int64 // 内部流水号，不对外
	AccountID    string
	DeviceID     string
	Role         string // TokenRoleApp / TokenRoleHarness
	Digest       string // sha256(token) 小写 hex（64 字符），由调用方计算
	CreatedAt    int64
	SupersededAt *int64 // 被同 device+role 新登录替换（隐式轮换）
	RevokedAt    *int64 // 设备吊销 / 封禁 / 注销时显式置位
	ExpiresAt    *int64 // v4.0 恒 NULL（token.ttl 默认关闭）
}

const accountColumns = `id, nickname, avatar, password_hash, recovery_pubkey,
	recovery_email, created_at, banned_at, deleted_at`

const deviceColumns = `id, account_id, pubkey, fingerprint, name, platform, created_at, last_seen_at, revoked_at`

const tokenColumns = `id, account_id, device_id, role, digest, created_at,
	superseded_at, revoked_at, expires_at`

// CreateAccount 插入账号行。账号 ID 由 auth 层用 CSPRNG 生成 13 字符 Crockford base32；
// 唯一冲突返回 ErrAccountConflict（调用方据此换 ID 重试，账号系统规范 §2.2）；
// 昵称等业务校验在 auth 层，库级 CHECK（长度/字符集/tombstone 形态）兜底。
func CreateAccount(ctx context.Context, q Querier, a *Account) error {
	if a == nil {
		return errors.New("store: CreateAccount: account 不能为 nil")
	}
	_, err := q.execContext(ctx, `
INSERT INTO accounts (id, nickname, avatar, password_hash, recovery_pubkey,
                      recovery_email, created_at, banned_at, deleted_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		a.ID, a.Nickname, a.Avatar, a.PasswordHash, a.RecoveryPubkey,
		a.RecoveryEmail, a.CreatedAt, a.BannedAt, a.DeletedAt)
	if err != nil {
		if IsUniqueViolation(err) {
			return fmt.Errorf("store: 创建账号 %q: %w: %v", a.ID, ErrAccountConflict, err)
		}
		return fmt.Errorf("store: 创建账号 %q: %w", a.ID, err)
	}
	return nil
}

// UpdateAccountProfile 更新账号可变公开资料（昵称/头像）。仅活动账号可写；调用方在同一
// 写事务内向它传入已校验的 nickname/avatar，并在之后 BumpRev。
func UpdateAccountProfile(ctx context.Context, q Querier, accountID, nickname, avatar string) error {
	res, err := q.execContext(ctx,
		`UPDATE accounts SET nickname = ?, avatar = ? WHERE id = ? AND deleted_at IS NULL`,
		nickname, avatar, accountID)
	if err != nil {
		return fmt.Errorf("store: 更新账号 %q 资料: %w", accountID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("store: 读取账号 %q 资料更新行数: %w", accountID, err)
	}
	if affected == 0 {
		return fmt.Errorf("store: 活动账号 %q 不存在: %w", accountID, ErrNotFound)
	}
	return nil
}

// IsUniqueViolation 判断底层错误是否为 SQLite 唯一约束冲突（主键/唯一索引）。
//
// modernc.org/sqlite 的驱动错误文本包含 "UNIQUE constraint failed"（不同版本措辞稳定），
// 这里以文本匹配兜底，避免把驱动私有错误类型泄露到业务层；同时兼容 ErrAccountConflict 包装。
func IsUniqueViolation(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrAccountConflict) {
		return true
	}
	message := err.Error()
	return strings.Contains(message, "UNIQUE constraint failed") ||
		strings.Contains(message, "constraint failed: UNIQUE")
}

// GetAccountByID 按账号 ID 查账号（含 tombstone 行）。
func GetAccountByID(ctx context.Context, q Querier, accountID string) (*Account, error) {
	row := q.queryRowContext(ctx, `SELECT `+accountColumns+` FROM accounts WHERE id = ?`, accountID)
	return scanAccount(row, "id", accountID)
}

// GetAccountByRecoveryPubkey 按恢复公钥查活动账号（种子找回；注销 tombstone 的恢复公钥为 NULL）。
func GetAccountByRecoveryPubkey(ctx context.Context, q Querier, recoveryPubkey string) (*Account, error) {
	row := q.queryRowContext(ctx, `SELECT `+accountColumns+` FROM accounts
		WHERE recovery_pubkey = ? AND deleted_at IS NULL`, recoveryPubkey)
	return scanAccount(row, "recovery_pubkey", recoveryPubkey)
}

// scanAccount 读取一行账号；key/value 只用于错误信息。
func scanAccount(row *sql.Row, key, value string) (*Account, error) {
	var (
		a                            Account
		passwordHash, recoveryPubkey sql.NullString
		recoveryEmail                sql.NullString
		bannedAt, deletedAt          sql.NullInt64
	)
	err := row.Scan(&a.ID, &a.Nickname, &a.Avatar, &passwordHash, &recoveryPubkey,
		&recoveryEmail, &a.CreatedAt, &bannedAt, &deletedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("store: 账号(%s=%q)不存在: %w", key, value, ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("store: 查询账号(%s=%q): %w", key, value, err)
	}
	a.PasswordHash = nullStringPtr(passwordHash)
	a.RecoveryPubkey = nullStringPtr(recoveryPubkey)
	a.RecoveryEmail = nullStringPtr(recoveryEmail)
	a.BannedAt = nullInt64Ptr(bannedAt)
	a.DeletedAt = nullInt64Ptr(deletedAt)
	return &a, nil
}

// CreateDevice 插入设备行；pubkey 在同一账号内唯一（跨账号允许同公钥，01 §3.3）。
func CreateDevice(ctx context.Context, q Querier, d *Device) error {
	if d == nil {
		return errors.New("store: CreateDevice: device 不能为 nil")
	}
	_, err := q.execContext(ctx, `
INSERT INTO devices (id, account_id, pubkey, fingerprint, name, platform, created_at, last_seen_at, revoked_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		d.ID, d.AccountID, d.Pubkey, d.Fingerprint, d.Name, d.Platform, d.CreatedAt, d.LastSeenAt, d.RevokedAt)
	if err != nil {
		return fmt.Errorf("store: 创建设备 %q（账号 %q）: %w", d.ID, d.AccountID, err)
	}
	return nil
}

// AddDeviceRole 给设备授予角色（幂等；角色只在入网 pending 批准时写入）。
func AddDeviceRole(ctx context.Context, q Querier, deviceID, role string, now int64) error {
	if role != TokenRoleApp && role != TokenRoleHarness {
		return fmt.Errorf("store: 非法设备角色 %q", role)
	}
	if _, err := q.execContext(ctx, `
INSERT OR IGNORE INTO device_roles (device_id, role, created_at) VALUES (?, ?, ?)`,
		deviceID, role, now); err != nil {
		return fmt.Errorf("store: 授予设备 %q 角色 %q: %w", deviceID, role, err)
	}
	return nil
}

// ListDeviceRoles 返回设备当前角色（按 app、harness 固定顺序）。
func ListDeviceRoles(ctx context.Context, q Querier, deviceID string) ([]string, error) {
	rows, err := q.queryContext(ctx,
		`SELECT role FROM device_roles WHERE device_id = ?
		 ORDER BY CASE role WHEN 'app' THEN 0 ELSE 1 END`, deviceID)
	if err != nil {
		return nil, fmt.Errorf("store: 查询设备 %q 角色: %w", deviceID, err)
	}
	defer rows.Close()
	roles := make([]string, 0, 2)
	for rows.Next() {
		var role string
		if err := rows.Scan(&role); err != nil {
			return nil, fmt.Errorf("store: 读取设备 %q 角色: %w", deviceID, err)
		}
		roles = append(roles, role)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: 遍历设备 %q 角色: %w", deviceID, err)
	}
	return roles, nil
}

// InvalidatePendingDeviceRequests 在账号恢复时作废该账号全部 pending。
func InvalidatePendingDeviceRequests(ctx context.Context, q Querier, accountID string, now int64) error {
	if _, err := q.execContext(ctx, `
UPDATE device_requests SET state='invalidated', resolved_at=?
WHERE account_id=? AND state='pending'`, now, accountID); err != nil {
		return fmt.Errorf("store: 作废账号 %q pending 设备请求: %w", accountID, err)
	}
	return nil
}

// GetDevice 按 (account_id, id) 查设备（含已吊销行）；跨账号拿不到别人的设备。
func GetDevice(ctx context.Context, q Querier, accountID, deviceID string) (*Device, error) {
	row := q.queryRowContext(ctx,
		`SELECT `+deviceColumns+` FROM devices WHERE account_id = ? AND id = ?`, accountID, deviceID)
	var (
		d                     Device
		platform              sql.NullString
		lastSeenAt, revokedAt sql.NullInt64
	)
	err := row.Scan(&d.ID, &d.AccountID, &d.Pubkey, &d.Fingerprint, &d.Name, &platform, &d.CreatedAt,
		&lastSeenAt, &revokedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("store: 设备(account_id=%q, id=%q)不存在: %w", accountID, deviceID, ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("store: 查询设备 %q: %w", deviceID, err)
	}
	d.Platform = nullStringPtr(platform)
	d.LastSeenAt = nullInt64Ptr(lastSeenAt)
	d.RevokedAt = nullInt64Ptr(revokedAt)
	return &d, nil
}

// CountActiveDevices 数账号下未吊销设备数（活动设备上限默认 10，由 domain 在事务内判定）。
func CountActiveDevices(ctx context.Context, q Querier, accountID string) (int, error) {
	var n int
	err := q.queryRowContext(ctx,
		`SELECT count(*) FROM devices WHERE account_id = ? AND revoked_at IS NULL`, accountID).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("store: 统计账号 %q 活动设备数: %w", accountID, err)
	}
	return n, nil
}

// TouchDeviceLastSeen 更新设备最近在线时间（鉴权请求节流，≥60s 一次由 domain 控制，01 §5.2）。
func TouchDeviceLastSeen(ctx context.Context, q Querier, accountID, deviceID string, now int64) error {
	if _, err := q.execContext(ctx,
		`UPDATE devices SET last_seen_at = ? WHERE account_id = ? AND id = ?`,
		now, accountID, deviceID); err != nil {
		return fmt.Errorf("store: 更新设备 %q 最近在线: %w", deviceID, err)
	}
	return nil
}

// RevokeDevice 标记设备吊销（行保留用于审计；token 吊销由调用方在同事务内一并处理）。
func RevokeDevice(ctx context.Context, q Querier, accountID, deviceID string, now int64) error {
	if _, err := q.execContext(ctx,
		`UPDATE devices SET revoked_at = ? WHERE account_id = ? AND id = ? AND revoked_at IS NULL`,
		now, accountID, deviceID); err != nil {
		return fmt.Errorf("store: 吊销设备 %q: %w", deviceID, err)
	}
	return nil
}

// InsertToken 插入 token 行（digest 由调用方计算 sha256 摘要后传入），并回填 t.ID。
func InsertToken(ctx context.Context, q Querier, t *Token) error {
	if t == nil {
		return errors.New("store: InsertToken: token 不能为 nil")
	}
	res, err := q.execContext(ctx, `
INSERT INTO tokens (account_id, device_id, role, digest, created_at, superseded_at, revoked_at, expires_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		t.AccountID, t.DeviceID, t.Role, t.Digest, t.CreatedAt, t.SupersededAt, t.RevokedAt, t.ExpiresAt)
	if err != nil {
		return fmt.Errorf("store: 写入 token（device=%q, role=%q）: %w", t.DeviceID, t.Role, err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return fmt.Errorf("store: 读取 token 流水号: %w", err)
	}
	t.ID = id
	return nil
}

// FindToken 按摘要查 token 行（含 superseded / revoked 行；是否可用由调用方按状态判定）。
func FindToken(ctx context.Context, q Querier, digest string) (*Token, error) {
	row := q.queryRowContext(ctx, `SELECT `+tokenColumns+` FROM tokens WHERE digest = ?`, digest)
	var (
		t                                  Token
		supersededAt, revokedAt, expiresAt sql.NullInt64
	)
	err := row.Scan(&t.ID, &t.AccountID, &t.DeviceID, &t.Role, &t.Digest, &t.CreatedAt,
		&supersededAt, &revokedAt, &expiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("store: token 摘要不存在: %w", ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("store: 查询 token: %w", err)
	}
	t.SupersededAt = nullInt64Ptr(supersededAt)
	t.RevokedAt = nullInt64Ptr(revokedAt)
	t.ExpiresAt = nullInt64Ptr(expiresAt)
	return &t, nil
}

// RevokeToken 按摘要吊销 token：置 revoked_at；未知摘要/已吊销为幂等无操作。
func RevokeToken(ctx context.Context, q Querier, digest string, now int64) error {
	if _, err := q.execContext(ctx,
		`UPDATE tokens SET revoked_at = ? WHERE digest = ? AND revoked_at IS NULL`, now, digest); err != nil {
		return fmt.Errorf("store: 吊销 token: %w", err)
	}
	return nil
}

// SupersedeActiveTokens 把同设备同 role 的其余活动 token 置 superseded_at（同 role 再登录 =
// 隐式轮换，01 §7.1）。必须在插入新 token 之前、同一写事务内调用。
func SupersedeActiveTokens(ctx context.Context, q Querier, deviceID, role string, now int64) error {
	if _, err := q.execContext(ctx, `
UPDATE tokens SET superseded_at = ?
WHERE device_id = ? AND role = ? AND superseded_at IS NULL AND revoked_at IS NULL`,
		now, deviceID, role); err != nil {
		return fmt.Errorf("store: 轮换设备 %q 的 %s token: %w", deviceID, role, err)
	}
	return nil
}

// GetRev 读取全局结构 rev（revs.name='global'，S2 §6：同账号全部设备共享同一 rev）。
func GetRev(ctx context.Context, q Querier) (int64, error) {
	var rev int64
	if err := q.queryRowContext(ctx, `SELECT value FROM revs WHERE name = 'global'`).Scan(&rev); err != nil {
		return 0, fmt.Errorf("store: 读取全局 rev: %w", err)
	}
	return rev, nil
}

// BumpRev 在写事务内把全局 rev +1 并返回新值（S2 §6：只统计结构变更；新消息/游标/typing 不 bump）。
func BumpRev(ctx context.Context, tx *Tx, now int64) (int64, error) {
	var current int64
	if err := tx.queryRowContext(ctx, `SELECT value FROM revs WHERE name = 'global'`).Scan(&current); err != nil {
		return 0, fmt.Errorf("store: 读取全局 rev: %w", err)
	}
	next := current + 1
	if _, err := tx.execContext(ctx,
		`UPDATE revs SET value = ?, updated_at = ? WHERE name = 'global'`, next, now); err != nil {
		return 0, fmt.Errorf("store: 更新全局 rev: %w", err)
	}
	return next, nil
}

// SeqKind 是 id_sequences 的号段名（schema 种子的 9 个号段，S2 §4.3）。
type SeqKind string

// 号段名（与 schema.sql 种子数据一致；accountId 由 CSPRNG 随机生成，不占号段）。
const (
	SeqDevice        SeqKind = "device"
	SeqDeviceRequest SeqKind = "device_request"
	SeqAgent         SeqKind = "agent"
	SeqHarness       SeqKind = "harness"
	SeqConversation  SeqKind = "conversation"
	SeqGroup         SeqKind = "group"
	SeqFriendRequest SeqKind = "friend_request"
	SeqMessage       SeqKind = "message"
	SeqInvite        SeqKind = "invite" // R2 群邀请（P3 启用）
)

// seqPrefixes 是号段 → 对外 ID 前缀（S2 §4.3 / schema.sql 号段注释）。
var seqPrefixes = map[SeqKind]string{
	SeqDevice:        "d",
	SeqDeviceRequest: "dr",
	SeqAgent:         "a",
	SeqHarness:       "h",
	SeqConversation:  "c",
	SeqGroup:         "g", // 群沿用旧号段习惯，从 g20000001 起
	SeqFriendRequest: "fr",
	SeqMessage:       "m", // messageId=m{n} 已冻结
	SeqInvite:        "i",
}

// FormatID 把序号格式化为对外 ID：device→d{n}、message→m{n}、group→g{n}、friend_request→fr{n}；
// 未知号段返回空串。accountId 不再走号段（随机 13 字符，见 auth.GenerateAccountID）。
func FormatID(kind SeqKind, n int64) string {
	prefix, ok := seqPrefixes[kind]
	if !ok {
		return ""
	}
	return prefix + strconv.FormatInt(n, 10)
}

// NextSeq 在写事务内分配 kind 号段的下一个序号（从 1 起、号段不回收，S2 §2-P6）。
// 必须先通过 WithinTx 拿到 tx：SELECT + UPDATE 的原子性依赖 BEGIN IMMEDIATE 的写串行化。
func NextSeq(ctx context.Context, tx *Tx, kind SeqKind, now int64) (int64, error) {
	var next int64
	err := tx.queryRowContext(ctx, `SELECT next_value FROM id_sequences WHERE name = ?`, string(kind)).Scan(&next)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, fmt.Errorf("store: 未知号段 %q: %w", string(kind), ErrNotFound)
	}
	if err != nil {
		return 0, fmt.Errorf("store: 读取号段 %s: %w", string(kind), err)
	}
	if _, err := tx.execContext(ctx,
		`UPDATE id_sequences SET next_value = next_value + 1, updated_at = ? WHERE name = ?`,
		now, string(kind)); err != nil {
		return 0, fmt.Errorf("store: 分配号段 %s: %w", string(kind), err)
	}
	return next, nil
}

// NextID 是 NextSeq + FormatID 的便捷组合（如 NextID(SeqMessage) → "m1"）。
func NextID(ctx context.Context, tx *Tx, kind SeqKind, now int64) (string, error) {
	n, err := NextSeq(ctx, tx, kind, now)
	if err != nil {
		return "", err
	}
	return FormatID(kind, n), nil
}

// nullStringPtr 把 sql.NullString 转成 *string（Invalid → nil）。
func nullStringPtr(v sql.NullString) *string {
	if !v.Valid {
		return nil
	}
	s := v.String
	return &s
}

// nullInt64Ptr 把 sql.NullInt64 转成 *int64（Invalid → nil）。
func nullInt64Ptr(v sql.NullInt64) *int64 {
	if !v.Valid {
		return nil
	}
	n := v.Int64
	return &n
}
