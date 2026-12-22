// 本文件定义认证用例的持久化端口（Repository / TxRepository）与 store 适配实现。
//
// 分层说明（S1 §5.2/§7，以及 P1-Batch2 的取舍）：
//   - 端口由消费方（auth）定义、store 提供实现的能力；本包提供 store 适配器
//     NewRepository(db, extras)，把现有 store 查询函数接到端口上，便于 auth 用内存 fake 单测；
//   - store 目前缺少 5 个设备/账号查询（见 Extras 注释与 INTEGRATION.md），由集成任务在
//     store 包补齐函数后通过 Extras 注入；未注入时受影响的端点返回 500 internal（fail closed），
//     不影响注册/登录/轮换/登出/me 主链路；
//   - 本端口是唯一允许 auth 触碰持久层的位置；api 层不 import store（S1 §6.2 硬规则）。
package auth

import (
	"context"
	"errors"

	"pod-server-go/internal/store"
)

// ErrStoreGap 表示该能力需要 store 包新增查询但集成层尚未注入（对外映射 500 internal）。
var ErrStoreGap = errors.New("auth: store 缺少该认证查询，需集成层注入 Extras 实现（见 INTEGRATION.md）")

// Repository 是认证用例所需的持久化端口（store 适配器见 NewRepository）。
//
// 所有方法都允许传 context；tx 内的方法通过 WithinTx 回调获得，保证「一个用例 = 一个事务」（S2 §3.3）。
type Repository interface {
	// GetAccount 按账号 ID 查账号（含 tombstone 行，由调用方判断 DeletedAt）。
	GetAccount(ctx context.Context, accountID string) (*store.Account, error)
	// GetAccountByRecoveryPubkey 按恢复公钥查活动账号（种子找回）。
	GetAccountByRecoveryPubkey(ctx context.Context, recoveryPubkey string) (*store.Account, error)
	// CountAccounts 统计活动账号数（registration.maxAccounts 门禁与首账号例外用）。
	CountAccounts(ctx context.Context) (int, error)
	// GetDevice 按 (accountId, deviceId) 查设备（含已吊销行）。
	GetDevice(ctx context.Context, accountID, deviceID string) (*store.Device, error)
	// ListDeviceRoles 返回设备当前角色（app/harness）。
	ListDeviceRoles(ctx context.Context, deviceID string) ([]string, error)
	// GetDeviceRequest 按 (accountId, requestId) 查 pending/终态设备请求。
	GetDeviceRequest(ctx context.Context, accountID, requestID string) (*store.DeviceRequest, error)
	// GetDeviceRequestByTokenHash 按 requestToken 摘要查请求（公开轮询）。
	GetDeviceRequestByTokenHash(ctx context.Context, tokenHash string) (*store.DeviceRequest, error)
	// ListPendingDeviceRequests 返回账号 pending 列表。
	ListPendingDeviceRequests(ctx context.Context, accountID string) ([]store.DeviceRequest, error)
	// ListDevices 返回账号全部设备（含已吊销），按创建时间升序。
	ListDevices(ctx context.Context, accountID string) ([]store.Device, error)
	// FindDeviceByPubkey 按账号内公钥查设备（device_already_registered 判重用）。
	FindDeviceByPubkey(ctx context.Context, accountID, pubkey string) (*store.Device, error)
	// CountActiveDevices 统计账号未吊销设备数（设备上限默认 10）。
	CountActiveDevices(ctx context.Context, accountID string) (int, error)
	// TouchDeviceLastSeen 更新设备最近在线时间（≥60s 节流由中间件控制）。
	TouchDeviceLastSeen(ctx context.Context, accountID, deviceID string, now int64) error
	// UpdateDeviceName 修改设备名（PATCH /auth/devices/{deviceId}）。
	UpdateDeviceName(ctx context.Context, accountID, deviceID, name string, now int64) error
	// FindToken 按摘要查 token 行（含 superseded/revoked；状态由 CheckTokenUsable 判定）。
	FindToken(ctx context.Context, digest string) (*store.Token, error)
	// RevokeToken 按摘要吊销 token（未知/已吊销为幂等无操作）。
	RevokeToken(ctx context.Context, digest string, now int64) error
	// WithinTx 在 BEGIN IMMEDIATE 写事务内执行 fn（store.DB.WithinTx）。
	WithinTx(ctx context.Context, fn func(tx TxRepository) error) error
}

// TxRepository 是写事务内的持久化能力（账号+设备+token 的原子落库）。
type TxRepository interface {
	// GetAccount 在事务内按账号 ID 查账号（accountId 唯一性预检；含 tombstone）。
	GetAccount(ctx context.Context, accountID string) (*store.Account, error)
	// NextID 在事务内分配号段 ID（device→d{n} 等；accountId 由 CSPRNG 随机生成，不走号段）。
	NextID(ctx context.Context, kind store.SeqKind, now int64) (string, error)
	// CreateAccount 插入账号行。
	CreateAccount(ctx context.Context, account *store.Account) error
	// CreateDevice 插入设备行。
	CreateDevice(ctx context.Context, device *store.Device) error
	// AddDeviceRole 给设备授予角色（幂等）。
	AddDeviceRole(ctx context.Context, deviceID, role string, now int64) error
	// InsertToken 插入 token 行并回填 ID。
	InsertToken(ctx context.Context, token *store.Token) error
	// SupersedeActiveTokens 把同设备同 role 活动 token 置 superseded_at。
	SupersedeActiveTokens(ctx context.Context, deviceID, role string, now int64) error
	// CountActiveDevices 在事务内统计账号活动设备数（设备上限的竞态兜底）。
	CountActiveDevices(ctx context.Context, accountID string) (int, error)
	// FindDeviceByPubkey 在事务内按账号内公钥查重（device_already_registered 的竞态兜底）。
	FindDeviceByPubkey(ctx context.Context, accountID, pubkey string) (*store.Device, error)
	// RevokeDevice 置设备 revoked_at（行保留审计）。
	RevokeDevice(ctx context.Context, accountID, deviceID string, now int64) error
	// RevokeDeviceTokens 吊销（或删除）该设备全部 token，返回受影响行数。
	RevokeDeviceTokens(ctx context.Context, accountID, deviceID string, now int64) (int, error)
	// GetDevice 在事务内按 (accountId, deviceId) 查设备（含已吊销行）。
	GetDevice(ctx context.Context, accountID, deviceID string) (*store.Device, error)
	// PurgeDevice 硬删除账号内一台已吊销设备行，返回删除行数（0=不存在/未吊销/跨账号）。
	// 依赖外键级联清理 tokens/device_roles/harnesses/cursors/agent_attachments 等（M4 §3.1）。
	PurgeDevice(ctx context.Context, accountID, deviceID string) (int, error)
	// DetachAgentsByDevice 把该设备 harness 当前承载的 agent 全部置 detached（设备吊销级联）。
	DetachAgentsByDevice(ctx context.Context, accountID, deviceID string, now int64) (int, error)
	// UpdateAccountProfile 在事务内更新本人账号的昵称/头像（已校验的值）。
	UpdateAccountProfile(ctx context.Context, accountID, nickname, avatar string) error
	// BumpRev 在事务内递增结构 rev 并返回新值（设备吊销/删除后其他设备据此刷新）。
	BumpRev(ctx context.Context, now int64) (int64, error)
	// CountAccounts 在事务内统计活动账号数（maxAccounts 与首账号例外的竞态兜底）。
	CountAccounts(ctx context.Context) (int, error)
}

// Extras 是 store 尚未提供、需集成任务补齐的认证查询（见 INTEGRATION.md 的函数签名与 SQL）。
//
// 参数用 store.Querier：可传 *store.DB（自动提交）或 *store.Tx（参与事务），
// 与 store 现有查询函数同一形状，便于集成任务把实现直接放在 store 包内。
type Extras interface {
	// CountAccounts 统计未注销账号数：SELECT count(*) FROM accounts WHERE deleted_at IS NULL。
	CountAccounts(ctx context.Context, q store.Querier) (int, error)
	// ListDevices 列出账号全部设备（含已吊销），按 created_at、id 升序。
	ListDevices(ctx context.Context, q store.Querier, accountID string) ([]store.Device, error)
	// FindDeviceByPubkey 按账号内公钥查设备。
	FindDeviceByPubkey(ctx context.Context, q store.Querier, accountID, pubkey string) (*store.Device, error)
	// UpdateDeviceName 修改设备名。
	UpdateDeviceName(ctx context.Context, q store.Querier, accountID, deviceID, name string, now int64) error
	// RevokeDeviceTokens 吊销该设备全部未吊销 token，返回受影响行数。
	RevokeDeviceTokens(ctx context.Context, q store.Querier, accountID, deviceID string, now int64) (int, error)
}

// UnsupportedExtras 是 Extras 的占位实现：所有方法返回 ErrStoreGap（fail closed，不静默降级）。
type UnsupportedExtras struct{}

// CountAccounts 返回 ErrStoreGap。
func (UnsupportedExtras) CountAccounts(context.Context, store.Querier) (int, error) {
	return 0, ErrStoreGap
}

// ListDevices 返回 ErrStoreGap。
func (UnsupportedExtras) ListDevices(context.Context, store.Querier, string) ([]store.Device, error) {
	return nil, ErrStoreGap
}

// FindDeviceByPubkey 返回 ErrStoreGap。
func (UnsupportedExtras) FindDeviceByPubkey(context.Context, store.Querier, string, string) (*store.Device, error) {
	return nil, ErrStoreGap
}

// UpdateDeviceName 返回 ErrStoreGap。
func (UnsupportedExtras) UpdateDeviceName(context.Context, store.Querier, string, string, string, int64) error {
	return ErrStoreGap
}

// RevokeDeviceTokens 返回 ErrStoreGap。
func (UnsupportedExtras) RevokeDeviceTokens(context.Context, store.Querier, string, string, int64) (int, error) {
	return 0, ErrStoreGap
}

// storeRepository 是 Repository 的 store 实现：现有查询直接复用 store 函数，缺口走 Extras。
type storeRepository struct {
	db     *store.DB
	extras Extras
}

// NewRepository 用 *store.DB 构造认证持久化端口；extras 为 nil 时使用 UnsupportedExtras。
//
// 集成示例（main 装配）：
//
//	repo := auth.NewRepository(db, myStoreExtras{})
//	svc, err := auth.NewService(auth.ServiceOptions{Repo: repo, Config: auth.ConfigFrom(cfg)})
func NewRepository(db *store.DB, extras Extras) Repository {
	if extras == nil {
		extras = UnsupportedExtras{}
	}
	return &storeRepository{db: db, extras: extras}
}

// GetAccount 实现 Repository。
func (r *storeRepository) GetAccount(ctx context.Context, accountID string) (*store.Account, error) {
	return store.GetAccountByID(ctx, r.db, accountID)
}

// GetAccountByRecoveryPubkey 实现 Repository。
func (r *storeRepository) GetAccountByRecoveryPubkey(ctx context.Context, recoveryPubkey string) (*store.Account, error) {
	return store.GetAccountByRecoveryPubkey(ctx, r.db, recoveryPubkey)
}

// FindAccountByUsername 已删除：账号系统 v0.3 没有 username，accountId 即唯一标识。

// CountAccounts 实现 Repository。
func (r *storeRepository) CountAccounts(ctx context.Context) (int, error) {
	return r.extras.CountAccounts(ctx, r.db)
}

// GetDevice 实现 Repository。
func (r *storeRepository) GetDevice(ctx context.Context, accountID, deviceID string) (*store.Device, error) {
	return store.GetDevice(ctx, r.db, accountID, deviceID)
}

// ListDeviceRoles 实现 Repository。
func (r *storeRepository) ListDeviceRoles(ctx context.Context, deviceID string) ([]string, error) {
	return store.ListDeviceRoles(ctx, r.db, deviceID)
}

// GetDeviceRequest 实现 Repository。
func (r *storeRepository) GetDeviceRequest(ctx context.Context, accountID, requestID string) (*store.DeviceRequest, error) {
	return store.GetDeviceRequest(ctx, r.db, accountID, requestID)
}

// GetDeviceRequestByTokenHash 实现 Repository。
func (r *storeRepository) GetDeviceRequestByTokenHash(ctx context.Context, tokenHash string) (*store.DeviceRequest, error) {
	return store.GetDeviceRequestByTokenHash(ctx, r.db, tokenHash)
}

// ListPendingDeviceRequests 实现 Repository。
func (r *storeRepository) ListPendingDeviceRequests(ctx context.Context, accountID string) ([]store.DeviceRequest, error) {
	return store.ListPendingDeviceRequests(ctx, r.db, accountID)
}

// ListDevices 实现 Repository。
func (r *storeRepository) ListDevices(ctx context.Context, accountID string) ([]store.Device, error) {
	return r.extras.ListDevices(ctx, r.db, accountID)
}

// FindDeviceByPubkey 实现 Repository。
func (r *storeRepository) FindDeviceByPubkey(ctx context.Context, accountID, pubkey string) (*store.Device, error) {
	return r.extras.FindDeviceByPubkey(ctx, r.db, accountID, pubkey)
}

// CountActiveDevices 实现 Repository。
func (r *storeRepository) CountActiveDevices(ctx context.Context, accountID string) (int, error) {
	return store.CountActiveDevices(ctx, r.db, accountID)
}

// TouchDeviceLastSeen 实现 Repository。
func (r *storeRepository) TouchDeviceLastSeen(ctx context.Context, accountID, deviceID string, now int64) error {
	return store.TouchDeviceLastSeen(ctx, r.db, accountID, deviceID, now)
}

// UpdateDeviceName 实现 Repository。
func (r *storeRepository) UpdateDeviceName(ctx context.Context, accountID, deviceID, name string, now int64) error {
	return r.extras.UpdateDeviceName(ctx, r.db, accountID, deviceID, name, now)
}

// FindToken 实现 Repository。
func (r *storeRepository) FindToken(ctx context.Context, digest string) (*store.Token, error) {
	return store.FindToken(ctx, r.db, digest)
}

// RevokeToken 实现 Repository。
func (r *storeRepository) RevokeToken(ctx context.Context, digest string, now int64) error {
	return store.RevokeToken(ctx, r.db, digest, now)
}

// WithinTx 实现 Repository：在 store 的 BEGIN IMMEDIATE 事务内回调 TxRepository。
func (r *storeRepository) WithinTx(ctx context.Context, fn func(tx TxRepository) error) error {
	return r.db.WithinTx(ctx, func(tx *store.Tx) error {
		return fn(&storeTxRepository{tx: tx, extras: r.extras})
	})
}

// storeTxRepository 是 TxRepository 的 store 实现。
type storeTxRepository struct {
	tx     *store.Tx
	extras Extras
}

// GetAccount 实现 TxRepository（事务内按 accountId 查重）。
func (r *storeTxRepository) GetAccount(ctx context.Context, accountID string) (*store.Account, error) {
	return store.GetAccountByID(ctx, r.tx, accountID)
}

// NextID 实现 TxRepository。
func (r *storeTxRepository) NextID(ctx context.Context, kind store.SeqKind, now int64) (string, error) {
	return store.NextID(ctx, r.tx, kind, now)
}

// CreateAccount 实现 TxRepository。
func (r *storeTxRepository) CreateAccount(ctx context.Context, account *store.Account) error {
	return store.CreateAccount(ctx, r.tx, account)
}

// CreateDevice 实现 TxRepository。
func (r *storeTxRepository) CreateDevice(ctx context.Context, device *store.Device) error {
	return store.CreateDevice(ctx, r.tx, device)
}

// AddDeviceRole 实现 TxRepository。
func (r *storeTxRepository) AddDeviceRole(ctx context.Context, deviceID, role string, now int64) error {
	return store.AddDeviceRole(ctx, r.tx, deviceID, role, now)
}

// InsertToken 实现 TxRepository。
func (r *storeTxRepository) InsertToken(ctx context.Context, token *store.Token) error {
	return store.InsertToken(ctx, r.tx, token)
}

// SupersedeActiveTokens 实现 TxRepository。
func (r *storeTxRepository) SupersedeActiveTokens(ctx context.Context, deviceID, role string, now int64) error {
	return store.SupersedeActiveTokens(ctx, r.tx, deviceID, role, now)
}

// CountActiveDevices 实现 TxRepository。
func (r *storeTxRepository) CountActiveDevices(ctx context.Context, accountID string) (int, error) {
	return store.CountActiveDevices(ctx, r.tx, accountID)
}

// FindDeviceByPubkey 实现 TxRepository。
func (r *storeTxRepository) FindDeviceByPubkey(ctx context.Context, accountID, pubkey string) (*store.Device, error) {
	return r.extras.FindDeviceByPubkey(ctx, r.tx, accountID, pubkey)
}

// RevokeDevice 实现 TxRepository。
func (r *storeTxRepository) RevokeDevice(ctx context.Context, accountID, deviceID string, now int64) error {
	return store.RevokeDevice(ctx, r.tx, accountID, deviceID, now)
}

// RevokeDeviceTokens 实现 TxRepository。
func (r *storeTxRepository) RevokeDeviceTokens(ctx context.Context, accountID, deviceID string, now int64) (int, error) {
	return r.extras.RevokeDeviceTokens(ctx, r.tx, accountID, deviceID, now)
}

// GetDevice 实现 TxRepository。
func (r *storeTxRepository) GetDevice(ctx context.Context, accountID, deviceID string) (*store.Device, error) {
	return store.GetDevice(ctx, r.tx, accountID, deviceID)
}

// PurgeDevice 实现 TxRepository。
func (r *storeTxRepository) PurgeDevice(ctx context.Context, accountID, deviceID string) (int, error) {
	return store.PurgeDevice(ctx, r.tx, accountID, deviceID)
}

// DetachAgentsByDevice 实现 TxRepository。
func (r *storeTxRepository) DetachAgentsByDevice(ctx context.Context, accountID, deviceID string, now int64) (int, error) {
	return store.DetachAgentsByDevice(ctx, r.tx, accountID, deviceID, now)
}

// UpdateAccountProfile 实现 TxRepository。
func (r *storeTxRepository) UpdateAccountProfile(ctx context.Context, accountID, nickname, avatar string) error {
	return store.UpdateAccountProfile(ctx, r.tx, accountID, nickname, avatar)
}

// BumpRev 实现 TxRepository。
func (r *storeTxRepository) BumpRev(ctx context.Context, now int64) (int64, error) {
	return store.BumpRev(ctx, r.tx, now)
}

// CountAccounts 实现 TxRepository。
func (r *storeTxRepository) CountAccounts(ctx context.Context) (int, error) {
	return r.extras.CountAccounts(ctx, r.tx)
}
