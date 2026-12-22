package auth

import (
	"context"
	"crypto/ed25519"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"pod-server-go/internal/config"
	"pod-server-go/internal/store"
)

// 测试用固定密钥：RFC 8032 §7.1 Test 1/2/3 公开向量（非真实密钥，见 fixtures auth/01）。
const (
	// testSeedHex/testPubkeyBase64URL 是 Test 1：app 首设备密钥对。
	testSeedHex         = "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60"
	testPubkeyBase64URL = "11qYAYKxCrfVS_7TyWQHOg7hcvPapiMlrwIaaPcHURo"

	// testRecoverySeedHex/testRecoveryPubkeyBase64URL 是 Test 3：账号恢复密钥对（v0.4 §3）。
	testRecoverySeedHex         = "c5aa8df43f9f837bedb7442f31dcb7b166d38535076f094b85ce3a2e0b4458f7"
	testRecoveryPubkeyBase64URL = "_FHNjmIYoaONpH7QAjDwWAgW7RO6MwOsXeuRFUiQgCU"

	// testNewRecoverySeedHex/testNewRecoveryPubkeyBase64URL 是 Test 2：找回时的新恢复密钥对。
	testNewRecoverySeedHex         = "4ccd089b28ff96da9db6c346ec114e0f5b8a319f35aba624da8cf6ed4fb8a6fb"
	testNewRecoveryPubkeyBase64URL = "PUAXw-hDiVqStwqnTRt-vJyYLM8uxJaMwM1V8Sr0Zgw"

	// testNewDeviceSeedHex/testNewDevicePubkeyBase64URL 是新增设备密钥对（Test 2 的 seed 复用为设备密钥）。
	testNewDeviceSeedHex         = "4ccd089b28ff96da9db6c346ec114e0f5b8a319f35aba624da8cf6ed4fb8a6fb"
	testNewDevicePubkeyBase64URL = "PUAXw-hDiVqStwqnTRt-vJyYLM8uxJaMwM1V8Sr0Zgw"
)

// testClockMillis 是 fakeClock 的固定起点（与服务端 recoveryProof at 窗口对齐）。
const testClockMillis int64 = 1_766_580_000_000

// testSeedBytes 返回固定 seed 的原始字节。
func testSeedBytes(t *testing.T) []byte {
	t.Helper()
	return mustDecodeHex(t, testSeedHex)
}

// testPrivateKey 返回固定 seed 对应的 ed25519 私钥。
func testPrivateKey(t *testing.T) ed25519.PrivateKey {
	t.Helper()
	return ed25519PrivateKeyFromSeed(t, testSeedBytes(t))
}

// privateKeyFromHex 从 hex seed 还原 ed25519 私钥（RFC 8032 公开向量；非真实密钥）。
func privateKeyFromHex(t *testing.T, seedHex string) ed25519.PrivateKey {
	t.Helper()
	return ed25519PrivateKeyFromSeed(t, mustDecodeHex(t, seedHex))
}

// pointerOf 返回字符串指针（可空列赋值用）。
func pointerOf(value string) *string { return &value }

// fingerprintOfPubkey 返回公钥的 16 位小写 hex 指纹；非法公钥返回全 0（仅测试替身兜底）。
func fingerprintOfPubkey(pubkey string) string {
	publicKey, err := DecodePublicKey(pubkey)
	if err != nil {
		return strings.Repeat("0", FingerprintHexLength)
	}
	return Fingerprint(publicKey)
}

// testFingerprint 计算合法公钥的指纹（测试断言用；非法公钥直接终止）。
func testFingerprint(t *testing.T, pubkey string) string {
	t.Helper()
	publicKey, err := ParseDevicePubkey(pubkey)
	if err != nil {
		t.Fatalf("ParseDevicePubkey(%q): %+v", pubkey, err)
	}
	return Fingerprint(publicKey)
}

// signCanonical 用私钥对 canonical 签名并编码为 base64url（无填充）。
func signCanonical(privateKey ed25519.PrivateKey, canonical string) string {
	return EncodeSignature(ed25519.Sign(privateKey, []byte(canonical)))
}

// signLoginV4 用设备私钥签 v0.4 登录 canonical（含 role；`pod-v4-login\naccountId\ndeviceId\nrole\nnonce\nat`）。
func signLoginV4(privateKey ed25519.PrivateKey, accountID, deviceID string, role Role, nonce string, at int64) string {
	return signCanonical(privateKey, CanonicalLoginV4(accountID, deviceID, role, nonce, at))
}

// testRecoveryProof 用固定恢复私钥构造注册所需的持有证明（v0.4 §3.2）。
func testRecoveryProof(t *testing.T, recoveryPubkey string, at int64) RecoveryProofInput {
	t.Helper()
	privateKey := privateKeyFromHex(t, testRecoverySeedHex)
	return RecoveryProofInput{
		At:        at,
		Signature: signCanonical(privateKey, CanonicalRecoveryProof(recoveryPubkey, at)),
	}
}

// 测试替身：内存 Repository，覆盖认证用例需要的全部读写；不依赖 SQLite（auth 单测保持纯内存）。

// fakeClock 是可控毫秒时钟。
type fakeClock struct {
	mu sync.Mutex
	ms int64
}

// Now 返回固定/可控的当前时间。
func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return time.UnixMilli(c.ms)
}

// Advance 前进指定毫秒。
func (c *fakeClock) Advance(milliseconds int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ms += milliseconds
}

// fakePasswordHasher 是确定性密码哈希替身（不用于生产；真实实现见 password_argon2.go）。
type fakePasswordHasher struct{}

// Hash 返回可逆但固定的假哈希（仅测试）。
func (fakePasswordHasher) Hash(password string) (string, error) {
	return "$fake$" + TokenDigest(password), nil
}

// Verify 校验假哈希。
func (fakePasswordHasher) Verify(encodedHash, password string) (bool, error) {
	return encodedHash == "$fake$"+TokenDigest(password), nil
}

// fakeRepository 是 Repository 的内存实现。
//
// v0.4 语义：devices 不再带 role 列，角色集合单独维护（device_roles）；新设备 pending 用
// 真实 SQLite 覆盖（account_test.go / device_request_test.go），这里只提供查询骨架。
type fakeRepository struct {
	mu             sync.Mutex
	accounts       map[string]*store.Account
	devices        map[string]*store.Device // accountID + "\x00" + deviceID
	roles          map[string]map[string]struct{}
	tokens         map[string]*store.Token // digest → token
	deviceRequests map[string]*store.DeviceRequest
	nextToken      int64
	nextNum        map[store.SeqKind]int64
	lastSeen       map[string]int64
	rev            int64
}

// newFakeRepository 构造空的内存仓储。
func newFakeRepository() *fakeRepository {
	return &fakeRepository{
		accounts:       make(map[string]*store.Account),
		devices:        make(map[string]*store.Device),
		roles:          make(map[string]map[string]struct{}),
		tokens:         make(map[string]*store.Token),
		deviceRequests: make(map[string]*store.DeviceRequest),
		nextNum:        make(map[store.SeqKind]int64),
		lastSeen:       make(map[string]int64),
	}
}

// deviceKey 组合设备主键。
func deviceKey(accountID, deviceID string) string { return accountID + "\x00" + deviceID }

// seedAccount 预置账号行。
func (r *fakeRepository) seedAccount(account *store.Account) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.accounts[account.ID] = account
}

// seedDevice 预置设备行（指纹为空时按公钥补齐，便于 v0.4 设备列表断言）。
func (r *fakeRepository) seedDevice(device *store.Device) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if device.Fingerprint == "" {
		device.Fingerprint = fingerprintOfPubkey(device.Pubkey)
	}
	r.devices[deviceKey(device.AccountID, device.ID)] = device
}

// grantRoleLocked 记录设备角色；调用方需持锁。
func (r *fakeRepository) grantRoleLocked(deviceID string, roles ...string) {
	if r.roles[deviceID] == nil {
		r.roles[deviceID] = make(map[string]struct{}, len(roles))
	}
	for _, role := range roles {
		r.roles[deviceID][role] = struct{}{}
	}
}

// grantRole 给设备授予角色（可在 seedLoginAccount 之后调用；app/harness 多角色语义）。
func (r *fakeRepository) grantRole(deviceID string, roles ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.grantRoleLocked(deviceID, roles...)
}

// idExistsLocked 判断账号/设备 ID 是否已被占用；调用方需持锁。
func (r *fakeRepository) idExistsLocked(kind store.SeqKind, id string) bool {
	switch kind {
	case store.SeqDevice:
		for _, device := range r.devices {
			if device.ID == id {
				return true
			}
		}
		return false
	default:
		return false
	}
}

// GetAccount 实现 Repository。
func (r *fakeRepository) GetAccount(_ context.Context, accountID string) (*store.Account, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	account, ok := r.accounts[accountID]
	if !ok {
		return nil, fmt.Errorf("fake: 账号不存在: %w", store.ErrNotFound)
	}
	return account, nil
}

// GetAccountByRecoveryPubkey 实现 Repository（活动账号恢复公钥唯一）。
func (r *fakeRepository) GetAccountByRecoveryPubkey(_ context.Context, recoveryPubkey string) (*store.Account, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, account := range r.accounts {
		if account.DeletedAt != nil || account.RecoveryPubkey == nil {
			continue
		}
		if *account.RecoveryPubkey == recoveryPubkey {
			return account, nil
		}
	}
	return nil, fmt.Errorf("fake: 恢复公钥不存在: %w", store.ErrNotFound)
}

// CountAccounts 实现 Repository（只统计未注销账号）。
func (r *fakeRepository) CountAccounts(_ context.Context) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.countAccountsLocked(), nil
}

// countAccountsLocked 统计未注销账号数；调用方需持锁。
func (r *fakeRepository) countAccountsLocked() int {
	count := 0
	for _, account := range r.accounts {
		if account.DeletedAt == nil {
			count++
		}
	}
	return count
}

// GetDevice 实现 Repository。
func (r *fakeRepository) GetDevice(_ context.Context, accountID, deviceID string) (*store.Device, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	device, ok := r.devices[deviceKey(accountID, deviceID)]
	if !ok {
		return nil, fmt.Errorf("fake: 设备不存在: %w", store.ErrNotFound)
	}
	return device, nil
}

// ListDeviceRoles 实现 Repository（固定 app → harness 顺序，与 store 一致）。
func (r *fakeRepository) ListDeviceRoles(_ context.Context, deviceID string) ([]string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.listRolesLocked(deviceID), nil
}

// listRolesLocked 返回设备角色的固定顺序副本；调用方需持锁。
func (r *fakeRepository) listRolesLocked(deviceID string) []string {
	roles := make([]string, 0, 2)
	for _, role := range []string{string(RoleApp), string(RoleHarness)} {
		if _, ok := r.roles[deviceID][role]; ok {
			roles = append(roles, role)
		}
	}
	return roles
}

// GetDeviceRequest 实现 Repository（fake 环境不仿真 pending；真实链路用 SQLite 覆盖）。
func (r *fakeRepository) GetDeviceRequest(_ context.Context, accountID, requestID string) (*store.DeviceRequest, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	request, ok := r.deviceRequests[requestID]
	if !ok || request.AccountID != accountID {
		return nil, fmt.Errorf("fake: 设备请求不存在: %w", store.ErrNotFound)
	}
	return request, nil
}

// GetDeviceRequestByTokenHash 实现 Repository。
func (r *fakeRepository) GetDeviceRequestByTokenHash(_ context.Context, tokenHash string) (*store.DeviceRequest, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, request := range r.deviceRequests {
		if request.RequestTokenHash == tokenHash {
			return request, nil
		}
	}
	return nil, fmt.Errorf("fake: 设备请求不存在: %w", store.ErrNotFound)
}

// ListPendingDeviceRequests 实现 Repository。
func (r *fakeRepository) ListPendingDeviceRequests(_ context.Context, accountID string) ([]store.DeviceRequest, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	requests := make([]store.DeviceRequest, 0, 2)
	for _, request := range r.deviceRequests {
		if request.AccountID == accountID && request.State == "pending" {
			requests = append(requests, *request)
		}
	}
	return requests, nil
}

// ListDevices 实现 Repository。
func (r *fakeRepository) ListDevices(_ context.Context, accountID string) ([]store.Device, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	list := make([]store.Device, 0, len(r.devices))
	for _, device := range r.devices {
		if device.AccountID == accountID {
			list = append(list, *device)
		}
	}
	return list, nil
}

// FindDeviceByPubkey 实现 Repository。
func (r *fakeRepository) FindDeviceByPubkey(_ context.Context, accountID, pubkey string) (*store.Device, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, device := range r.devices {
		if device.AccountID == accountID && device.Pubkey == pubkey {
			return device, nil
		}
	}
	return nil, fmt.Errorf("fake: 公钥未注册: %w", store.ErrNotFound)
}

// CountActiveDevices 实现 Repository。
func (r *fakeRepository) CountActiveDevices(_ context.Context, accountID string) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.countActiveDevicesLocked(accountID), nil
}

// countActiveDevicesLocked 统计未吊销设备数；调用方需持锁。
func (r *fakeRepository) countActiveDevicesLocked(accountID string) int {
	count := 0
	for _, device := range r.devices {
		if device.AccountID == accountID && device.RevokedAt == nil {
			count++
		}
	}
	return count
}

// TouchDeviceLastSeen 实现 Repository。
func (r *fakeRepository) TouchDeviceLastSeen(_ context.Context, accountID, deviceID string, now int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if device, ok := r.devices[deviceKey(accountID, deviceID)]; ok {
		device.LastSeenAt = &now
	}
	r.lastSeen[deviceID] = now
	return nil
}

// UpdateDeviceName 实现 Repository。
func (r *fakeRepository) UpdateDeviceName(_ context.Context, accountID, deviceID, name string, _ int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	device, ok := r.devices[deviceKey(accountID, deviceID)]
	if !ok {
		return fmt.Errorf("fake: 设备不存在: %w", store.ErrNotFound)
	}
	device.Name = name
	return nil
}

// FindToken 实现 Repository。
func (r *fakeRepository) FindToken(_ context.Context, digest string) (*store.Token, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	token, ok := r.tokens[digest]
	if !ok {
		return nil, fmt.Errorf("fake: token 不存在: %w", store.ErrNotFound)
	}
	return token, nil
}

// RevokeToken 实现 Repository。
func (r *fakeRepository) RevokeToken(_ context.Context, digest string, now int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if token, ok := r.tokens[digest]; ok && token.RevokedAt == nil {
		token.RevokedAt = &now
	}
	return nil
}

// WithinTx 实现 Repository：直接回调（内存替身无真实事务语义，测试单线程执行）。
func (r *fakeRepository) WithinTx(ctx context.Context, fn func(tx TxRepository) error) error {
	return fn(&fakeTxRepository{repo: r})
}

// fakeTxRepository 是 TxRepository 的内存实现。
type fakeTxRepository struct {
	repo *fakeRepository
}

// GetAccount 实现 TxRepository（事务内按 accountId 查重）。
func (t *fakeTxRepository) GetAccount(ctx context.Context, accountID string) (*store.Account, error) {
	return t.repo.GetAccount(ctx, accountID)
}

// NextID 实现 TxRepository：按号段递增并跳过已被 seed 占用的 ID。
func (t *fakeTxRepository) NextID(_ context.Context, kind store.SeqKind, _ int64) (string, error) {
	t.repo.mu.Lock()
	defer t.repo.mu.Unlock()
	for {
		t.repo.nextNum[kind]++
		id := store.FormatID(kind, t.repo.nextNum[kind])
		if id == "" {
			return "", fmt.Errorf("fake: 未知识别号段 %q", kind)
		}
		if !t.repo.idExistsLocked(kind, id) {
			return id, nil
		}
	}
}

// CreateAccount 实现 TxRepository（模拟唯一约束：重复 accountId 返回 ErrAccountConflict）。
func (t *fakeTxRepository) CreateAccount(_ context.Context, account *store.Account) error {
	t.repo.mu.Lock()
	defer t.repo.mu.Unlock()
	if _, exists := t.repo.accounts[account.ID]; exists {
		return fmt.Errorf("fake: 创建账号 %q: %w", account.ID, store.ErrAccountConflict)
	}
	t.repo.accounts[account.ID] = account
	return nil
}

// CreateDevice 实现 TxRepository。
func (t *fakeTxRepository) CreateDevice(_ context.Context, device *store.Device) error {
	t.repo.seedDevice(device)
	return nil
}

// AddDeviceRole 实现 TxRepository（device_roles 授权行，幂等）。
func (t *fakeTxRepository) AddDeviceRole(_ context.Context, deviceID, role string, _ int64) error {
	t.repo.mu.Lock()
	defer t.repo.mu.Unlock()
	t.repo.grantRoleLocked(deviceID, role)
	return nil
}

// InsertToken 实现 TxRepository。
func (t *fakeTxRepository) InsertToken(_ context.Context, token *store.Token) error {
	t.repo.mu.Lock()
	defer t.repo.mu.Unlock()
	t.repo.nextToken++
	token.ID = t.repo.nextToken
	t.repo.tokens[token.Digest] = token
	return nil
}

// SupersedeActiveTokens 实现 TxRepository。
func (t *fakeTxRepository) SupersedeActiveTokens(_ context.Context, deviceID, role string, now int64) error {
	t.repo.mu.Lock()
	defer t.repo.mu.Unlock()
	for _, token := range t.repo.tokens {
		if token.DeviceID == deviceID && token.Role == role && token.SupersededAt == nil && token.RevokedAt == nil {
			supersededAt := now
			token.SupersededAt = &supersededAt
		}
	}
	return nil
}

// CountActiveDevices 实现 TxRepository。
func (t *fakeTxRepository) CountActiveDevices(ctx context.Context, accountID string) (int, error) {
	return t.repo.CountActiveDevices(ctx, accountID)
}

// FindDeviceByPubkey 实现 TxRepository。
func (t *fakeTxRepository) FindDeviceByPubkey(ctx context.Context, accountID, pubkey string) (*store.Device, error) {
	return t.repo.FindDeviceByPubkey(ctx, accountID, pubkey)
}

// RevokeDevice 实现 TxRepository。
func (t *fakeTxRepository) RevokeDevice(_ context.Context, accountID, deviceID string, now int64) error {
	t.repo.mu.Lock()
	defer t.repo.mu.Unlock()
	if device, ok := t.repo.devices[deviceKey(accountID, deviceID)]; ok && device.RevokedAt == nil {
		revokedAt := now
		device.RevokedAt = &revokedAt
	}
	return nil
}

// RevokeDeviceTokens 实现 TxRepository。
func (t *fakeTxRepository) RevokeDeviceTokens(_ context.Context, accountID, deviceID string, now int64) (int, error) {
	t.repo.mu.Lock()
	defer t.repo.mu.Unlock()
	count := 0
	for _, token := range t.repo.tokens {
		if token.AccountID == accountID && token.DeviceID == deviceID && token.RevokedAt == nil {
			revokedAt := now
			token.RevokedAt = &revokedAt
			count++
		}
	}
	return count, nil
}

// GetDevice 实现 TxRepository。
func (t *fakeTxRepository) GetDevice(ctx context.Context, accountID, deviceID string) (*store.Device, error) {
	return t.repo.GetDevice(ctx, accountID, deviceID)
}

// PurgeDevice 实现 TxRepository：删除已吊销设备行并清理其 token/role（外键级联的内存替身）。
func (t *fakeTxRepository) PurgeDevice(_ context.Context, accountID, deviceID string) (int, error) {
	t.repo.mu.Lock()
	defer t.repo.mu.Unlock()
	key := deviceKey(accountID, deviceID)
	device, ok := t.repo.devices[key]
	if !ok || device.RevokedAt == nil {
		return 0, nil
	}
	delete(t.repo.devices, key)
	for digest, token := range t.repo.tokens {
		if token.AccountID == accountID && token.DeviceID == deviceID {
			delete(t.repo.tokens, digest)
		}
	}
	delete(t.repo.roles, deviceID)
	return 1, nil
}

// DetachAgentsByDevice 实现 TxRepository（内存替身不持有 attachment 表）。
func (t *fakeTxRepository) DetachAgentsByDevice(context.Context, string, string, int64) (int, error) {
	return 0, nil
}

// UpdateAccountProfile 实现 TxRepository（内存替身）。
func (t *fakeTxRepository) UpdateAccountProfile(_ context.Context, accountID, nickname, avatar string) error {
	account, ok := t.repo.accounts[accountID]
	if !ok || account.DeletedAt != nil {
		return fmt.Errorf("fake: 活动账号不存在: %w", store.ErrNotFound)
	}
	account.Nickname = nickname
	account.Avatar = avatar
	return nil
}

// BumpRev 实现 TxRepository：自增内存 rev 并返回新值。
func (t *fakeTxRepository) BumpRev(_ context.Context, _ int64) (int64, error) {
	t.repo.mu.Lock()
	defer t.repo.mu.Unlock()
	t.repo.rev++
	return t.repo.rev, nil
}

// CountAccounts 实现 TxRepository。
func (t *fakeTxRepository) CountAccounts(ctx context.Context) (int, error) {
	return t.repo.CountAccounts(ctx)
}

// fakeEnv 是一组测试依赖：可控时钟 + 内存仓储 + 事件收集。
type fakeEnv struct {
	service *Service
	repo    *fakeRepository
	clock   *fakeClock
	events  []Event
}

// storeDevice 构造测试设备行（v0.4：指纹由公钥计算，角色由 device_roles 单独维护）。
func storeDevice(accountID, deviceID, pubkey string, createdAt int64) *store.Device {
	return &store.Device{
		ID:          deviceID,
		AccountID:   accountID,
		Pubkey:      pubkey,
		Fingerprint: fingerprintOfPubkey(pubkey),
		Name:        "测试设备",
		CreatedAt:   createdAt,
	}
}

// newFakeEnv 构造内存测试环境（默认 open 注册、不限账号数、10 台设备、默认限流）。
func newFakeEnv(t *testing.T, mutate func(*ServiceOptions)) *fakeEnv {
	t.Helper()
	clock := &fakeClock{ms: testClockMillis}
	repo := newFakeRepository()
	env := &fakeEnv{repo: repo, clock: clock}
	options := ServiceOptions{
		Repo: repo,
		Config: Config{
			RegistrationMode:     config.ModeOpen,
			MaxAccounts:          0,
			MaxDevicesPerAccount: 10,
			NonceTTL:             DefaultNonceTTL,
			PairingTTL:           DefaultPairingTTL,
			RateLimits:           DefaultRateLimits(),
		},
		Now:       clock.Now,
		Passwords: fakePasswordHasher{},
		Emit:      func(event Event) { env.events = append(env.events, event) },
	}
	if mutate != nil {
		mutate(&options)
	}
	service, err := NewService(options)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	t.Cleanup(func() { _ = service.Close() })
	env.service = service
	return env
}

// seedLoginAccount 预置一个可登录账号 + 已授权 app 角色的设备（password 用假哈希占位）。
func (env *fakeEnv) seedLoginAccount(accountID, nickname, deviceID, pubkey string) {
	now := env.clock.ms
	passwordHash := "$fake$" + TokenDigest("correct-horse-9")
	env.repo.seedAccount(&store.Account{
		ID:             accountID,
		Nickname:       nickname,
		PasswordHash:   &passwordHash,
		RecoveryPubkey: pointerOf(testRecoveryPubkeyBase64URL),
		CreatedAt:      now,
	})
	env.repo.seedDevice(storeDevice(accountID, deviceID, pubkey, now))
	env.repo.grantRole(deviceID, string(RoleApp))
}

// grantRole 给已预置设备追加角色（v0.4：同设备可同时持 app/harness；角色入登录 canonical）。
func (env *fakeEnv) grantRole(deviceID string, roles ...string) {
	env.repo.grantRole(deviceID, roles...)
}

// loginWithSeed 走 challenge→v4 签名（含 role）→login，返回登录结果。
func (env *fakeEnv) loginWithSeed(t *testing.T, accountID, deviceID string, seed []byte, role string) *LoginResult {
	t.Helper()
	roleValue, authErr := ParseRole(role)
	if authErr != nil {
		t.Fatalf("ParseRole(%q): %+v", role, authErr)
	}
	challenge, authErr := env.service.Challenge(context.Background(), ChallengeRequest{AccountID: accountID, DeviceID: deviceID}, "127.0.0.1")
	if authErr != nil {
		t.Fatalf("Challenge: %+v", authErr)
	}
	privateKey := ed25519PrivateKeyFromSeed(t, seed)
	signature := signLoginV4(privateKey, accountID, deviceID, roleValue, challenge.Nonce, challenge.At)
	result, authErr := env.service.Login(context.Background(), LoginRequest{
		AccountID: accountID,
		DeviceID:  deviceID,
		Nonce:     challenge.Nonce,
		At:        challenge.At,
		Signature: signature,
		Role:      role,
	}, "127.0.0.1")
	if authErr != nil {
		t.Fatalf("Login: %+v", authErr)
	}
	return result
}
