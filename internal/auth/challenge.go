// 本文件实现在进程内存中的登录挑战（nonce）存储：签发、一次性消费、TTL 与容量上限、定期清扫。
//
// 契约（草案 §2.3、S4 §2.4；01 §6.3）：
//   - nonce = 32 字节 CSPRNG → base64url（无填充，43 字符）；
//   - 记录 {accountId, deviceId, nonce, at, expiresAt, used}；TTL 默认 120s（expiresAt = at + 120000）；
//   - 一次性：任意一次 /auth/login 提交（成功或失败）即消费；复用 → 401 challenge_expired；
//   - 并发：同 (accountId, deviceId) 最多 3 个未用 nonce，新挑战挤掉最旧；每 IP 未用 nonce ≤300；
//   - 清理：后台每 30s 清扫过期项；**不落库、重启即失效**（单进程前提，D3）。
//
// 反枚举（草案 §2.2）：/auth/challenge 对任意格式合法的 accountId/deviceId 组合恒返回 nonce，
// 本存储不查询账号/设备是否存在，也不保存任何身份信息之外的状态。
package auth

import (
	"crypto/rand"
	"errors"
	"io"
	"sync"
	"time"
)

// ChallengeStore 的内存默认参数（草案 §2.3 冻结值与 01 §6.3）。
const (
	// DefaultNonceTTL 是挑战 nonce 的默认有效期（120s）。
	DefaultNonceTTL = 120 * time.Second
	// DefaultChallengesPerPair 是同一 (accountId, deviceId) 的最大未用 nonce 数。
	DefaultChallengesPerPair = 3
	// DefaultChallengesPerIP 是单 IP 的最大未用 nonce 数（同时充当内存资源边界）。
	DefaultChallengesPerIP = 300
	// DefaultChallengeCleanupInterval 是后台清扫间隔（30s）。
	DefaultChallengeCleanupInterval = 30 * time.Second
)

// 挑战存储内部错误（服务层映射为协议错误，不直接对外）。
var (
	// ErrChallengeExpired 表示 nonce 未知/已用/已过期/at 不符（统一 401 challenge_expired）。
	ErrChallengeExpired = errors.New("auth: 登录挑战已失效")
	// ErrChallengeLimitReached 表示单 IP 未用 nonce 达到上限（映射 429 too_many_attempts）。
	ErrChallengeLimitReached = errors.New("auth: 挑战 nonce 未用数量超限")
)

// ChallengeOptions 配置内存挑战存储；零值使用默认参数。
type ChallengeOptions struct {
	// TTL 是 nonce 有效期，默认 120s。
	TTL time.Duration
	// MaxPerPair 是同 (accountId, deviceId) 未用 nonce 上限，默认 3（新挑战挤掉最旧）。
	MaxPerPair int
	// MaxPerIP 是单 IP 未用 nonce 上限，默认 300（超限拒绝新挑战）。
	MaxPerIP int
	// CleanupInterval 是后台清扫间隔，默认 30s；显式传负数表示关闭后台清扫（测试/关停）。
	CleanupInterval time.Duration
	// Now 是时钟注入点，默认 time.Now（测试固定时间用）。
	Now func() time.Time
	// Rand 是 CSPRNG 注入点，默认 crypto/rand.Reader（测试固定 nonce 用）。
	Rand io.Reader
}

// Challenge 是一条已签发的登录挑战（at/expiresAt 为 UTC 毫秒）。
type Challenge struct {
	// AccountID 是挑战声明的账号 ID。
	AccountID string
	// DeviceID 是挑战声明的设备 ID。
	DeviceID string
	// Nonce 是 base64url(无填充) 的 32 字节随机串。
	Nonce string
	// At 是签发时间（服务端毫秒），也是 canonical 中回显的 at。
	At int64
	// ExpiresAt 是过期时间（毫秒，= At + TTL）。
	ExpiresAt int64
	// ClientIP 是发起挑战的对端 IP（仅用于每 IP 上限计数）。
	ClientIP string
}

// challengeEntry 是挑战存储的内部记录。
type challengeEntry struct {
	challenge Challenge
	pairKey   string
}

// ChallengeStore 是并发安全的内存挑战存储；零值不可用，必须经 NewChallengeStore 构造。
type ChallengeStore struct {
	mu      sync.Mutex
	opts    ChallengeOptions
	byNonce map[string]*challengeEntry
	byPair  map[string][]string // pairKey → nonce 列表（按签发顺序，最旧在前）
	byIP    map[string]int      // clientIP → 未用 nonce 数

	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
}

// NewChallengeStore 构造挑战存储；CleanupInterval 非负时会启动后台清扫 goroutine，用 Close 停止。
func NewChallengeStore(opts ChallengeOptions) *ChallengeStore {
	opts = opts.withDefaults()
	store := &ChallengeStore{
		opts:    opts,
		byNonce: make(map[string]*challengeEntry),
		byPair:  make(map[string][]string),
		byIP:    make(map[string]int),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
	}
	if opts.CleanupInterval > 0 {
		go store.cleanupLoop()
	} else {
		close(store.done)
	}
	return store
}

// withDefaults 补齐零值参数（CleanupInterval 负数保留为「关闭清扫」）。
func (o ChallengeOptions) withDefaults() ChallengeOptions {
	if o.TTL <= 0 {
		o.TTL = DefaultNonceTTL
	}
	if o.MaxPerPair <= 0 {
		o.MaxPerPair = DefaultChallengesPerPair
	}
	if o.MaxPerIP <= 0 {
		o.MaxPerIP = DefaultChallengesPerIP
	}
	if o.CleanupInterval == 0 {
		o.CleanupInterval = DefaultChallengeCleanupInterval
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Rand == nil {
		o.Rand = rand.Reader
	}
	return o
}

// nowMillis 返回当前 UTC 毫秒。
func (s *ChallengeStore) nowMillis() int64 {
	return s.opts.Now().UnixMilli()
}

// Issue 签发一条挑战；同一 (accountId, deviceId) 超过上限时挤掉最旧，单 IP 超限返回 ErrChallengeLimitReached。
func (s *ChallengeStore) Issue(accountID, deviceID, clientIP string) (Challenge, error) {
	now := s.nowMillis()

	s.mu.Lock()
	defer s.mu.Unlock()

	s.sweepLocked(now)

	if clientIP != "" && s.byIP[clientIP] >= s.opts.MaxPerIP {
		return Challenge{}, ErrChallengeLimitReached
	}

	pairKey := challengePairKey(accountID, deviceID)
	nonce, err := s.newNonceLocked()
	if err != nil {
		return Challenge{}, err
	}

	entry := &challengeEntry{
		challenge: Challenge{
			AccountID: accountID,
			DeviceID:  deviceID,
			Nonce:     nonce,
			At:        now,
			ExpiresAt: now + s.opts.TTL.Milliseconds(),
			ClientIP:  clientIP,
		},
		pairKey: pairKey,
	}
	s.byNonce[nonce] = entry
	s.byPair[pairKey] = append(s.byPair[pairKey], nonce)
	if clientIP != "" {
		s.byIP[clientIP]++
	}

	// 同 (accountId, deviceId) 最多保留 MaxPerPair 个未用 nonce：新挑战挤掉最旧（草案 §2.3）。
	for len(s.byPair[pairKey]) > s.opts.MaxPerPair {
		oldest := s.byPair[pairKey][0]
		s.byPair[pairKey] = s.byPair[pairKey][1:]
		if stale, ok := s.byNonce[oldest]; ok {
			s.removeEntryLocked(stale)
		}
	}
	return entry.challenge, nil
}

// Consume 校验并消费一条挑战；成功或失败都会消费命中的记录（一次性，草案 §2.3）。
//
// 返回 ErrChallengeExpired 覆盖：nonce 未知/已用/已过期/请求 at 与存储 at 不符/accountId-deviceId 不匹配。
// 注意：accountId/deviceId 不匹配时不删除记录（nonce 是 32 字节秘密，乱猜不应影响真实挑战）。
func (s *ChallengeStore) Consume(accountID, deviceID, nonce string, at int64) (Challenge, error) {
	now := s.nowMillis()

	s.mu.Lock()
	defer s.mu.Unlock()

	entry, ok := s.byNonce[nonce]
	if !ok {
		return Challenge{}, ErrChallengeExpired
	}
	if entry.challenge.AccountID != accountID || entry.challenge.DeviceID != deviceID {
		return Challenge{}, ErrChallengeExpired
	}
	// 命中即消费（无论后续 at/过期判定是否通过）。
	s.removeEntryLocked(entry)

	if now >= entry.challenge.ExpiresAt || entry.challenge.At != at {
		return Challenge{}, ErrChallengeExpired
	}
	return entry.challenge, nil
}

// Pending 返回指定 (accountId, deviceId) 当前未用 nonce 数（测试/指标用）。
func (s *ChallengeStore) Pending(accountID, deviceID string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.byPair[challengePairKey(accountID, deviceID)])
}

// Seed 直接注入一条挑战记录。**仅供契约 fixtures 的测试钩子**（mocks.challenge 固定 nonce/at）
// 与单测使用；生产登录流程只能经 Issue 生成 nonce，不得调用本方法。
func (s *ChallengeStore) Seed(challenge Challenge) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.sweepLocked(s.nowMillis())
	if existing, ok := s.byNonce[challenge.Nonce]; ok {
		s.removeEntryLocked(existing)
	}
	pairKey := challengePairKey(challenge.AccountID, challenge.DeviceID)
	s.byNonce[challenge.Nonce] = &challengeEntry{challenge: challenge, pairKey: pairKey}
	s.byPair[pairKey] = append(s.byPair[pairKey], challenge.Nonce)
	if challenge.ClientIP != "" {
		s.byIP[challenge.ClientIP]++
	}
	for len(s.byPair[pairKey]) > s.opts.MaxPerPair {
		oldest := s.byPair[pairKey][0]
		s.byPair[pairKey] = s.byPair[pairKey][1:]
		if stale, ok := s.byNonce[oldest]; ok {
			s.removeEntryLocked(stale)
		}
	}
}

// PendingForIP 返回指定 IP 当前未用 nonce 数（测试/指标用）。
func (s *ChallengeStore) PendingForIP(clientIP string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.byIP[clientIP]
}

// Len 返回当前未用挑战总数（测试/指标用）。
func (s *ChallengeStore) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.byNonce)
}

// Close 停止后台清扫；可重复调用。
func (s *ChallengeStore) Close() {
	s.closeOnce.Do(func() {
		close(s.stop)
		<-s.done
	})
}

// cleanupLoop 每 CleanupInterval 清扫一次过期项，直到 Close。
func (s *ChallengeStore) cleanupLoop() {
	defer close(s.done)
	ticker := time.NewTicker(s.opts.CleanupInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-ticker.C:
			s.mu.Lock()
			s.sweepLocked(s.nowMillis())
			s.mu.Unlock()
		}
	}
}

// sweepLocked 移除全部过期项（调用方需持锁）。
func (s *ChallengeStore) sweepLocked(now int64) {
	for _, entry := range s.byNonce {
		if now >= entry.challenge.ExpiresAt {
			s.removeEntryLocked(entry)
		}
	}
}

// removeEntryLocked 从三个索引中移除一条记录（调用方需持锁）。
func (s *ChallengeStore) removeEntryLocked(entry *challengeEntry) {
	if _, ok := s.byNonce[entry.challenge.Nonce]; !ok {
		return
	}
	delete(s.byNonce, entry.challenge.Nonce)

	if list := s.byPair[entry.pairKey]; len(list) > 0 {
		filtered := list[:0]
		for _, nonce := range list {
			if nonce != entry.challenge.Nonce {
				filtered = append(filtered, nonce)
			}
		}
		if len(filtered) == 0 {
			delete(s.byPair, entry.pairKey)
		} else {
			s.byPair[entry.pairKey] = filtered
		}
	}

	if entry.challenge.ClientIP != "" {
		if s.byIP[entry.challenge.ClientIP] <= 1 {
			delete(s.byIP, entry.challenge.ClientIP)
		} else {
			s.byIP[entry.challenge.ClientIP]--
		}
	}
}

// newNonceLocked 生成不重复的 base64url(无填充) 32 字节 nonce（调用方需持锁）。
func (s *ChallengeStore) newNonceLocked() (string, error) {
	buffer := make([]byte, SecretBytes)
	for attempt := 0; attempt < 8; attempt++ {
		if _, err := io.ReadFull(s.opts.Rand, buffer); err != nil {
			return "", wrapError(CodeInternal, messageInternal, err)
		}
		nonce := EncodeBase64URL(buffer)
		if _, exists := s.byNonce[nonce]; !exists {
			return nonce, nil
		}
	}
	return "", newError(CodeInternal, messageInternal)
}

// challengePairKey 构造 (accountId, deviceId) 组合键。
func challengePairKey(accountID, deviceID string) string {
	return accountID + "\x00" + deviceID
}
