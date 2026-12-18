// 本文件实现认证域的进程内限流器与端点阈值（S4 §4.1/§4.2；草案 §2.5）。
//
// 设计取舍：
//   - 单进程、内存滑动窗口，不引入第三方限流库（S1 §3.4 依赖预算）；重启清零（D3 单实例前提）；
//   - 键空间有硬上限（默认 10 万键），超限按「任意最旧键」淘汰，避免被随机 key 打爆内存；
//   - 每个键最多保留 limit 个命中时间戳，滑动窗口精确；拒绝时返回 retryAfter（→ details.retryAfterMs）；
//   - 失败计数只在内存、只限流不锁定（S4 §4.1：避免自托管业主自锁）。
package auth

import (
	"sync"
	"time"
)

// DefaultLimiterMaxKeys 是限流键空间上限（S4 §4.1：LRU 上限 10 万键）。
const DefaultLimiterMaxKeys = 100_000

// Limiter 是并发安全的进程内滑动窗口限流器。
type Limiter struct {
	mu      sync.Mutex
	now     func() time.Time
	buckets map[string]*limitBucket
	maxKeys int
}

// limitBucket 是单个限流键的滑动窗口。
type limitBucket struct {
	hits []int64 // 窗口内命中时间（UTC 毫秒，最旧在前）
}

// NewLimiter 构造限流器；now 为 nil 时使用 time.Now。
func NewLimiter(now func() time.Time) *Limiter {
	if now == nil {
		now = time.Now
	}
	return &Limiter{
		now:     now,
		buckets: make(map[string]*limitBucket),
		maxKeys: DefaultLimiterMaxKeys,
	}
}

// Allow 记录一次命中并判定是否放行。
//
//	limit <= 0  → 不限制（恒放行）；
//	放行        → (true, 0)
//	超限        → (false, retryAfter)，retryAfter 为最早命中滑出窗口的剩余时间（最小 1ms）
func (l *Limiter) Allow(key string, limit int, window time.Duration) (bool, time.Duration) {
	if limit <= 0 || window <= 0 {
		return true, 0
	}
	nowMs := l.now().UnixMilli()
	windowMs := window.Milliseconds()

	l.mu.Lock()
	defer l.mu.Unlock()

	bucket, ok := l.buckets[key]
	if !ok {
		l.evictIfFullLocked()
		bucket = &limitBucket{}
		l.buckets[key] = bucket
	}

	// 滑动窗口：丢弃窗口外的历史命中。
	cutoff := nowMs - windowMs
	kept := bucket.hits[:0]
	for _, hit := range bucket.hits {
		if hit > cutoff {
			kept = append(kept, hit)
		}
	}
	bucket.hits = kept

	if len(bucket.hits) >= limit {
		retryAfterMs := bucket.hits[0] + windowMs - nowMs
		if retryAfterMs < 1 {
			retryAfterMs = 1
		}
		return false, time.Duration(retryAfterMs) * time.Millisecond
	}

	bucket.hits = append(bucket.hits, nowMs)
	return true, 0
}

// Clear 清零一个限流键（登录成功时清账号失败计数，草案 §2.5）。
func (l *Limiter) Clear(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.buckets, key)
}

// Peek 只读判定一个限流键当前是否已超限（不记录本次命中），供「组合桶」判定使用：
// v0.3 §3.6 要求 challenge/login 只有「账号+设备维度」与「IP 维度」都超限时才拒绝，
// IP 桶的命中已由 handler 在解析 body 前记录，这里只读其状态。
func (l *Limiter) Peek(key string, limit int, window time.Duration) (bool, time.Duration) {
	if limit <= 0 || window <= 0 {
		return true, 0
	}
	nowMs := l.now().UnixMilli()
	windowMs := window.Milliseconds()

	l.mu.Lock()
	defer l.mu.Unlock()

	bucket, ok := l.buckets[key]
	if !ok {
		return true, 0
	}
	// 滑出窗口的历史命中视为已清除。
	cutoff := nowMs - windowMs
	kept := bucket.hits[:0]
	for _, hit := range bucket.hits {
		if hit > cutoff {
			kept = append(kept, hit)
		}
	}
	bucket.hits = kept
	if len(bucket.hits) < limit {
		return true, 0
	}
	retryAfterMs := bucket.hits[0] + windowMs - nowMs
	if retryAfterMs < 1 {
		retryAfterMs = 1
	}
	return false, time.Duration(retryAfterMs) * time.Millisecond
}

// Reset 清空全部计数（测试/运维用）。
func (l *Limiter) Reset() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.buckets = make(map[string]*limitBucket)
}

// Len 返回当前限流键数（测试/指标用）。
func (l *Limiter) Len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.buckets)
}

// evictIfFullLocked 在键空间满时淘汰一个任意键（map 迭代顺序近似随机，足以做内存兜底）。
func (l *Limiter) evictIfFullLocked() {
	if l.maxKeys <= 0 || len(l.buckets) < l.maxKeys {
		return
	}
	for key := range l.buckets {
		delete(l.buckets, key)
		return
	}
}

// RateLimits 是认证端点限流阈值（S4 §4.2 冻结默认值；外部可按部署配置覆盖）。
//
// 认证类超限统一 429 too_many_attempts（草案 §2.5）；窗口来自服务端时钟，与客户端时钟无关。
type RateLimits struct {
	// RegisterIP 是注册的 IP 维度（默认 5 次/日）。
	RegisterIP int
	// RegisterIPWindow 是注册 IP 维度窗口（默认 24h）。
	RegisterIPWindow time.Duration
	// RegisterGlobal 是全站注册维度（默认 50 次/小时，防批量建号）。
	RegisterGlobal int
	// RegisterGlobalWindow 是全站注册窗口（默认 1h）。
	RegisterGlobalWindow time.Duration

	// ChallengeIP 是 /auth/challenge 的 IP 维度（默认 30 次/分）。
	ChallengeIP int
	// ChallengeIPWindow 是 /auth/challenge IP 窗口（默认 1min）。
	ChallengeIPWindow time.Duration
	// ChallengeAccount 是 /auth/challenge 的账号维度（默认 20 次/分）。
	ChallengeAccount int
	// ChallengeAccountWindow 是 /auth/challenge 账号窗口（默认 1min）。
	ChallengeAccountWindow time.Duration

	// LoginIP 是 /auth/login 的 IP 维度（默认 10 次/分）。
	LoginIP int
	// LoginIPWindow 是 /auth/login IP 窗口（默认 1min）。
	LoginIPWindow time.Duration
	// LoginAccount 是 /auth/login 的账号维度（默认 10 次/15 分，成功清零）。
	LoginAccount int
	// LoginAccountWindow 是 /auth/login 账号窗口（默认 15min）。
	LoginAccountWindow time.Duration
	// LoginDevice 是 /auth/login 的设备维度（默认 30 次/小时）。
	LoginDevice int
	// LoginDeviceWindow 是 /auth/login 设备窗口（默认 1h）。
	LoginDeviceWindow time.Duration

	// PairingCreate 是 /auth/pairings 的账号维度（默认 5 次/小时）。
	PairingCreate int
	// PairingCreateWindow 是配对码创建窗口（默认 1h）。
	PairingCreateWindow time.Duration
	// PairingRedeemIP 是 /auth/devices 兑换的 IP 维度（默认 10 次/分）。
	PairingRedeemIP int
	// PairingRedeemIPWindow 是配对码兑换窗口（默认 1min）。
	PairingRedeemIPWindow time.Duration

	// RecoverIP 是 /auth/recover 的 IP 维度（默认 10 次/小时；先于任何凭证校验阻断）。
	RecoverIP int
	// RecoverIPWindow 是找回 IP 窗口（默认 1h）。
	RecoverIPWindow time.Duration
	// RecoverGlobal 是全站找回维度（默认 200 次/小时，防全局爆破）。
	RecoverGlobal int
	// RecoverGlobalWindow 是全站找回窗口（默认 1h）。
	RecoverGlobalWindow time.Duration
	// RecoverAccount 是找回的账号维度失败计数（默认 20 次/小时；**只统计不阻断**，
	// 避免公开 accountId 被定向锁死，账号系统 v0.3 §3.6）。
	RecoverAccount int
	// RecoverAccountWindow 是找回账号失败计数窗口（默认 1h）。
	RecoverAccountWindow time.Duration

	// DeviceRequestCreateIP 是 POST /auth/device-requests 每 IP 的短窗口（默认 10 次/分钟）。
	DeviceRequestCreateIP       int
	DeviceRequestCreateIPWindow time.Duration
	// DeviceRequestCreateIPHour 是同端点每 IP 的小时桶（默认 30 次/小时，防跨分钟持续刷）。
	DeviceRequestCreateIPHour       int
	DeviceRequestCreateIPHourWindow time.Duration
	// DeviceRequestCreateGlobal 是同端点的全站桶（默认 300 次/小时）。
	DeviceRequestCreateGlobal       int
	DeviceRequestCreateGlobalWindow time.Duration
	// DeviceRequestCreateHarnessIP 是纯 harness 创建（无密码）的每 IP 更严桶（默认 3 次/小时）。
	DeviceRequestCreateHarnessIP       int
	DeviceRequestCreateHarnessIPWindow time.Duration
	// DeviceRequestAccountFailure 是错误密码失败的账号维度计数（默认 20 次/小时）。
	// **只统计/告警，不作为拒绝门槛**：公开 accountId 不能让攻击者锁死主人的正确申请。
	DeviceRequestAccountFailure       int
	DeviceRequestAccountFailureWindow time.Duration
	// DeviceRequestPoll 是 GET /auth/device-requests/{requestId} 每个 request 的额度
	//（默认 60 次/分钟；Android 固定 2s 轮询约 30 次/分钟，留 2 倍余量）。
	DeviceRequestPoll       int
	DeviceRequestPollWindow time.Duration
	// DeviceRequestTrusted 是已认证 app 设备的 pending 列表/批准/拒绝共享额度（默认 60 次/分钟）。
	DeviceRequestTrusted       int
	DeviceRequestTrustedWindow time.Duration
}

// DefaultRateLimits 返回 S4 §4.2 的冻结默认阈值 + 账号系统 v0.3 §3.6 的找回阈值。
func DefaultRateLimits() RateLimits {
	return RateLimits{
		RegisterIP:                         5,
		RegisterIPWindow:                   24 * time.Hour,
		RegisterGlobal:                     50,
		RegisterGlobalWindow:               time.Hour,
		ChallengeIP:                        30,
		ChallengeIPWindow:                  time.Minute,
		ChallengeAccount:                   20,
		ChallengeAccountWindow:             time.Minute,
		LoginIP:                            10,
		LoginIPWindow:                      time.Minute,
		LoginAccount:                       10,
		LoginAccountWindow:                 15 * time.Minute,
		LoginDevice:                        30,
		LoginDeviceWindow:                  time.Hour,
		PairingCreate:                      5,
		PairingCreateWindow:                time.Hour,
		PairingRedeemIP:                    10,
		PairingRedeemIPWindow:              time.Minute,
		RecoverIP:                          10,
		RecoverIPWindow:                    time.Hour,
		RecoverGlobal:                      200,
		RecoverGlobalWindow:                time.Hour,
		RecoverAccount:                     20,
		RecoverAccountWindow:               time.Hour,
		DeviceRequestCreateIP:              10,
		DeviceRequestCreateIPWindow:        time.Minute,
		DeviceRequestCreateIPHour:          30,
		DeviceRequestCreateIPHourWindow:    time.Hour,
		DeviceRequestCreateGlobal:          300,
		DeviceRequestCreateGlobalWindow:    time.Hour,
		DeviceRequestCreateHarnessIP:       3,
		DeviceRequestCreateHarnessIPWindow: time.Hour,
		DeviceRequestAccountFailure:        20,
		DeviceRequestAccountFailureWindow:  time.Hour,
		DeviceRequestPoll:                  60,
		DeviceRequestPollWindow:            time.Minute,
		DeviceRequestTrusted:               60,
		DeviceRequestTrustedWindow:         time.Minute,
	}
}

// withDefaults 补齐限流阈值零值（NewService 装配时调用）。
func (limits RateLimits) withDefaults() RateLimits {
	defaults := DefaultRateLimits()
	if limits.RegisterIP <= 0 {
		limits.RegisterIP = defaults.RegisterIP
	}
	if limits.RegisterIPWindow <= 0 {
		limits.RegisterIPWindow = defaults.RegisterIPWindow
	}
	if limits.RegisterGlobal <= 0 {
		limits.RegisterGlobal = defaults.RegisterGlobal
	}
	if limits.RegisterGlobalWindow <= 0 {
		limits.RegisterGlobalWindow = defaults.RegisterGlobalWindow
	}
	if limits.ChallengeIP <= 0 {
		limits.ChallengeIP = defaults.ChallengeIP
	}
	if limits.ChallengeIPWindow <= 0 {
		limits.ChallengeIPWindow = defaults.ChallengeIPWindow
	}
	if limits.ChallengeAccount <= 0 {
		limits.ChallengeAccount = defaults.ChallengeAccount
	}
	if limits.ChallengeAccountWindow <= 0 {
		limits.ChallengeAccountWindow = defaults.ChallengeAccountWindow
	}
	if limits.LoginIP <= 0 {
		limits.LoginIP = defaults.LoginIP
	}
	if limits.LoginIPWindow <= 0 {
		limits.LoginIPWindow = defaults.LoginIPWindow
	}
	if limits.LoginAccount <= 0 {
		limits.LoginAccount = defaults.LoginAccount
	}
	if limits.LoginAccountWindow <= 0 {
		limits.LoginAccountWindow = defaults.LoginAccountWindow
	}
	if limits.LoginDevice <= 0 {
		limits.LoginDevice = defaults.LoginDevice
	}
	if limits.LoginDeviceWindow <= 0 {
		limits.LoginDeviceWindow = defaults.LoginDeviceWindow
	}
	if limits.PairingCreate <= 0 {
		limits.PairingCreate = defaults.PairingCreate
	}
	if limits.PairingCreateWindow <= 0 {
		limits.PairingCreateWindow = defaults.PairingCreateWindow
	}
	if limits.PairingRedeemIP <= 0 {
		limits.PairingRedeemIP = defaults.PairingRedeemIP
	}
	if limits.PairingRedeemIPWindow <= 0 {
		limits.PairingRedeemIPWindow = defaults.PairingRedeemIPWindow
	}
	if limits.RecoverIP <= 0 {
		limits.RecoverIP = defaults.RecoverIP
	}
	if limits.RecoverIPWindow <= 0 {
		limits.RecoverIPWindow = defaults.RecoverIPWindow
	}
	if limits.RecoverGlobal <= 0 {
		limits.RecoverGlobal = defaults.RecoverGlobal
	}
	if limits.RecoverGlobalWindow <= 0 {
		limits.RecoverGlobalWindow = defaults.RecoverGlobalWindow
	}
	if limits.RecoverAccount <= 0 {
		limits.RecoverAccount = defaults.RecoverAccount
	}
	if limits.RecoverAccountWindow <= 0 {
		limits.RecoverAccountWindow = defaults.RecoverAccountWindow
	}
	if limits.DeviceRequestCreateIP <= 0 {
		limits.DeviceRequestCreateIP = defaults.DeviceRequestCreateIP
	}
	if limits.DeviceRequestCreateIPWindow <= 0 {
		limits.DeviceRequestCreateIPWindow = defaults.DeviceRequestCreateIPWindow
	}
	if limits.DeviceRequestCreateIPHour <= 0 {
		limits.DeviceRequestCreateIPHour = defaults.DeviceRequestCreateIPHour
	}
	if limits.DeviceRequestCreateIPHourWindow <= 0 {
		limits.DeviceRequestCreateIPHourWindow = defaults.DeviceRequestCreateIPHourWindow
	}
	if limits.DeviceRequestCreateGlobal <= 0 {
		limits.DeviceRequestCreateGlobal = defaults.DeviceRequestCreateGlobal
	}
	if limits.DeviceRequestCreateGlobalWindow <= 0 {
		limits.DeviceRequestCreateGlobalWindow = defaults.DeviceRequestCreateGlobalWindow
	}
	if limits.DeviceRequestCreateHarnessIP <= 0 {
		limits.DeviceRequestCreateHarnessIP = defaults.DeviceRequestCreateHarnessIP
	}
	if limits.DeviceRequestCreateHarnessIPWindow <= 0 {
		limits.DeviceRequestCreateHarnessIPWindow = defaults.DeviceRequestCreateHarnessIPWindow
	}
	if limits.DeviceRequestAccountFailure <= 0 {
		limits.DeviceRequestAccountFailure = defaults.DeviceRequestAccountFailure
	}
	if limits.DeviceRequestAccountFailureWindow <= 0 {
		limits.DeviceRequestAccountFailureWindow = defaults.DeviceRequestAccountFailureWindow
	}
	if limits.DeviceRequestPoll <= 0 {
		limits.DeviceRequestPoll = defaults.DeviceRequestPoll
	}
	if limits.DeviceRequestPollWindow <= 0 {
		limits.DeviceRequestPollWindow = defaults.DeviceRequestPollWindow
	}
	if limits.DeviceRequestTrusted <= 0 {
		limits.DeviceRequestTrusted = defaults.DeviceRequestTrusted
	}
	if limits.DeviceRequestTrustedWindow <= 0 {
		limits.DeviceRequestTrustedWindow = defaults.DeviceRequestTrustedWindow
	}
	return limits
}

// 限流键前缀（维度 = 端点 + 维度名；S4 §4.1 的 scope+key 形式）。
const (
	limiterKeyRegisterIP                   = "auth.register.ip:"
	limiterKeyRegisterGlobal               = "auth.register.global"
	limiterKeyChallengeIP                  = "auth.challenge.ip:"
	limiterKeyChallengeAcc                 = "auth.challenge.account:"
	limiterKeyLoginIP                      = "auth.login.ip:"
	limiterKeyLoginAccount                 = "auth.login.account:"
	limiterKeyLoginDevice                  = "auth.login.device:"
	limiterKeyPairingCreate                = "auth.pairing.create.account:"
	limiterKeyPairingRedeemIP              = "auth.pairing.redeem.ip:"
	limiterKeyRecoverIP                    = "auth.recover.ip:"
	limiterKeyRecoverGlobal                = "auth.recover.global"
	limiterKeyRecoverAccount               = "auth.recover.account:"
	limiterKeyDeviceRequestCreateIP        = "auth.device-request.create.ip:"
	limiterKeyDeviceRequestCreateIPHour    = "auth.device-request.create.ip-hour:"
	limiterKeyDeviceRequestCreateGlobal    = "auth.device-request.create.global"
	limiterKeyDeviceRequestCreateHarnessIP = "auth.device-request.create.harness-ip:"
	limiterKeyDeviceRequestAccountFailure  = "auth.device-request.account-failure:"
	limiterKeyDeviceRequestPoll            = "auth.device-request.poll:"
	limiterKeyDeviceRequestTrusted         = "auth.device-request.trusted:"
)
