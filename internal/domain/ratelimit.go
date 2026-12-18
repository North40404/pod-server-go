package domain

import (
	"sync"
	"time"
)

// 本文件是进程内发送/typing 限流（草案 §4.7；部署常量可配置，不落库、重启清零）。
// 阈值默认：每账号 30 条/10s、每设备 15 条/10s（两维取先超限者）、typing ≥2s/设备/会话。
// 限流在参数/权限校验之前（S3 §12.3：先于 body 解析与验签的教训），超限 429 rate_limited
// 且不写库、不分配 seq、不推送；与 typing 限流、SSE 连接上限相互独立。

// RateLimits 是限流阈值（零值字段回落到 DefaultRateLimits）。
type RateLimits struct {
	// AccountSends 是每个账号在 Window 内允许的发送条数。
	AccountSends int
	// DeviceSends 是每台设备在 Window 内允许的发送条数。
	DeviceSends int
	// Window 是发送计数窗口。
	Window time.Duration
	// TypingInterval 是同一设备同一会话的最小 typing 间隔。
	TypingInterval time.Duration
}

// DefaultRateLimits 返回草案 §4.7 的默认值。
func DefaultRateLimits() RateLimits {
	return RateLimits{
		AccountSends:   30,
		DeviceSends:    15,
		Window:         10 * time.Second,
		TypingInterval: 2 * time.Second,
	}
}

// RateLimiter 是并发安全的滑动窗口计数器（单实例约束，S1-C3）。
type RateLimiter struct {
	mu       sync.Mutex
	now      Clock
	limits   RateLimits
	accounts map[string][]int64 // accountID → 发送时间戳（升序）
	devices  map[string][]int64 // deviceID → 发送时间戳（升序）
	typing   map[string]int64   // deviceID+"\x00"+conversationID → 最近一次 typing 时间
}

// NewRateLimiter 构造限流器；now 为 nil 时用 time.Now，limits 零值字段用默认值补齐。
func NewRateLimiter(now Clock, limits RateLimits) *RateLimiter {
	defaults := DefaultRateLimits()
	if limits.AccountSends <= 0 {
		limits.AccountSends = defaults.AccountSends
	}
	if limits.DeviceSends <= 0 {
		limits.DeviceSends = defaults.DeviceSends
	}
	if limits.Window <= 0 {
		limits.Window = defaults.Window
	}
	if limits.TypingInterval <= 0 {
		limits.TypingInterval = defaults.TypingInterval
	}
	return &RateLimiter{
		now:      now,
		limits:   limits,
		accounts: make(map[string][]int64),
		devices:  make(map[string][]int64),
		typing:   make(map[string]int64),
	}
}

// AllowSend 尝试为一次发送记账；被任一维度拒绝时返回建议重试等待时间（>0）。
// accountID/deviceID 为空时跳过该维度（正常请求两者必有；防御性处理）。
func (l *RateLimiter) AllowSend(accountID, deviceID string) (time.Duration, bool) {
	if l == nil {
		return 0, true
	}
	now := l.now.NowMillis()
	windowMS := l.limits.Window.Milliseconds()
	cutoff := now - windowMS

	l.mu.Lock()
	defer l.mu.Unlock()

	accountSamples := pruneSamples(l.accounts[accountID], cutoff)
	deviceSamples := pruneSamples(l.devices[deviceID], cutoff)
	if len(accountSamples) == 0 {
		delete(l.accounts, accountID)
	}
	if len(deviceSamples) == 0 {
		delete(l.devices, deviceID)
	}

	var retryMS int64
	allowed := true
	if accountID != "" && len(accountSamples) >= l.limits.AccountSends {
		allowed = false
		retryMS = maxInt64(retryMS, windowMS-(now-accountSamples[0]))
	}
	if deviceID != "" && len(deviceSamples) >= l.limits.DeviceSends {
		allowed = false
		retryMS = maxInt64(retryMS, windowMS-(now-deviceSamples[0]))
	}
	if !allowed {
		if retryMS <= 0 {
			retryMS = 1
		}
		return time.Duration(retryMS) * time.Millisecond, false
	}

	if accountID != "" {
		l.accounts[accountID] = append(accountSamples, now)
	}
	if deviceID != "" {
		l.devices[deviceID] = append(deviceSamples, now)
	}
	return 0, true
}

// AllowTyping 检查同设备同会话的 typing 最小间隔；允许时记账并返回 true。
func (l *RateLimiter) AllowTyping(deviceID, conversationID string) (time.Duration, bool) {
	if l == nil {
		return 0, true
	}
	now := l.now.NowMillis()
	intervalMS := l.limits.TypingInterval.Milliseconds()
	key := deviceID + "\x00" + conversationID

	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.typing) > 4096 {
		// 防无界增长：清掉已过间隔的短状态（typing 本就只有秒级意义）。
		for cursorKey, last := range l.typing {
			if now-last >= intervalMS {
				delete(l.typing, cursorKey)
			}
		}
	}
	if last, exists := l.typing[key]; exists {
		if wait := last + intervalMS - now; wait > 0 {
			return time.Duration(wait) * time.Millisecond, false
		}
	}
	l.typing[key] = now
	return 0, true
}

// pruneSamples 丢弃窗口外的旧时间戳（samples 按时间升序）。
func pruneSamples(samples []int64, cutoff int64) []int64 {
	index := 0
	for index < len(samples) && samples[index] <= cutoff {
		index++
	}
	if index == 0 {
		return samples
	}
	return samples[index:]
}

// maxInt64 返回较大值。
func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
