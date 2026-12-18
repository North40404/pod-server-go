package auth

// 本文件覆盖内存限流器的滑动窗口/清零/键空间上限（S4 §4.1/§4.2）。

import (
	"testing"
	"time"
)

// TestLimiterSlidingWindow 覆盖 N 次放行、N+1 拒绝、retryAfter 有值、窗口滑过后恢复。
func TestLimiterSlidingWindow(t *testing.T) {
	clock := &fakeClock{ms: 1_766_580_000_000}
	limiter := NewLimiter(clock.Now)

	for index := 0; index < 3; index++ {
		allowed, retryAfter := limiter.Allow("k", 3, time.Minute)
		if !allowed || retryAfter != 0 {
			t.Fatalf("第 %d 次应放行，实际 allowed=%v retryAfter=%v", index+1, allowed, retryAfter)
		}
	}
	allowed, retryAfter := limiter.Allow("k", 3, time.Minute)
	if allowed {
		t.Fatal("第 4 次应拒绝")
	}
	if retryAfter <= 0 || retryAfter > time.Minute {
		t.Fatalf("retryAfter 应在 (0, window]，实际 %v", retryAfter)
	}

	// 窗口滑过：最早的命中移出窗口后恢复放行。
	clock.Advance(time.Minute.Milliseconds() + 1)
	if allowed, _ := limiter.Allow("k", 3, time.Minute); !allowed {
		t.Fatal("窗口滑过后应放行")
	}
}

// TestLimiterClearAndUnlimited 覆盖成功清零与 limit<=0 不限制。
func TestLimiterClearAndUnlimited(t *testing.T) {
	clock := &fakeClock{ms: 1_766_580_000_000}
	limiter := NewLimiter(clock.Now)

	if allowed, _ := limiter.Allow("k", 1, time.Minute); !allowed {
		t.Fatal("首次应放行")
	}
	if allowed, _ := limiter.Allow("k", 1, time.Minute); allowed {
		t.Fatal("第二次应拒绝")
	}
	limiter.Clear("k")
	if allowed, _ := limiter.Allow("k", 1, time.Minute); !allowed {
		t.Fatal("清零后应放行")
	}
	for index := 0; index < 100; index++ {
		if allowed, _ := limiter.Allow("unlimited", 0, time.Minute); !allowed {
			t.Fatal("limit<=0 应恒放行")
		}
	}
	limiter.Reset()
	if limiter.Len() != 0 {
		t.Fatalf("Reset 后应为空，实际 %d", limiter.Len())
	}
}

// TestLimiterKeySpaceBound 覆盖键空间硬上限（防随机 key 内存放大）。
func TestLimiterKeySpaceBound(t *testing.T) {
	clock := &fakeClock{ms: 1_766_580_000_000}
	limiter := NewLimiter(clock.Now)
	limiter.maxKeys = 2
	for _, key := range []string{"a", "b", "c", "d"} {
		limiter.Allow(key, 1, time.Minute)
	}
	if limiter.Len() > 2 {
		t.Fatalf("键空间应 ≤2，实际 %d", limiter.Len())
	}
}
