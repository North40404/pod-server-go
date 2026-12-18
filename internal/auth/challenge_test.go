package auth

// 本文件覆盖挑战 nonce 存储的生命周期：签发/一次性消费/重放/过期/at 不符/每对 3 个/
// 每 IP 上限/并发只成功一次/后台清扫（草案 §2.3、S1 §11「nonce」测试点）。

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// newTestChallengeStore 构造固定时钟的挑战存储（关闭后台清扫，测试显式驱动）。
func newTestChallengeStore(clock *fakeClock, mutate func(*ChallengeOptions)) *ChallengeStore {
	options := ChallengeOptions{
		TTL:             120 * time.Second,
		MaxPerPair:      DefaultChallengesPerPair,
		MaxPerIP:        DefaultChallengesPerIP,
		CleanupInterval: -1, // 关闭后台 goroutine，避免测试与时钟注入竞争
		Now:             clock.Now,
	}
	if mutate != nil {
		mutate(&options)
	}
	return NewChallengeStore(options)
}

// TestChallengeHappyPath 覆盖签发 → 消费成功、nonce/at 与响应字段一致。
func TestChallengeHappyPath(t *testing.T) {
	clock := &fakeClock{ms: 1_766_580_000_000}
	store := newTestChallengeStore(clock, nil)
	defer store.Close()

	challenge, err := store.Issue("acc0000000001", "d1", "127.0.0.1")
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if len(challenge.Nonce) != NonceLength {
		t.Fatalf("nonce 长度 %d，期望 %d", len(challenge.Nonce), NonceLength)
	}
	if challenge.At != clock.ms || challenge.ExpiresAt != clock.ms+120_000 {
		t.Fatalf("at/expiresAt 不符：at=%d expiresAt=%d", challenge.At, challenge.ExpiresAt)
	}

	consumed, err := store.Consume("acc0000000001", "d1", challenge.Nonce, challenge.At)
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}
	if consumed.Nonce != challenge.Nonce || consumed.At != challenge.At {
		t.Fatalf("消费结果与签发不一致")
	}
	if store.Len() != 0 {
		t.Fatalf("消费后应有 0 条未用 nonce，实际 %d", store.Len())
	}
}

// TestChallengeReplay 覆盖一次性：第二次提交同一 nonce → ErrChallengeExpired。
func TestChallengeReplay(t *testing.T) {
	clock := &fakeClock{ms: 1_766_580_000_000}
	store := newTestChallengeStore(clock, nil)
	defer store.Close()

	challenge, err := store.Issue("acc0000000001", "d1", "127.0.0.1")
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if _, err := store.Consume("acc0000000001", "d1", challenge.Nonce, challenge.At); err != nil {
		t.Fatalf("首次消费应成功: %v", err)
	}
	if _, err := store.Consume("acc0000000001", "d1", challenge.Nonce, challenge.At); !errors.Is(err, ErrChallengeExpired) {
		t.Fatalf("重放应返回 ErrChallengeExpired，实际 %v", err)
	}
}

// TestChallengeExpired 覆盖 TTL 过期（边界：now == expiresAt 即过期）。
func TestChallengeExpired(t *testing.T) {
	clock := &fakeClock{ms: 1_766_580_000_000}
	store := newTestChallengeStore(clock, nil)
	defer store.Close()

	challenge, err := store.Issue("acc0000000001", "d1", "127.0.0.1")
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	clock.Advance(120_000)
	if _, err := store.Consume("acc0000000001", "d1", challenge.Nonce, challenge.At); !errors.Is(err, ErrChallengeExpired) {
		t.Fatalf("过期应返回 ErrChallengeExpired，实际 %v", err)
	}
	if store.Len() != 0 {
		t.Fatalf("过期项也应被消费（一次性），剩余 %d", store.Len())
	}
}

// TestChallengeAtMismatch 覆盖请求 at 与存储不一致：失败且消费 nonce（客户端须重走挑战）。
func TestChallengeAtMismatch(t *testing.T) {
	clock := &fakeClock{ms: 1_766_580_000_000}
	store := newTestChallengeStore(clock, nil)
	defer store.Close()

	challenge, err := store.Issue("acc0000000001", "d1", "127.0.0.1")
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if _, err := store.Consume("acc0000000001", "d1", challenge.Nonce, challenge.At+1); !errors.Is(err, ErrChallengeExpired) {
		t.Fatalf("at 不符应返回 ErrChallengeExpired，实际 %v", err)
	}
	if _, err := store.Consume("acc0000000001", "d1", challenge.Nonce, challenge.At); !errors.Is(err, ErrChallengeExpired) {
		t.Fatalf("at 不符同样消费 nonce，第二次应 ErrChallengeExpired，实际 %v", err)
	}
}

// TestChallengeCrossDevice 覆盖跨 deviceId/accountId 复用：不命中、且不影响原记录。
func TestChallengeCrossDevice(t *testing.T) {
	clock := &fakeClock{ms: 1_766_580_000_000}
	store := newTestChallengeStore(clock, nil)
	defer store.Close()

	challenge, err := store.Issue("acc0000000001", "d1", "127.0.0.1")
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if _, err := store.Consume("acc0000000001", "d2", challenge.Nonce, challenge.At); !errors.Is(err, ErrChallengeExpired) {
		t.Fatalf("跨设备应 ErrChallengeExpired，实际 %v", err)
	}
	if _, err := store.Consume("acc0000000002", "d1", challenge.Nonce, challenge.At); !errors.Is(err, ErrChallengeExpired) {
		t.Fatalf("跨账号应 ErrChallengeExpired，实际 %v", err)
	}
	if _, err := store.Consume("acc0000000001", "d1", challenge.Nonce, challenge.At); err != nil {
		t.Fatalf("错误组合不应消费原记录，正确组合应成功: %v", err)
	}
}

// TestChallengePairLimit 覆盖同 (accountId, deviceId) 最多 3 个未用 nonce，新挑战挤掉最旧。
func TestChallengePairLimit(t *testing.T) {
	clock := &fakeClock{ms: 1_766_580_000_000}
	store := newTestChallengeStore(clock, nil)
	defer store.Close()

	issued := make([]Challenge, 0, 4)
	for index := 0; index < 4; index++ {
		challenge, err := store.Issue("acc0000000001", "d1", "127.0.0.1")
		if err != nil {
			t.Fatalf("Issue #%d: %v", index, err)
		}
		issued = append(issued, challenge)
	}
	if got := store.Pending("acc0000000001", "d1"); got != DefaultChallengesPerPair {
		t.Fatalf("未用 nonce 应为 %d，实际 %d", DefaultChallengesPerPair, got)
	}
	if _, err := store.Consume("acc0000000001", "d1", issued[0].Nonce, issued[0].At); !errors.Is(err, ErrChallengeExpired) {
		t.Fatalf("最旧 nonce 应被挤掉（ErrChallengeExpired），实际 %v", err)
	}
	for index := 1; index < 4; index++ {
		if _, err := store.Consume("acc0000000001", "d1", issued[index].Nonce, issued[index].At); err != nil {
			t.Fatalf("保留的 nonce #%d 应成功: %v", index, err)
		}
	}
}

// TestChallengeIPLimit 覆盖每 IP 未用 nonce 上限：超限拒绝，换 IP 通过。
func TestChallengeIPLimit(t *testing.T) {
	clock := &fakeClock{ms: 1_766_580_000_000}
	store := newTestChallengeStore(clock, func(options *ChallengeOptions) { options.MaxPerIP = 2 })
	defer store.Close()

	if _, err := store.Issue("acc0000000001", "d1", "10.0.0.1"); err != nil {
		t.Fatalf("Issue #1: %v", err)
	}
	if _, err := store.Issue("acc0000000002", "d1", "10.0.0.1"); err != nil {
		t.Fatalf("Issue #2: %v", err)
	}
	if _, err := store.Issue("acc0000000003", "d1", "10.0.0.1"); !errors.Is(err, ErrChallengeLimitReached) {
		t.Fatalf("IP 超限应 ErrChallengeLimitReached，实际 %v", err)
	}
	if _, err := store.Issue("acc0000000004", "d1", "10.0.0.2"); err != nil {
		t.Fatalf("换 IP 应成功: %v", err)
	}
}

// TestChallengeSweepExpired 覆盖清扫：过期项在下一次 Issue/后台清扫时被移除。
func TestChallengeSweepExpired(t *testing.T) {
	clock := &fakeClock{ms: 1_766_580_000_000}
	store := newTestChallengeStore(clock, func(options *ChallengeOptions) { options.TTL = time.Second })
	defer store.Close()

	if _, err := store.Issue("acc0000000001", "d1", "127.0.0.1"); err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if store.Len() != 1 {
		t.Fatalf("签发后应为 1，实际 %d", store.Len())
	}
	clock.Advance(2_000)
	if _, err := store.Issue("acc0000000002", "d1", "127.0.0.1"); err != nil {
		t.Fatalf("Issue #2: %v", err)
	}
	if store.Len() != 1 {
		t.Fatalf("过期项应被清扫，剩余应为 1，实际 %d", store.Len())
	}
}

// TestChallengeConcurrentConsume 覆盖并发重放只成功一次。
func TestChallengeConcurrentConsume(t *testing.T) {
	clock := &fakeClock{ms: 1_766_580_000_000}
	store := newTestChallengeStore(clock, nil)
	defer store.Close()

	challenge, err := store.Issue("acc0000000001", "d1", "127.0.0.1")
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	var successes int32
	var waitGroup sync.WaitGroup
	for index := 0; index < 16; index++ {
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			if _, err := store.Consume("acc0000000001", "d1", challenge.Nonce, challenge.At); err == nil {
				atomic.AddInt32(&successes, 1)
			}
		}()
	}
	waitGroup.Wait()
	if successes != 1 {
		t.Fatalf("并发消费应只有 1 次成功，实际 %d", successes)
	}
}

// TestChallengeCloseIdempotent 覆盖 Close 幂等（后台清扫 goroutine 正常退出）。
func TestChallengeCloseIdempotent(t *testing.T) {
	clock := &fakeClock{ms: 1_766_580_000_000}
	store := newTestChallengeStore(clock, func(options *ChallengeOptions) {
		options.CleanupInterval = DefaultChallengeCleanupInterval
	})
	store.Close()
	store.Close()
}
