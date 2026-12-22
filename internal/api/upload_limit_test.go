package api

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// uploadTestAssertRateLimited 断言 429 rate_limited、details.retryAfterMs/scope/reason 与 Retry-After 头。
func uploadTestAssertRateLimited(t *testing.T, rec *httptest.ResponseRecorder, wantReason string) map[string]any {
	t.Helper()
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("应 429 rate_limited，实际 %d: %s", rec.Code, rec.Body.String())
	}
	payload := decodeMap(t, rec)
	if payload["code"] != "rate_limited" {
		t.Fatalf("429 code 应为 rate_limited: %s", rec.Body.String())
	}
	details, _ := payload["details"].(map[string]any)
	retry, _ := details["retryAfterMs"].(float64)
	if retry <= 0 || details["scope"] != "upload" || details["reason"] != wantReason {
		t.Fatalf("429 details 不符（want reason=%s）: %s", wantReason, rec.Body.String())
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatalf("429 应带 Retry-After 头: %v", rec.Header())
	}
	return details
}

// TestUploadLimiterSlidingWindowAndPerAccount 是限流器纯单测：30/min 滑动窗口、精确重试、独立账号。
func TestUploadLimiterSlidingWindowAndPerAccount(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	limiter := newUploadLimiter(func() time.Time { return now }, 2, 5, time.Minute)
	lease1, denial := limiter.acquire("acct-a")
	if lease1 == nil || denial != nil {
		t.Fatalf("第1次应允许: %+v", denial)
	}
	lease1.Release()
	lease2, denial := limiter.acquire("acct-a")
	if lease2 == nil || denial != nil {
		t.Fatalf("第2次应允许: %+v", denial)
	}
	lease2.Release()
	if _, denial = limiter.acquire("acct-a"); denial == nil || denial.reason != "upload_rate_limit" {
		t.Fatalf("第3次应 429 upload_rate_limit: %+v", denial)
	} else if denial.retryAfterMs != 60_000 {
		t.Fatalf("同刻滑动窗口 retryAfterMs=%d want60000", denial.retryAfterMs)
	}
	// 其它账号互不影响。
	if leaseB, dB := limiter.acquire("acct-b"); leaseB == nil || dB != nil {
		t.Fatalf("其他账号应独立放行: %+v", dB)
	} else {
		leaseB.Release()
	}
	now = now.Add(59 * time.Second)
	if _, denial = limiter.acquire("acct-a"); denial == nil || denial.retryAfterMs != 1000 {
		t.Fatalf("t+59s 应仍限流且 retryAfterMs=1000: %+v", denial)
	}
	now = now.Add(time.Second) // t+60s：窗口滑出，恢复。
	if lease3, d3 := limiter.acquire("acct-a"); lease3 == nil || d3 != nil {
		t.Fatalf("t+60s 窗口滑出后应放行: %+v", d3)
	} else {
		lease3.Release()
	}
}

// TestUploadLimiterConcurrencyAndIdempotentRelease 是并发槽纯单测：per-account 2、released 后复用。
func TestUploadLimiterConcurrencyAndIdempotentRelease(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	limiter := newUploadLimiter(func() time.Time { return now }, 100, 2, time.Minute)
	l1, d1 := limiter.acquire("acct")
	if l1 == nil || d1 != nil {
		t.Fatalf("并发第1次应允许: %+v", d1)
	}
	l2, d2 := limiter.acquire("acct")
	if l2 == nil || d2 != nil {
		t.Fatalf("并发第2次应允许: %+v", d2)
	}
	if _, d3 := limiter.acquire("acct"); d3 == nil || d3.reason != "upload_concurrency_limit" || d3.retryAfterMs <= 0 {
		t.Fatalf("并发第3次应 429 upload_concurrency_limit: %+v", d3)
	}
	if b, db := limiter.acquire("acct-other"); b == nil || db != nil {
		t.Fatalf("其它账号不应被该账号的并发占满影响: %+v", db)
	} else {
		b.Release()
	}
	l1.Release()
	l1.Release() // Release 必须幂等，不能把 inFlight 减成负数或重复放行。
	l3, d4 := limiter.acquire("acct")
	if l3 == nil || d4 != nil {
		t.Fatalf("释放一个槽后应可再次 acquire: %+v", d4)
	}
	if _, d5 := limiter.acquire("acct"); d5 == nil || d5.reason != "upload_concurrency_limit" {
		t.Fatalf("2 个槽仍应在用: %+v", d5)
	}
	l2.Release()
	l3.Release()
	if l4, d6 := limiter.acquire("acct"); l4 == nil || d6 != nil {
		t.Fatalf("全部释放后应恢复: %+v", d6)
	} else {
		l4.Release()
	}
}

// TestUploadLimiterGoroutineSafety 压力验证互斥（许多 goroutine 抢同一账号）时 active 从不超过 2。
func TestUploadLimiterGoroutineSafety(t *testing.T) {
	limiter := newUploadLimiter(time.Now, 1_000_000, 2, time.Minute)
	var wg sync.WaitGroup
	var active, maxActive int32
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			lease, denial := limiter.acquire("acct")
			if denial != nil {
				return
			}
			current := atomic.AddInt32(&active, 1)
			for {
				old := atomic.LoadInt32(&maxActive)
				if current <= old || atomic.CompareAndSwapInt32(&maxActive, old, current) {
					break
				}
			}
			time.Sleep(time.Millisecond)
			atomic.AddInt32(&active, -1)
			lease.Release()
		}()
	}
	wg.Wait()
	if maxActive > 2 {
		t.Fatalf("per-account 并发峰值 %d 超过 2", maxActive)
	}
	if lease, denial := limiter.acquire("acct"); lease == nil || denial != nil {
		t.Fatalf("全部 goroutine 释放后仍无法 acquire: %+v", denial)
	} else {
		lease.Release()
	}
}

// TestUploadLimitHTTPRateSharedAcrossAttachmentsAndDrive 验证默认 30/min 桶由 POST /attachments 与
// POST /drive/files 共享（15+15 后两边都 429），429 details/Retry-After 正确且不新增行/用量，别的账号仍放行。
func TestUploadLimitHTTPRateSharedAcrossAttachmentsAndDrive(t *testing.T) {
	if UploadRatePerMinute != 30 || UploadMaxConcurrent != 2 {
		t.Fatalf("默认限流常量不符: rate=%d concurrent=%d", UploadRatePerMinute, UploadMaxConcurrent)
	}
	fixedNow := time.Now()
	limiter := newUploadLimiter(func() time.Time { return fixedNow }, UploadRatePerMinute, UploadMaxConcurrent, UploadRateWindow)
	env := newUploadAPITestEnvWith(t, nil, limiter)
	token := env.account.Token

	for i := 0; i < 15; i++ {
		rec := env.uploadTestAttachment(t, token, fmt.Sprintf("rate-a-%d.txt", i), "", []byte("a"))
		uploadTestFile(t, rec)
	}
	for i := 0; i < 15; i++ {
		rec := env.uploadTestDrive(t, token, fmt.Sprintf("rate-d-%d.bin", i), []byte("d"))
		if rec.Code != http.StatusOK {
			t.Fatalf("第 %d 个 drive 上传应 200: %d %s", i, rec.Code, rec.Body.String())
		}
	}
	usageBefore := env.uploadTestUsage(t)
	if usageBefore["fileCount"].(float64) != 15 {
		t.Fatalf("attachments usage fileCount want15: %v", usageBefore)
	}

	overAttach := env.uploadTestAttachment(t, token, "rate-over.txt", "", []byte("x"))
	overDetails := uploadTestAssertRateLimited(t, overAttach, "upload_rate_limit")
	if overDetails["retryAfterMs"].(float64) != 60_000 || overAttach.Header().Get("Retry-After") != "60" {
		t.Fatalf("30/min 滑动窗口应给 retryAfterMs=60000 / Retry-After=60: %s", overAttach.Body.String())
	}
	overDrive := env.uploadTestDrive(t, token, "rate-over.bin", []byte("x"))
	uploadTestAssertRateLimited(t, overDrive, "upload_rate_limit")

	// 429 不消耗配额、不写文件。
	usageAfter := env.uploadTestUsage(t)
	if usageAfter["fileCount"] != usageBefore["fileCount"] || usageAfter["usedBytes"] != usageBefore["usedBytes"] {
		t.Fatalf("429 后 usage 不应变化: before=%v after=%v", usageBefore, usageAfter)
	}

	// per-account：另一账号不共享这个限流桶，仍然可以上传。
	other := env.registerAccount(t, "upload-rate-other")
	otherRec := env.uploadTestAttachment(t, other.Token, "other-ok.txt", "", []byte("x"))
	uploadTestFile(t, otherRec)
}

// uploadBlockingReader 供并发 HTTP 测试：第一次 Read 发 started 信号后阻塞，直到 release 关闭；
// 之后返回 data 并 EOF，让 handler 完成正常上传。
type uploadBlockingReader struct {
	started chan struct{}
	release <-chan struct{}
	once    sync.Once
	data    []byte
	offset  int
}

func newUploadBlockingReader(data []byte) *uploadBlockingReader {
	return &uploadBlockingReader{started: make(chan struct{}), data: data}
}

func (r *uploadBlockingReader) Read(p []byte) (int, error) {
	r.once.Do(func() { close(r.started) })
	<-r.release
	if r.offset >= len(r.data) {
		return 0, io.EOF
	}
	n := copy(p, r.data[r.offset:])
	r.offset += n
	return n, nil
}

// TestUploadLimitHTTPConcurrencySharedAndReleased 验证: 两笔在途（1 个 attachments + 1 个 drive）共享
// per-account 并发2；第三笔立即 429（不读 body），其它账号不受影响；两笔完成后槽归还可继续上传。
func TestUploadLimitHTTPConcurrencySharedAndReleased(t *testing.T) {
	env := newUploadAPITestEnv(t)
	token := env.account.Token
	other := env.registerAccount(t, "upload-concurrency-other")

	releaseAtt := make(chan struct{})
	releaseDrive := make(chan struct{})
	var onceAtt, onceDrive sync.Once
	doReleaseAtt := func() { onceAtt.Do(func() { close(releaseAtt) }) }
	doReleaseDrive := func() { onceDrive.Do(func() { close(releaseDrive) }) }
	defer doReleaseAtt()
	defer doReleaseDrive()

	readerAtt := newUploadBlockingReader([]byte("a"))
	readerAtt.release = releaseAtt
	recAtt := httptest.NewRecorder()
	reqAtt := httptest.NewRequest(http.MethodPost, "/attachments", readerAtt)
	reqAtt.ContentLength = 1
	reqAtt.Header.Set("Authorization", "Bearer "+token)
	reqAtt.Header.Set("X-File-Name", "slow-attach.bin")
	doneAtt := make(chan struct{})
	go func() { env.handler.ServeHTTP(recAtt, reqAtt); close(doneAtt) }()
	select {
	case <-readerAtt.started:
	case <-time.After(5 * time.Second):
		t.Fatal("attachments 慢上传未进入 body 读取（限流未放行？）")
	}

	readerDrive := newUploadBlockingReader([]byte("d"))
	readerDrive.release = releaseDrive
	recDrive := httptest.NewRecorder()
	reqDrive := httptest.NewRequest(http.MethodPost, "/drive/files", readerDrive)
	reqDrive.ContentLength = 1
	reqDrive.Header.Set("Authorization", "Bearer "+token)
	reqDrive.Header.Set("X-File-Name", "slow-drive.bin")
	doneDrive := make(chan struct{})
	go func() { env.handler.ServeHTTP(recDrive, reqDrive); close(doneDrive) }()
	select {
	case <-readerDrive.started:
	case <-time.After(5 * time.Second):
		t.Fatal("drive 慢上传未进入 body 读取（限流未放行？）")
	}

	// 两个槽已占满（attachments + drive 共享桶）：第三笔同账号立即 429，且 429 body 响应该很快。
	start := time.Now()
	third := env.uploadTestAttachment(t, token, "blocked.txt", "", []byte("x"))
	elapsed := time.Since(start)
	if elapsed > 2*time.Second {
		t.Fatalf("并发 429 应立即返回（未读 body），实际耗时 %v", elapsed)
	}
	thirdDetails := uploadTestAssertRateLimited(t, third, "upload_concurrency_limit")
	if thirdDetails["retryAfterMs"].(float64) != 1000 || third.Header().Get("Retry-After") != "1" {
		t.Fatalf("并发超限应给 retryAfterMs=1000 / Retry-After=1: %s", third.Body.String())
	}

	// per-account：另一账号在自己的并发桶中仍有 2 个槽。
	if otherRec := env.uploadTestAttachment(t, other.Token, "other-concurrent.txt", "", []byte("x")); otherRec.Code != http.StatusOK {
		t.Fatalf("并发占满仅限本账号，其它账号应可上传: %d %s", otherRec.Code, otherRec.Body.String())
	}

	// 释放两笔在途上传；它们都应最终 200。
	doReleaseAtt()
	doReleaseDrive()
	for name, done := range map[string]chan struct{}{"attachments": doneAtt, "drive": doneDrive} {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("%s 慢上传在释放后未完成", name)
		}
	}
	if recAtt.Code != http.StatusOK {
		t.Fatalf("慢 attachments 上传应 200，实际 %d: %s", recAtt.Code, recAtt.Body.String())
	}
	if recDrive.Code != http.StatusOK {
		t.Fatalf("慢 drive 上传应 200，实际 %d: %s", recDrive.Code, recDrive.Body.String())
	}

	// 槽归还后同账号可再上传。
	if after := env.uploadTestAttachment(t, token, "after-release.txt", "", []byte("x")); after.Code != http.StatusOK {
		t.Fatalf("释放后应可上传: %d %s", after.Code, after.Body.String())
	}
}
