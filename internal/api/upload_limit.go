package api

import (
	"sync"
	"time"
)

// 上传限流（attachment-send-contract v0 §5.1 P2/Q2；protocol 06 §8.1）：
//   - per-account 30 次/分钟（滑动窗口，POST /attachments 与 POST /drive/files 共享）；
//   - per-account 并发 2（在途 handler 数；同一账号跨 attachments/drive 共享）；
//   - 429 rate_limited + details.retryAfterMs + details.scope=upload + Retry-After（writeFailure 自动补）；
//   - 纯内存、互斥保护：并发 goroutine 安全；多个 FilesHandlers/两条上传路由要共享桶时注入同一个
//     *UploadLimiter（main/contracttest 各构造一个）。阈值固定为契约推荐默认，未新增配置面。
const (
	// UploadRatePerMinute 是每账号每分钟允许开始的上传请求数（附件+网盘共享）。
	UploadRatePerMinute = 30
	// UploadMaxConcurrent 是每账号同时进行的上传请求数上限（附件+网盘共享）。
	UploadMaxConcurrent = 2
	// UploadRateWindow 是上传速率窗口。
	UploadRateWindow = time.Minute
	// uploadConcurrencyRetryAfterMs 是并发超限 429 的建议等待：没有排队，实际槽释放由在途请求决定，
	// 给一个保守的短退避值即可（客户端按 retryAfterMs 退避后再试）。
	uploadConcurrencyRetryAfterMs int64 = 1000
)

// uploadLimitDenial 是 acquire 被拒时返回的 details 信息。
type uploadLimitDenial struct {
	retryAfterMs int64
	reason       string
}

// uploadLimitBucket 是单账号的滑动窗口 hits（毫秒时间戳）与在途上传数。
type uploadLimitBucket struct {
	hits     []int64
	inFlight int
}

// UploadLimiter 是线程安全的 per-account 上传速率+并发限流器。
// 零值不可用，必须经 NewUploadLimiter 创建；同一实例必须由同一 FilesHandlers 的 attachments/drive
// 上传路由共享（FilesDeps.UploadLimiter），多个 handler 实例也可注入同一指针共用桶。
type UploadLimiter struct {
	mu            sync.Mutex
	now           func() time.Time
	perMinute     int
	maxConcurrent int
	window        time.Duration
	accounts      map[string]*uploadLimitBucket
}

// NewUploadLimiter 构造默认（30/min、并发2）限流器；可选 now 注入时钟（测试/环境时钟对齐用）。
func NewUploadLimiter(now ...func() time.Time) *UploadLimiter {
	clock := time.Now
	if len(now) > 0 && now[0] != nil {
		clock = now[0]
	}
	return newUploadLimiter(clock, UploadRatePerMinute, UploadMaxConcurrent, UploadRateWindow)
}

// newUploadLimiter 是测试可调阈值的内部构造器（同包 api 测试用；生产只走默认构造）。
func newUploadLimiter(now func() time.Time, perMinute, maxConcurrent int, window time.Duration) *UploadLimiter {
	if now == nil {
		now = time.Now
	}
	if perMinute <= 0 {
		perMinute = UploadRatePerMinute
	}
	if maxConcurrent <= 0 {
		maxConcurrent = UploadMaxConcurrent
	}
	if window <= 0 {
		window = UploadRateWindow
	}
	return &UploadLimiter{
		now: now, perMinute: perMinute, maxConcurrent: maxConcurrent,
		window: window, accounts: make(map[string]*uploadLimitBucket),
	}
}

// uploadLease 是一次成功 acquire 的占位凭证；Release 幂等（sync.Once），必须 defer 调用。
type uploadLease struct {
	limiter   *UploadLimiter
	accountID string
	once      sync.Once
}

// Release 释放本请求占用的并发位（不回收已经计入的分钟窗口 hit）。
func (l *uploadLease) Release() {
	if l == nil {
		return
	}
	l.once.Do(func() {
		l.limiter.release(l.accountID)
	})
}

// acquire 原子检查并占用一次上传许可；失败返回 retryAfterMs/reason，不消耗分钟窗口也不占并发位。
func (l *UploadLimiter) acquire(accountID string) (*uploadLease, *uploadLimitDenial) {
	l.mu.Lock()
	defer l.mu.Unlock()

	nowMS := l.now().UnixMilli()
	bucket := l.accounts[accountID]
	if bucket == nil {
		bucket = &uploadLimitBucket{hits: make([]int64, 0, l.perMinute)}
		l.accounts[accountID] = bucket
	}
	windowMS := l.window.Milliseconds()
	// 滑动窗口：只保留 now-window < hit <= now 的已准入请求。
	keepFrom := 0
	for keepFrom < len(bucket.hits) && nowMS-bucket.hits[keepFrom] >= windowMS {
		keepFrom++
	}
	if keepFrom > 0 {
		bucket.hits = append(bucket.hits[:0], bucket.hits[keepFrom:]...)
	}
	if len(bucket.hits) >= l.perMinute {
		retryAfterMs := bucket.hits[0] + windowMS - nowMS
		if retryAfterMs < 1 {
			retryAfterMs = 1
		}
		return nil, &uploadLimitDenial{retryAfterMs: retryAfterMs, reason: "upload_rate_limit"}
	}
	if bucket.inFlight >= l.maxConcurrent {
		return nil, &uploadLimitDenial{retryAfterMs: uploadConcurrencyRetryAfterMs, reason: "upload_concurrency_limit"}
	}
	bucket.hits = append(bucket.hits, nowMS)
	bucket.inFlight++
	return &uploadLease{limiter: l, accountID: accountID}, nil
}

// release 归还并发位（账号桶保留，供滑动窗口计速；数量=账号数，主规模有限）。
func (l *UploadLimiter) release(accountID string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	bucket := l.accounts[accountID]
	if bucket == nil {
		return
	}
	if bucket.inFlight > 0 {
		bucket.inFlight--
	}
}

// uploadLimitError 把限流拒绝转为 API 429（带 retryAfterMs/scope/reason；writeFailure 会补 Retry-After）。
func uploadLimitError(denial *uploadLimitDenial) *Error {
	retry := denial.retryAfterMs
	return NewError("rate_limited", "上传过于频繁，请稍后再试").WithDetails(&ErrorDetails{
		Scope: "upload", Reason: denial.reason, RetryAfterMs: &retry,
	})
}
