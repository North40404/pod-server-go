package auth

// 本文件覆盖新设备 pending 的限流口径（2026-12-16 对齐）：
//   - POST /auth/device-requests：IP 分钟/小时 + 全站 + 纯 harness 更严的 IP 桶；
//   - 账号失败只计数、不拒绝（公开 accountId 不能锁死主人）；
//   - GET /auth/device-requests/{id}：每 request 60/min（正常 2s 轮询 30/min）；
//   - 已认证 app 设备的 pending 列表/批准/拒绝共享宽限桶。

import (
	"context"
	"crypto/ed25519"
	"testing"
	"time"
)

// createDeviceRequestFromIP 发一次创建请求（可指定 IP）；返回错误而非 Fatal，供限流断言用。
func createDeviceRequestFromIP(t *testing.T, env *accountEnv, privateKey ed25519.PrivateKey, pubkey string,
	roles []string, password, clientIP string) (*DeviceRequestCreateResult, *Error) {
	t.Helper()
	at := env.clock.ms
	canonical, authErr := CanonicalDeviceRequest("acc0000000001", roles, pubkey, at)
	if authErr != nil {
		t.Fatalf("CanonicalDeviceRequest: %+v", authErr)
	}
	return env.service.CreateDeviceRequest(context.Background(), DeviceRequestCreateRequest{
		AccountID: "acc0000000001",
		Password:  password,
		Roles:     roles,
		Device: DeviceRequestDeviceInput{
			Pubkey:   pubkey,
			Name:     "新设备",
			Platform: "android",
		},
		Proof: RecoveryProofInput{At: at, Signature: signCanonical(privateKey, canonical)},
	}, clientIP)
}

func requireTooManyAttempts(t *testing.T, authErr *Error) *Error {
	t.Helper()
	if authErr == nil || authErr.Code != CodeTooManyAttempts {
		t.Fatalf("应 429 too_many_attempts，实际 %+v", authErr)
	}
	if authErr.RetryAfterMs == nil || *authErr.RetryAfterMs <= 0 {
		t.Fatalf("429 必须带正的 retryAfterMs：%+v", authErr)
	}
	return authErr
}

func TestDeviceRequestCreateIPMinuteLimitAndRecovery(t *testing.T) {
	env := newAccountEnv(t)
	key, pubkey := newDeviceKeys(t)
	roles := []string{string(RoleApp)}
	const ip = "198.51.100.20"
	first, authErr := createDeviceRequestFromIP(t, env, key, pubkey, roles, testExistingPassword, ip)
	if authErr != nil {
		t.Fatalf("首次创建应放行：%+v", authErr)
	}
	// 同公钥同 roles 是幂等重试；分钟桶按每次 POST 计数，前 10 次放行。
	for attempt := 1; attempt < 10; attempt++ {
		got, err := createDeviceRequestFromIP(t, env, key, pubkey, roles, testExistingPassword, ip)
		if err != nil {
			t.Fatalf("第 %d 次尝试应放行：%+v", attempt+1, err)
		}
		if got.RequestID != first.RequestID {
			t.Fatalf("幂等重试应返回同 requestId：%q != %q", got.RequestID, first.RequestID)
		}
	}
	_, authErr = createDeviceRequestFromIP(t, env, key, pubkey, roles, testExistingPassword, ip)
	limited := requireTooManyAttempts(t, authErr)
	if *limited.RetryAfterMs > time.Minute.Milliseconds() {
		t.Fatalf("分钟桶 retryAfterMs 应 ≤60000，实际 %d", *limited.RetryAfterMs)
	}
	env.clock.Advance(time.Minute.Milliseconds() + 1)
	got, authErr := createDeviceRequestFromIP(t, env, key, pubkey, roles, testExistingPassword, ip)
	if authErr != nil {
		t.Fatalf("分钟窗口滑过后应恢复：%+v", authErr)
	}
	if got.RequestID != first.RequestID {
		t.Fatalf("窗口恢复后仍在有效期内，应仍是同 request：%q != %q", got.RequestID, first.RequestID)
	}
}

func TestDeviceRequestCreateIPHourLimitAndRecovery(t *testing.T) {
	env := newAccountEnv(t)
	env.service.cfg.RateLimits.DeviceRequestCreateIP = 100
	env.service.cfg.RateLimits.DeviceRequestCreateIPHour = 2
	key, pubkey := newDeviceKeys(t)
	roles := []string{string(RoleApp)}
	const ip = "198.51.100.21"
	for attempt := 1; attempt <= 2; attempt++ {
		if _, authErr := createDeviceRequestFromIP(t, env, key, pubkey, roles, testExistingPassword, ip); authErr != nil {
			t.Fatalf("小时桶第 %d 次应放行：%+v", attempt, authErr)
		}
	}
	_, authErr := createDeviceRequestFromIP(t, env, key, pubkey, roles, testExistingPassword, ip)
	requireTooManyAttempts(t, authErr)
	env.clock.Advance(time.Hour.Milliseconds() + 1)
	if _, authErr := createDeviceRequestFromIP(t, env, key, pubkey, roles, testExistingPassword, ip); authErr != nil {
		t.Fatalf("小时窗口滑过后应恢复：%+v", authErr)
	}
}

func TestDeviceRequestCreateGlobalLimitAndRecovery(t *testing.T) {
	env := newAccountEnv(t)
	env.service.cfg.RateLimits.DeviceRequestCreateIP = 100
	env.service.cfg.RateLimits.DeviceRequestCreateIPHour = 100
	env.service.cfg.RateLimits.DeviceRequestCreateGlobal = 2
	key, pubkey := newDeviceKeys(t)
	roles := []string{string(RoleApp)}
	for index, ip := range []string{"203.0.113.10", "203.0.113.11"} {
		if _, authErr := createDeviceRequestFromIP(t, env, key, pubkey, roles, testExistingPassword, ip); authErr != nil {
			t.Fatalf("全站桶第 %d 次（不同 IP）应放行：%+v", index+1, authErr)
		}
	}
	_, authErr := createDeviceRequestFromIP(t, env, key, pubkey, roles, testExistingPassword, "203.0.113.12")
	requireTooManyAttempts(t, authErr)
	env.clock.Advance(time.Hour.Milliseconds() + 1)
	if _, authErr := createDeviceRequestFromIP(t, env, key, pubkey, roles, testExistingPassword, "203.0.113.13"); authErr != nil {
		t.Fatalf("全站小时窗口滑过后应恢复：%+v", authErr)
	}
}

func TestDeviceRequestCreateHarnessIPStricter(t *testing.T) {
	env := newAccountEnv(t)
	const ip = "198.51.100.30"
	harnessKey, harnessPubkey := newDeviceKeys(t)
	harnessRoles := []string{string(RoleHarness)}
	for attempt := 1; attempt <= 3; attempt++ {
		if _, authErr := createDeviceRequestFromIP(t, env, harnessKey, harnessPubkey, harnessRoles, "", ip); authErr != nil {
			t.Fatalf("纯 harness 第 %d 次应放行：%+v", attempt, authErr)
		}
	}
	_, authErr := createDeviceRequestFromIP(t, env, harnessKey, harnessPubkey, harnessRoles, "", ip)
	requireTooManyAttempts(t, authErr)
	// 同 IP 的含 app 申请不走 harness 桶（仍受普通 IP 桶），应可继续提交。
	appKey, appPubkey := newDeviceKeys(t)
	if _, authErr := createDeviceRequestFromIP(t, env, appKey, appPubkey, []string{string(RoleApp)}, testExistingPassword, ip); authErr != nil {
		t.Fatalf("含 app 的申请不应被 harness 桶拦住：%+v", authErr)
	}
	env.clock.Advance(time.Hour.Milliseconds() + 1)
	if _, authErr := createDeviceRequestFromIP(t, env, harnessKey, harnessPubkey, harnessRoles, "", ip); authErr != nil {
		t.Fatalf("harness 小时窗口滑过后应恢复：%+v", authErr)
	}
}

func TestDeviceRequestAccountFailureCountsButDoesNotBlock(t *testing.T) {
	env := newAccountEnv(t)
	env.service.cfg.RateLimits.DeviceRequestAccountFailure = 2
	key, pubkey := newDeviceKeys(t)
	roles := []string{string(RoleApp)}
	const ip = "198.51.100.40"
	for attempt := 1; attempt <= 3; attempt++ {
		_, authErr := createDeviceRequestFromIP(t, env, key, pubkey, roles, "wrong-password-9", ip)
		if authErr == nil || authErr.Code != CodeInvalidCredentials {
			t.Fatalf("错误密码第 %d 次应 401 invalid_credentials，实际 %+v", attempt, authErr)
		}
	}
	if allowed, _ := env.service.limiter.Peek(limiterKeyDeviceRequestAccountFailure+"acc0000000001", 2, time.Hour); allowed {
		t.Fatal("账号失败桶应已达到计数阈值（仅计数用）")
	}
	// 失败桶已到阈值，但正确密码仍须成功：账号维度不能成为公开 accountId 的锁死工具。
	if _, authErr := createDeviceRequestFromIP(t, env, key, pubkey, roles, testExistingPassword, ip); authErr != nil {
		t.Fatalf("正确密码不应被账号失败计数阻断：%+v", authErr)
	}
}

func TestDeviceRequestPollLimitAndRecovery(t *testing.T) {
	env := newAccountEnv(t)
	key, pubkey := newDeviceKeys(t)
	created := env.createPending(t, key, pubkey, []string{string(RoleApp)}, testExistingPassword, "新设备")
	for attempt := 1; attempt <= 60; attempt++ {
		if _, authErr := env.service.PollDeviceRequest(context.Background(), created.RequestID, created.RequestToken); authErr != nil {
			t.Fatalf("轮询第 %d 次应放行：%+v", attempt, authErr)
		}
	}
	_, authErr := env.service.PollDeviceRequest(context.Background(), created.RequestID, created.RequestToken)
	requireTooManyAttempts(t, authErr)
	env.clock.Advance(time.Minute.Milliseconds() + 1)
	if _, authErr := env.service.PollDeviceRequest(context.Background(), created.RequestID, created.RequestToken); authErr != nil {
		t.Fatalf("轮询分钟窗口滑过后应恢复：%+v", authErr)
	}
}

func TestDeviceRequestTwoSecondPollingNormalFlow(t *testing.T) {
	env := newAccountEnv(t)
	key, pubkey := newDeviceKeys(t)
	created := env.createPending(t, key, pubkey, []string{string(RoleApp)}, testExistingPassword, "新设备")
	for i := 0; i < 300; i++ {
		state, authErr := env.service.PollDeviceRequest(context.Background(), created.RequestID, created.RequestToken)
		if authErr != nil {
			t.Fatalf("第 %d 次 2s 轮询不应被限流：%+v", i+1, authErr)
		}
		if state.State != "pending" {
			t.Fatalf("第 %d 次轮询状态应为 pending：%q", i+1, state.State)
		}
		env.clock.Advance(2_000)
	}
}

func TestDeviceRequestTrustedBudgetSharedAndRecovers(t *testing.T) {
	env := newAccountEnv(t)
	key, pubkey := newDeviceKeys(t)
	created := env.createPending(t, key, pubkey, []string{string(RoleApp)}, testExistingPassword, "新设备")
	env.service.cfg.RateLimits.DeviceRequestTrusted = 2
	principal := appPrincipal("acc0000000001", "d1")
	if _, authErr := env.service.ListDeviceRequests(context.Background(), principal); authErr != nil {
		t.Fatalf("列表第 1 次应放行：%+v", authErr)
	}
	approve := env.approveRequest(t, created.RequestID, pubkey, created.Fingerprint, created.Roles)
	if _, authErr := env.service.ApproveDeviceRequest(context.Background(), principal, created.RequestID, approve); authErr != nil {
		t.Fatalf("批准共享桶第 2 次应放行：%+v", authErr)
	}
	_, authErr := env.service.ListDeviceRequests(context.Background(), principal)
	requireTooManyAttempts(t, authErr)
	env.clock.Advance(time.Minute.Milliseconds() + 1)
	if _, authErr := env.service.ListDeviceRequests(context.Background(), principal); authErr != nil {
		t.Fatalf("共享桶分钟窗口滑过后应恢复：%+v", authErr)
	}
}

func TestDeviceRequestTrustedBudgetCoversReject(t *testing.T) {
	env := newAccountEnv(t)
	key, pubkey := newDeviceKeys(t)
	created := env.createPending(t, key, pubkey, []string{string(RoleApp)}, testExistingPassword, "新设备")
	env.service.cfg.RateLimits.DeviceRequestTrusted = 1
	principal := appPrincipal("acc0000000001", "d1")
	if authErr := env.service.RejectDeviceRequest(context.Background(), principal, created.RequestID, DeviceRequestRejectRequest{}); authErr != nil {
		t.Fatalf("拒绝共享桶第 1 次应放行：%+v", authErr)
	}
	_, authErr := env.service.ListDeviceRequests(context.Background(), principal)
	requireTooManyAttempts(t, authErr)
}

func TestDefaultDeviceRequestRateLimits(t *testing.T) {
	limits := DefaultRateLimits()
	if limits.DeviceRequestCreateIP != 10 || limits.DeviceRequestCreateIPWindow != time.Minute {
		t.Fatalf("创建 IP 分钟桶默认应为 10/min：%+v", limits)
	}
	if limits.DeviceRequestCreateIPHour != 30 || limits.DeviceRequestCreateIPHourWindow != time.Hour {
		t.Fatalf("创建 IP 小时桶默认应为 30/h：%+v", limits)
	}
	if limits.DeviceRequestCreateGlobal != 300 || limits.DeviceRequestCreateGlobalWindow != time.Hour {
		t.Fatalf("创建全站桶默认应为 300/h：%+v", limits)
	}
	if limits.DeviceRequestCreateHarnessIP != 3 || limits.DeviceRequestCreateHarnessIPWindow != time.Hour {
		t.Fatalf("纯 harness IP 桶默认应为 3/h：%+v", limits)
	}
	if limits.DeviceRequestAccountFailure != 20 || limits.DeviceRequestAccountFailureWindow != time.Hour {
		t.Fatalf("账号失败计数默认应为 20/h：%+v", limits)
	}
	if limits.DeviceRequestPoll != 60 || limits.DeviceRequestPollWindow != time.Minute {
		t.Fatalf("轮询每 request 默认应为 60/min：%+v", limits)
	}
	if limits.DeviceRequestTrusted != 60 || limits.DeviceRequestTrustedWindow != time.Minute {
		t.Fatalf("已认证 app 设备共享桶默认应为 60/min：%+v", limits)
	}
	if zero := (RateLimits{}).withDefaults(); zero != limits {
		t.Fatal("零值 RateLimits 应补齐为默认阈值")
	}
}
