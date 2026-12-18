package auth

// 本文件覆盖 Bearer 鉴权中间件：401 invalid_token / 403 forbidden_role / 401 device_mismatch 语义、
// X-Device-Id 可选校验、query token 废止、last_seen 节流（草案 §2.4、S4 §2.2/§7、§9.1）。

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

// testStatusForCode 把错误码映射为 HTTP 状态（测试替身，只覆盖中间件会产出的码）。
func testStatusForCode(code string) int {
	switch code {
	case CodeInvalidToken, CodeDeviceMismatch, CodeInvalidCredentials, CodeChallengeExpired:
		return http.StatusUnauthorized
	case CodeForbiddenRole, CodeAccountBanned, CodeDeviceRevoked:
		return http.StatusForbidden
	case CodeTooManyAttempts:
		return http.StatusTooManyRequests
	default:
		return http.StatusInternalServerError
	}
}

// failureCapture 记录中间件写出的失败信封描述。
type failureCapture struct {
	count int
	last  Failure
}

// write 是 FailureWriter 的测试实现。
func (c *failureCapture) write(w http.ResponseWriter, _ *http.Request, failure Failure) {
	c.count++
	c.last = failure
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(testStatusForCode(failure.Code))
}

// newAuthMiddlewareHandler 构造「鉴权中间件 + 回显 Principal」的测试 handler。
func newAuthMiddlewareHandler(t *testing.T, env *fakeEnv, options MiddlewareOptions) (http.Handler, *failureCapture) {
	t.Helper()
	capture := &failureCapture{}
	if options.OnFailure == nil {
		options.OnFailure = capture.write
	}
	middleware, err := env.service.Middleware(options)
	if err != nil {
		t.Fatalf("Middleware: %v", err)
	}
	handler := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		principal, ok := PrincipalFromContext(r.Context())
		if !ok {
			t.Fatal("鉴权通过后 context 中应有 Principal")
		}
		fmt.Fprintf(w, "%s/%s/%s", principal.AccountID, principal.DeviceID, principal.Role)
	}))
	return handler, capture
}

// performRequest 发起一次请求并返回 recorder。
func performRequest(handler http.Handler, target, authorization, deviceHeader string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodGet, target, nil)
	if authorization != "" {
		request.Header.Set("Authorization", authorization)
	}
	if deviceHeader != "" {
		request.Header.Set("X-Device-Id", deviceHeader)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder
}

// TestMiddlewareRequiresBearerToken 覆盖缺失/格式错/坏 token/query token → 401 invalid_token。
func TestMiddlewareRequiresBearerToken(t *testing.T) {
	env := newFakeEnv(t, nil)
	env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)
	login := env.loginWithSeed(t, "acc0000000001", "d1", testSeedBytes(t), "app")
	handler, capture := newAuthMiddlewareHandler(t, env, MiddlewareOptions{DisableTouchLastSeen: true})

	// 无 Authorization。
	recorder := performRequest(handler, "/auth/me", "", "")
	if recorder.Code != http.StatusUnauthorized || capture.last.Code != CodeInvalidToken {
		t.Fatalf("无凭证应 401 invalid_token，实际 %d/%s", recorder.Code, capture.last.Code)
	}
	// 非 Bearer 方案。
	recorder = performRequest(handler, "/auth/me", "Basic abc", "")
	if recorder.Code != http.StatusUnauthorized || capture.last.Code != CodeInvalidToken {
		t.Fatalf("非 Bearer 应 401 invalid_token，实际 %d/%s", recorder.Code, capture.last.Code)
	}
	// 坏 token。
	recorder = performRequest(handler, "/auth/me", "Bearer not-a-real-token", "")
	if recorder.Code != http.StatusUnauthorized || capture.last.Code != CodeInvalidToken {
		t.Fatalf("坏 token 应 401 invalid_token，实际 %d/%s", recorder.Code, capture.last.Code)
	}
	// query 中的 token 一律忽略（草案 §9.1，v4 废弃 ?token=）。
	recorder = performRequest(handler, "/auth/me?token="+login.Token, "", "")
	if recorder.Code != http.StatusUnauthorized || capture.last.Code != CodeInvalidToken {
		t.Fatalf("query token 应被忽略并 401，实际 %d/%s", recorder.Code, capture.last.Code)
	}
	// 合法 token → 通过并注入 Principal。
	recorder = performRequest(handler, "/auth/me", "Bearer "+login.Token, "")
	if recorder.Code != http.StatusOK || recorder.Body.String() != "acc0000000001/d1/app" {
		t.Fatalf("合法 token 应通过，实际 %d body=%q", recorder.Code, recorder.Body.String())
	}
}

// TestMiddlewareDeviceHeader 覆盖 X-Device-Id 可选：一致通过、不一致 401 device_mismatch。
func TestMiddlewareDeviceHeader(t *testing.T) {
	env := newFakeEnv(t, nil)
	env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)
	login := env.loginWithSeed(t, "acc0000000001", "d1", testSeedBytes(t), "app")
	handler, capture := newAuthMiddlewareHandler(t, env, MiddlewareOptions{DisableTouchLastSeen: true})

	if recorder := performRequest(handler, "/auth/me", "Bearer "+login.Token, "d1"); recorder.Code != http.StatusOK {
		t.Fatalf("X-Device-Id 一致应通过，实际 %d", recorder.Code)
	}
	recorder := performRequest(handler, "/auth/me", "Bearer "+login.Token, "d2")
	if recorder.Code != http.StatusUnauthorized || capture.last.Code != CodeDeviceMismatch {
		t.Fatalf("X-Device-Id 不一致应 401 device_mismatch，实际 %d/%s", recorder.Code, capture.last.Code)
	}
}

// TestMiddlewareAccountAndDeviceState 覆盖 token 可用但账号封禁/设备吊销 → 401 invalid_token。
func TestMiddlewareAccountAndDeviceState(t *testing.T) {
	t.Run("banned", func(t *testing.T) {
		env := newFakeEnv(t, nil)
		env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)
		login := env.loginWithSeed(t, "acc0000000001", "d1", testSeedBytes(t), "app")
		bannedAt := env.clock.ms
		env.repo.accounts["acc0000000001"].BannedAt = &bannedAt
		handler, capture := newAuthMiddlewareHandler(t, env, MiddlewareOptions{DisableTouchLastSeen: true})
		recorder := performRequest(handler, "/auth/me", "Bearer "+login.Token, "")
		if recorder.Code != http.StatusUnauthorized || capture.last.Code != CodeInvalidToken {
			t.Fatalf("封禁账号应 401 invalid_token，实际 %d/%s", recorder.Code, capture.last.Code)
		}
	})
	t.Run("device-revoked", func(t *testing.T) {
		env := newFakeEnv(t, nil)
		env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)
		login := env.loginWithSeed(t, "acc0000000001", "d1", testSeedBytes(t), "app")
		revokedAt := env.clock.ms
		env.repo.devices[deviceKey("acc0000000001", "d1")].RevokedAt = &revokedAt
		handler, capture := newAuthMiddlewareHandler(t, env, MiddlewareOptions{DisableTouchLastSeen: true})
		recorder := performRequest(handler, "/auth/me", "Bearer "+login.Token, "")
		if recorder.Code != http.StatusUnauthorized || capture.last.Code != CodeInvalidToken {
			t.Fatalf("设备吊销应 401 invalid_token，实际 %d/%s", recorder.Code, capture.last.Code)
		}
	})
	t.Run("superseded", func(t *testing.T) {
		env := newFakeEnv(t, nil)
		env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)
		first := env.loginWithSeed(t, "acc0000000001", "d1", testSeedBytes(t), "app")
		_ = env.loginWithSeed(t, "acc0000000001", "d1", testSeedBytes(t), "app")
		handler, capture := newAuthMiddlewareHandler(t, env, MiddlewareOptions{DisableTouchLastSeen: true})
		recorder := performRequest(handler, "/auth/me", "Bearer "+first.Token, "")
		if recorder.Code != http.StatusUnauthorized || capture.last.Code != CodeInvalidToken {
			t.Fatalf("被替换 token 应 401 invalid_token，实际 %d/%s", recorder.Code, capture.last.Code)
		}
	})
}

// TestRequireRole 覆盖角色门禁：harness 调 app-only 端点 → 403 forbidden_role。
func TestRequireRole(t *testing.T) {
	env := newFakeEnv(t, nil)
	env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)
	env.grantRole("d1", string(RoleHarness))
	appLogin := env.loginWithSeed(t, "acc0000000001", "d1", testSeedBytes(t), "app")
	harnessLogin := env.loginWithSeed(t, "acc0000000001", "d1", testSeedBytes(t), "harness")

	capture := &failureCapture{}
	authMiddleware, err := env.service.Middleware(MiddlewareOptions{OnFailure: capture.write, DisableTouchLastSeen: true})
	if err != nil {
		t.Fatalf("Middleware: %v", err)
	}
	roleMiddleware, err := env.service.RequireRole(capture.write, RoleApp)
	if err != nil {
		t.Fatalf("RequireRole: %v", err)
	}
	handler := authMiddleware(roleMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})))

	recorder := performRequest(handler, "/auth/pairings", "Bearer "+harnessLogin.Token, "")
	if recorder.Code != http.StatusForbidden || capture.last.Code != CodeForbiddenRole {
		t.Fatalf("harness 应 403 forbidden_role，实际 %d/%s", recorder.Code, capture.last.Code)
	}
	recorder = performRequest(handler, "/auth/pairings", "Bearer "+appLogin.Token, "")
	if recorder.Code != http.StatusNoContent {
		t.Fatalf("app 应通过，实际 %d/%s", recorder.Code, capture.last.Code)
	}
}

// TestMiddlewareTouchLastSeenThrottle 覆盖 last_seen 更新节流（≥60s 一次，S4 §2.3）。
func TestMiddlewareTouchLastSeenThrottle(t *testing.T) {
	env := newFakeEnv(t, nil)
	env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)
	login := env.loginWithSeed(t, "acc0000000001", "d1", testSeedBytes(t), "app")
	handler, _ := newAuthMiddlewareHandler(t, env, MiddlewareOptions{})

	if recorder := performRequest(handler, "/auth/me", "Bearer "+login.Token, ""); recorder.Code != http.StatusOK {
		t.Fatalf("首次请求应通过，实际 %d", recorder.Code)
	}
	first := env.repo.lastSeen["d1"]
	if first != env.clock.ms {
		t.Fatalf("首次请求应更新 last_seen，实际 %d want %d", first, env.clock.ms)
	}
	env.clock.Advance(1_000)
	if recorder := performRequest(handler, "/auth/me", "Bearer "+login.Token, ""); recorder.Code != http.StatusOK {
		t.Fatalf("第二次请求应通过，实际 %d", recorder.Code)
	}
	if env.repo.lastSeen["d1"] != first {
		t.Fatal("60s 内不应重复写 last_seen")
	}
	env.clock.Advance(61_000)
	performRequest(handler, "/auth/me", "Bearer "+login.Token, "")
	if env.repo.lastSeen["d1"] != env.clock.ms {
		t.Fatalf("超过 60s 应再次更新 last_seen，实际 %d want %d", env.repo.lastSeen["d1"], env.clock.ms)
	}
}
