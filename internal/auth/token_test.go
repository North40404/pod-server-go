package auth

// 本文件覆盖 token 原语（生成/摘要/恒时比较/状态判定）与轮换/登出/双角色语义
// （草案 §2.4、01 §7；S4 §3.2）。

import (
	"context"
	"crypto/rand"
	"testing"

	"pod-server-go/internal/store"
)

// TestGenerateToken 覆盖 token 明文形态与摘要计算。
func TestGenerateToken(t *testing.T) {
	plain, digest, err := GenerateToken(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateToken: %v", err)
	}
	if len(plain) != TokenLength {
		t.Fatalf("token 明文长度 %d，期望 %d", len(plain), TokenLength)
	}
	if len(digest) != 64 {
		t.Fatalf("摘要长度 %d，期望 64", len(digest))
	}
	if TokenDigest(plain) != digest {
		t.Fatal("摘要应由明文 sha256 得到")
	}
	if !DigestEqual(digest, TokenDigest(plain)) {
		t.Fatal("相同摘要恒时比较应为 true")
	}
	if DigestEqual(digest, TokenDigest(plain+"x")) {
		t.Fatal("不同摘要恒时比较应为 false")
	}
	if DigestEqual("not-hex", digest) {
		t.Fatal("非法 hex 摘要应判 false")
	}
	if ConstantTimeStringEqual("abc", "abc") != true || ConstantTimeStringEqual("abc", "abd") != false {
		t.Fatal("常量时间字符串比较结果错误")
	}
}

// TestCheckTokenUsable 覆盖 token 行状态判定（吊销/替换/过期）。
func TestCheckTokenUsable(t *testing.T) {
	now := int64(1_766_580_000_000)
	revokedAt := now
	supersededAt := now
	past := now - 1
	future := now + 1

	if authErr := CheckTokenUsable(nil, now); authErr == nil || authErr.Code != CodeInvalidToken {
		t.Fatalf("nil token 应 invalid_token，实际 %+v", authErr)
	}
	if authErr := CheckTokenUsable(tokenRow(now), now); authErr != nil {
		t.Fatalf("活动 token 应可用，实际 %+v", authErr)
	}
	if authErr := CheckTokenUsable(tokenRowWithRevoked(now, revokedAt), now); authErr == nil {
		t.Fatal("已吊销 token 应不可用")
	}
	if authErr := CheckTokenUsable(tokenRowWithSuperseded(now, supersededAt), now); authErr == nil {
		t.Fatal("已被替换 token 应不可用")
	}
	if authErr := CheckTokenUsable(tokenRowWithExpiry(now, past), now); authErr == nil {
		t.Fatal("已过期 token 应不可用")
	}
	if authErr := CheckTokenUsable(tokenRowWithExpiry(now, future), now); authErr != nil {
		t.Fatal("未过期 token 应可用")
	}
}

// TestLoginReplacesOldToken 覆盖同 (deviceId, role) 再登录 = 隐式轮换（旧 token 401 + token_replaced 事件）。
func TestLoginReplacesOldToken(t *testing.T) {
	env := newFakeEnv(t, nil)
	env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)

	first := env.loginWithSeed(t, "acc0000000001", "d1", testSeedBytes(t), "app")
	principal, authErr := env.service.Authenticate(context.Background(), first.Token, "")
	if authErr != nil {
		t.Fatalf("首次 token 应可用: %+v", authErr)
	}
	if principal.Role != RoleApp || principal.AccountID != "acc0000000001" || principal.DeviceID != "d1" {
		t.Fatalf("Principal 不符: %+v", principal)
	}

	second := env.loginWithSeed(t, "acc0000000001", "d1", testSeedBytes(t), "app")
	if second.Token == first.Token {
		t.Fatal("再登录应签发新 token")
	}
	if _, authErr := env.service.Authenticate(context.Background(), first.Token, ""); authErr == nil || authErr.Code != CodeInvalidToken {
		t.Fatalf("旧 token 应 401 invalid_token，实际 %+v", authErr)
	}
	if _, authErr := env.service.Authenticate(context.Background(), second.Token, ""); authErr != nil {
		t.Fatalf("新 token 应可用: %+v", authErr)
	}
	if !hasEvent(env.events, EventTokenReplaced) {
		t.Fatalf("应发出 token_replaced 事件，实际 %+v", env.events)
	}
}

// TestRotateToken 覆盖 /auth/token/rotate：新 token 生效、旧 token 401、事件 token_rotated。
func TestRotateToken(t *testing.T) {
	env := newFakeEnv(t, nil)
	env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)
	login := env.loginWithSeed(t, "acc0000000001", "d1", testSeedBytes(t), "app")
	principal, authErr := env.service.Authenticate(context.Background(), login.Token, "")
	if authErr != nil {
		t.Fatalf("登录 token 应可用: %+v", authErr)
	}

	rotated, authErr := env.service.RotateToken(context.Background(), principal)
	if authErr != nil {
		t.Fatalf("RotateToken: %+v", authErr)
	}
	if rotated.Token == login.Token || rotated.Role != RoleApp || rotated.DeviceID != "d1" {
		t.Fatalf("轮换响应不符: %+v", rotated)
	}
	if _, authErr := env.service.Authenticate(context.Background(), login.Token, ""); authErr == nil || authErr.Code != CodeInvalidToken {
		t.Fatalf("旧 token 应 401 invalid_token，实际 %+v", authErr)
	}
	if _, authErr := env.service.Authenticate(context.Background(), rotated.Token, ""); authErr != nil {
		t.Fatalf("新 token 应可用: %+v", authErr)
	}
	if !hasEvent(env.events, EventTokenRotated) {
		t.Fatalf("应发出 token_rotated 事件，实际 %+v", env.events)
	}
}

// TestLogoutRevokesCurrentToken 覆盖登出：当前 token 失效、设备保留、事件 logout。
func TestLogoutRevokesCurrentToken(t *testing.T) {
	env := newFakeEnv(t, nil)
	env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)
	login := env.loginWithSeed(t, "acc0000000001", "d1", testSeedBytes(t), "app")
	principal, authErr := env.service.Authenticate(context.Background(), login.Token, "")
	if authErr != nil {
		t.Fatalf("登录 token 应可用: %+v", authErr)
	}
	if authErr := env.service.Logout(context.Background(), principal); authErr != nil {
		t.Fatalf("Logout: %+v", authErr)
	}
	if _, authErr := env.service.Authenticate(context.Background(), login.Token, ""); authErr == nil || authErr.Code != CodeInvalidToken {
		t.Fatalf("登出后 token 应 401，实际 %+v", authErr)
	}
	if device, err := env.repo.GetDevice(context.Background(), "acc0000000001", "d1"); err != nil || device.RevokedAt != nil {
		t.Fatalf("登出不应吊销设备: device=%+v err=%v", device, err)
	}
	if !hasEvent(env.events, EventLogout) {
		t.Fatalf("应发出 logout 事件，实际 %+v", env.events)
	}
}

// TestDualRoleTokens 覆盖同设备 app + harness 双 token 互不替换（v0.4 §9.2：device_roles 多角色）。
func TestDualRoleTokens(t *testing.T) {
	env := newFakeEnv(t, nil)
	env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)
	env.grantRole("d1", string(RoleHarness))

	appToken := env.loginWithSeed(t, "acc0000000001", "d1", testSeedBytes(t), "app")
	harnessToken := env.loginWithSeed(t, "acc0000000001", "d1", testSeedBytes(t), "harness")
	if appToken.Token == harnessToken.Token {
		t.Fatal("不同 role 应签发不同 token")
	}
	if harnessToken.Role != RoleHarness {
		t.Fatalf("harness 登录 role 应为 harness，实际 %q", harnessToken.Role)
	}
	appPrincipal, authErr := env.service.Authenticate(context.Background(), appToken.Token, "")
	if authErr != nil || appPrincipal.Role != RoleApp {
		t.Fatalf("app token 不应被 harness 登录替换: %+v", authErr)
	}
	harnessPrincipal, authErr := env.service.Authenticate(context.Background(), harnessToken.Token, "")
	if authErr != nil || harnessPrincipal.Role != RoleHarness {
		t.Fatalf("harness token 应可用: %+v", authErr)
	}
}

// hasEvent 判断是否发出过指定事件。
func hasEvent(events []Event, kind EventKind) bool {
	for _, event := range events {
		if event.Kind == kind {
			return true
		}
	}
	return false
}

// tokenRow 构造活动 token 行（仅用于 CheckTokenUsable 单测）。
func tokenRow(createdAt int64) *store.Token {
	return &store.Token{
		AccountID: "acc0000000001",
		DeviceID:  "d1",
		Role:      store.TokenRoleApp,
		Digest:    TokenDigest("test-token"),
		CreatedAt: createdAt,
	}
}

// tokenRowWithRevoked 构造已吊销 token 行。
func tokenRowWithRevoked(createdAt, revokedAt int64) *store.Token {
	row := tokenRow(createdAt)
	row.RevokedAt = &revokedAt
	return row
}

// tokenRowWithSuperseded 构造已被替换 token 行。
func tokenRowWithSuperseded(createdAt, supersededAt int64) *store.Token {
	row := tokenRow(createdAt)
	row.SupersededAt = &supersededAt
	return row
}

// tokenRowWithExpiry 构造带过期时间 token 行。
func tokenRowWithExpiry(createdAt, expiresAt int64) *store.Token {
	row := tokenRow(createdAt)
	row.ExpiresAt = &expiresAt
	return row
}
