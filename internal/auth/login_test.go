package auth

// 本文件覆盖 /auth/login 的判定顺序与限流（登录系统 v0.4 §5；草案 §2.3 判定顺序）：
// 签名结构非法（400 invalid_signature）先于 nonce 与身份查询；nonce 重放/过期/at 不符 → challenge_expired；
// 验签失败/账号不存在 → invalid_credentials；声明的 role 必须在 device_roles；验签通过后才暴露 banned/revoked。

import (
	"context"
	"testing"
)

// TestLoginSignatureStructureBeforeNonce 覆盖：签名结构非法先于 nonce 判定（400 而非 401）。
func TestLoginSignatureStructureBeforeNonce(t *testing.T) {
	env := newFakeEnv(t, nil)
	env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)

	result, authErr := env.service.Login(context.Background(), LoginRequest{
		AccountID: "acc0000000001",
		DeviceID:  "d1",
		Nonce:     "unknown-nonce",
		At:        env.clock.ms,
		Signature: "not-base64url!!",
	}, "127.0.0.1")
	if authErr == nil || authErr.Code != CodeInvalidSignature {
		t.Fatalf("结构非法签名应 400 invalid_signature，实际 result=%+v err=%+v", result, authErr)
	}
}

// TestLoginUnknownRole 覆盖 role 声明非法（400 invalid_role，先于 nonce 消费）。
func TestLoginUnknownRole(t *testing.T) {
	env := newFakeEnv(t, nil)
	env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)

	_, authErr := env.service.Login(context.Background(), LoginRequest{
		AccountID: "acc0000000001", DeviceID: "d1", Nonce: "unknown-nonce",
		At: env.clock.ms, Signature: signLoginV4(testPrivateKey(t), "acc0000000001", "d1", RoleApp, "unknown-nonce", env.clock.ms),
		Role: "admin",
	}, "127.0.0.1")
	if authErr == nil || authErr.Code != CodeInvalidRole {
		t.Fatalf("非法 role 应 400 invalid_role，实际 %+v", authErr)
	}
}

// TestLoginUnknownNonce 覆盖未知 nonce → 401 challenge_expired。
func TestLoginUnknownNonce(t *testing.T) {
	env := newFakeEnv(t, nil)
	env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)

	const unknownNonce = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
	_, authErr := env.service.Login(context.Background(), LoginRequest{
		AccountID: "acc0000000001",
		DeviceID:  "d1",
		Nonce:     unknownNonce,
		At:        env.clock.ms,
		Signature: signLoginV4(testPrivateKey(t), "acc0000000001", "d1", RoleApp, unknownNonce, env.clock.ms),
	}, "127.0.0.1")
	if authErr == nil || authErr.Code != CodeChallengeExpired {
		t.Fatalf("未知 nonce 应 401 challenge_expired，实际 %+v", authErr)
	}
}

// TestLoginNonceReplay 覆盖同一 nonce 二次登录 → 401 challenge_expired（一次性）。
func TestLoginNonceReplay(t *testing.T) {
	env := newFakeEnv(t, nil)
	env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)

	challenge, authErr := env.service.Challenge(context.Background(), ChallengeRequest{AccountID: "acc0000000001", DeviceID: "d1"}, "127.0.0.1")
	if authErr != nil {
		t.Fatalf("Challenge: %+v", authErr)
	}
	request := LoginRequest{
		AccountID: "acc0000000001",
		DeviceID:  "d1",
		Nonce:     challenge.Nonce,
		At:        challenge.At,
		Signature: signLoginV4(testPrivateKey(t), "acc0000000001", "d1", RoleApp, challenge.Nonce, challenge.At),
	}
	if _, authErr := env.service.Login(context.Background(), request, "127.0.0.1"); authErr != nil {
		t.Fatalf("首次登录应成功: %+v", authErr)
	}
	if _, authErr := env.service.Login(context.Background(), request, "127.0.0.1"); authErr == nil || authErr.Code != CodeChallengeExpired {
		t.Fatalf("重放应 401 challenge_expired，实际 %+v", authErr)
	}
}

// TestLoginAtMismatch 覆盖请求 at 与存储不符 → challenge_expired（且 nonce 被消费）。
func TestLoginAtMismatch(t *testing.T) {
	env := newFakeEnv(t, nil)
	env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)

	challenge, authErr := env.service.Challenge(context.Background(), ChallengeRequest{AccountID: "acc0000000001", DeviceID: "d1"}, "127.0.0.1")
	if authErr != nil {
		t.Fatalf("Challenge: %+v", authErr)
	}
	signature := signLoginV4(testPrivateKey(t), "acc0000000001", "d1", RoleApp, challenge.Nonce, challenge.At+1)
	if _, authErr := env.service.Login(context.Background(), LoginRequest{
		AccountID: "acc0000000001", DeviceID: "d1", Nonce: challenge.Nonce, At: challenge.At + 1, Signature: signature,
	}, "127.0.0.1"); authErr == nil || authErr.Code != CodeChallengeExpired {
		t.Fatalf("at 不符应 401 challenge_expired，实际 %+v", authErr)
	}
	// 失败也消费 nonce：即使签名正确也必须重新挑战。
	if _, authErr := env.service.Login(context.Background(), LoginRequest{
		AccountID: "acc0000000001", DeviceID: "d1", Nonce: challenge.Nonce, At: challenge.At,
		Signature: signLoginV4(testPrivateKey(t), "acc0000000001", "d1", RoleApp, challenge.Nonce, challenge.At),
	}, "127.0.0.1"); authErr == nil || authErr.Code != CodeChallengeExpired {
		t.Fatalf("nonce 已消费，应 401 challenge_expired，实际 %+v", authErr)
	}
}

// TestLoginVerifyFailure 覆盖用错误私钥签名 → 401 invalid_credentials（结构合法，不是 400）。
func TestLoginVerifyFailure(t *testing.T) {
	env := newFakeEnv(t, nil)
	env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)

	challenge, authErr := env.service.Challenge(context.Background(), ChallengeRequest{AccountID: "acc0000000001", DeviceID: "d1"}, "127.0.0.1")
	if authErr != nil {
		t.Fatalf("Challenge: %+v", authErr)
	}
	// RFC 8032 Test2 seed 签 d1 的 canonical → 结构合法但验签失败。
	wrongKey := privateKeyFromHex(t, testNewDeviceSeedHex)
	if _, authErr := env.service.Login(context.Background(), LoginRequest{
		AccountID: "acc0000000001", DeviceID: "d1", Nonce: challenge.Nonce, At: challenge.At,
		Signature: signLoginV4(wrongKey, "acc0000000001", "d1", RoleApp, challenge.Nonce, challenge.At),
	}, "127.0.0.1"); authErr == nil || authErr.Code != CodeInvalidCredentials {
		t.Fatalf("验签失败应 401 invalid_credentials，实际 %+v", authErr)
	}
}

// TestLoginRoleMustBeGranted 覆盖 v0.4 §5：role 必须来自 device_roles（跨角色复用签名 → 403 forbidden_role）。
func TestLoginRoleMustBeGranted(t *testing.T) {
	env := newFakeEnv(t, nil)
	env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL) // 只有 app 角色

	challenge, authErr := env.service.Challenge(context.Background(), ChallengeRequest{AccountID: "acc0000000001", DeviceID: "d1"}, "127.0.0.1")
	if authErr != nil {
		t.Fatalf("Challenge: %+v", authErr)
	}
	// 设备私钥合法签名 harness 登录（含 harness 入 canonical），但该设备未授予 harness 角色。
	_, authErr = env.service.Login(context.Background(), LoginRequest{
		AccountID: "acc0000000001", DeviceID: "d1", Nonce: challenge.Nonce, At: challenge.At,
		Signature: signLoginV4(testPrivateKey(t), "acc0000000001", "d1", RoleHarness, challenge.Nonce, challenge.At),
		Role:      string(RoleHarness),
	}, "127.0.0.1")
	if authErr == nil || authErr.Code != CodeForbiddenRole {
		t.Fatalf("未授予 role 应 403 forbidden_role，实际 %+v", authErr)
	}

	// 授予 harness 角色后同一设备可走 harness 登录（app+harness 多角色，v0.4 §9.2）。
	env.grantRole("d1", string(RoleHarness))
	login := env.loginWithSeed(t, "acc0000000001", "d1", testSeedBytes(t), "harness")
	if login.Role != RoleHarness || login.DeviceID != "d1" {
		t.Fatalf("harness 登录结果不符: %+v", login)
	}
}

// TestLoginUnknownAccount 覆盖账号/设备不存在 → 401 invalid_credentials（不区分原因）。
func TestLoginUnknownAccount(t *testing.T) {
	env := newFakeEnv(t, nil)
	challenge, authErr := env.service.Challenge(context.Background(), ChallengeRequest{AccountID: "acc0000000099", DeviceID: "d99"}, "127.0.0.1")
	if authErr != nil {
		t.Fatalf("Challenge: %+v", authErr)
	}
	if _, authErr := env.service.Login(context.Background(), LoginRequest{
		AccountID: "acc0000000099", DeviceID: "d99", Nonce: challenge.Nonce, At: challenge.At,
		Signature: signLoginV4(testPrivateKey(t), "acc0000000099", "d99", RoleApp, challenge.Nonce, challenge.At),
	}, "127.0.0.1"); authErr == nil || authErr.Code != CodeInvalidCredentials {
		t.Fatalf("不存在账号应 401 invalid_credentials，实际 %+v", authErr)
	}
}

// TestLoginAccountAndDeviceStates 覆盖验签通过后的注销/封禁/设备吊销语义。
func TestLoginAccountAndDeviceStates(t *testing.T) {
	t.Run("deleted-401", func(t *testing.T) {
		env := newFakeEnv(t, nil)
		env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)
		deletedAt := env.clock.ms
		env.repo.accounts["acc0000000001"].DeletedAt = &deletedAt
		if _, authErr := env.loginAttempt(t, "acc0000000001", "d1"); authErr == nil || authErr.Code != CodeInvalidCredentials {
			t.Fatalf("注销账号应 401 invalid_credentials，实际 %+v", authErr)
		}
	})
	t.Run("banned-403", func(t *testing.T) {
		env := newFakeEnv(t, nil)
		env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)
		bannedAt := env.clock.ms
		env.repo.accounts["acc0000000001"].BannedAt = &bannedAt
		if _, authErr := env.loginAttempt(t, "acc0000000001", "d1"); authErr == nil || authErr.Code != CodeAccountBanned {
			t.Fatalf("封禁账号应 403 account_banned，实际 %+v", authErr)
		}
	})
	t.Run("device-revoked-403", func(t *testing.T) {
		env := newFakeEnv(t, nil)
		env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)
		revokedAt := env.clock.ms
		env.repo.devices[deviceKey("acc0000000001", "d1")].RevokedAt = &revokedAt
		if _, authErr := env.loginAttempt(t, "acc0000000001", "d1"); authErr == nil || authErr.Code != CodeDeviceRevoked {
			t.Fatalf("设备吊销应 403 device_revoked，实际 %+v", authErr)
		}
	})
}

// loginAttempt 走一次合法签名登录（供状态类用例断言错误码）。
func (env *fakeEnv) loginAttempt(t *testing.T, accountID, deviceID string) (*LoginResult, *Error) {
	t.Helper()
	challenge, authErr := env.service.Challenge(context.Background(), ChallengeRequest{AccountID: accountID, DeviceID: deviceID}, "127.0.0.1")
	if authErr != nil {
		return nil, authErr
	}
	return env.service.Login(context.Background(), LoginRequest{
		AccountID: accountID,
		DeviceID:  deviceID,
		Nonce:     challenge.Nonce,
		At:        challenge.At,
		Signature: signLoginV4(testPrivateKey(t), accountID, deviceID, RoleApp, challenge.Nonce, challenge.At),
	}, "127.0.0.1")
}

// TestLoginRateLimit 覆盖 /auth/login 组合限流（账号系统 v0.3 §3.6）：
// 账号/设备维度与 IP 维度**都超限**才拒绝；单维度超限只计数不阻断。
func TestLoginRateLimit(t *testing.T) {
	env := newFakeEnv(t, func(options *ServiceOptions) {
		limits := DefaultRateLimits()
		limits.LoginAccount = 2
		limits.LoginIP = 2
		limits.LoginDevice = 100
		options.Config.RateLimits = limits
	})
	env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)

	const unknownNonce = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"

	// 先耗尽 IP 桶（handler 层在解析 body 前记录命中；这里直接调用等价方法）。
	for index := 0; index < 3; index++ {
		env.service.NoteLoginIP("192.0.2.60")
	}

	// 前两次：账号维度未超限但 IP 已超限 → 不阻断（单维度不拒绝）。
	for index := 0; index < 2; index++ {
		if authErr := attemptForIP(t, env, unknownNonce, "192.0.2.60"); authErr == nil || authErr.Code != CodeChallengeExpired {
			t.Fatalf("第 %d 次应 challenge_expired（IP 单维度不阻断），实际 %+v", index+1, authErr)
		}
	}
	// 第 3 次：账号桶与 IP 桶都超限 → 429。
	authErr := attemptForIP(t, env, unknownNonce, "192.0.2.60")
	if authErr == nil || authErr.Code != CodeTooManyAttempts {
		t.Fatalf("账号+IP 都超限应 429 too_many_attempts，实际 %+v", authErr)
	}
	if authErr.RetryAfterMs == nil || *authErr.RetryAfterMs < 1 {
		t.Fatal("429 必须带 retryAfterMs")
	}
	// IP 未超限的另一来源：账号桶超限但 IP 未超限 → 仍不阻断。
	if authErr := attemptForIP(t, env, unknownNonce, "192.0.2.61"); authErr == nil || authErr.Code != CodeChallengeExpired {
		t.Fatalf("IP 未超限时账号桶不阻断，实际 %+v", authErr)
	}

	// 窗口滑过后恢复。
	env.clock.Advance(DefaultRateLimits().LoginAccountWindow.Milliseconds() + 1)
	if authErr := attemptForIP(t, env, unknownNonce, "192.0.2.60"); authErr == nil || authErr.Code != CodeChallengeExpired {
		t.Fatalf("窗口滑过后应恢复为 challenge_expired，实际 %+v", authErr)
	}
}

// attemptForIP 以指定来源 IP 走一次 login（含 IP 桶记录，模拟 handler 行为）。
func attemptForIP(t *testing.T, env *fakeEnv, nonce, clientIP string) *Error {
	t.Helper()
	env.service.NoteLoginIP(clientIP)
	_, authErr := env.service.Login(context.Background(), LoginRequest{
		AccountID: "acc0000000001", DeviceID: "d1", Nonce: nonce, At: env.clock.ms,
		Signature: signLoginV4(testPrivateKey(t), "acc0000000001", "d1", RoleApp, nonce, env.clock.ms),
	}, clientIP)
	return authErr
}
