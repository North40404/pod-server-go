package auth

// 本文件覆盖 POST /auth/register（登录系统 v0.4 §3.2）：字段校验顺序、注册门禁
// （open/code/closed）、首账号一次性邀请码、账号数上限、默认昵称、随机 accountId 唯一
// 冲突重试、恢复公钥 + 持有证明、账号+首设备（app 角色）+token 原子创建。

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"regexp"
	"strings"
	"testing"

	"pod-server-go/internal/config"
	"pod-server-go/internal/store"
)

// recoveryPubkeyPattern 是恢复公钥形态（base64url 无填充 43 字符，v0.4 §3.1）。
var recoveryPubkeyPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{43}$`)

// accountIDTestPattern 是账号系统 v0.3 §2.1 冻结格式。
var accountIDTestPattern = regexp.MustCompile(`^[0-9abcdefghjkmnpqrstvwxyz]{13}$`)

// validRegisterRequest 构造一份合法注册请求（含 v0.4 恢复公钥 + 持有证明）；调用方按需覆盖字段。
func validRegisterRequest() RegisterRequest {
	return RegisterRequest{
		Password: "correct-horse-9",
		Nickname: "新用户",
		Device: DeviceInput{
			Pubkey:   testPubkeyBase64URL,
			Platform: "windows",
		},
		RecoveryPubkey: testRecoveryPubkeyBase64URL,
		RecoveryProof: RecoveryProofInput{
			At: testClockMillis,
			Signature: signCanonical(privateKeyFromHexNoT(testRecoverySeedHex),
				CanonicalRecoveryProof(testRecoveryPubkeyBase64URL, testClockMillis)),
		},
	}
}

// privateKeyFromHexNoT 是无 testing.T 依赖的 seed → 私钥还原（合法固定向量，失败即 panic）。
func privateKeyFromHexNoT(seedHex string) ed25519.PrivateKey {
	seed, err := hex.DecodeString(seedHex)
	if err != nil || len(seed) != ed25519.SeedSize {
		panic("测试 seed 非法")
	}
	return ed25519.NewKeyFromSeed(seed)
}

// TestRegisterSuccess 覆盖注册成功：返回随机 13 字符 accountId/首设备/token（不含恢复种子），
// 恢复公钥落库、首设备授予 app 角色 + 指纹，且 token 立即可用（v0.4 §3.2）。
func TestRegisterSuccess(t *testing.T) {
	env := newFakeEnv(t, nil)
	result, authErr := env.service.Register(context.Background(), validRegisterRequest(), "127.0.0.1")
	if authErr != nil {
		t.Fatalf("Register: %+v", authErr)
	}
	if !accountIDTestPattern.MatchString(result.AccountID) || len(result.AccountID) != AccountIDLength {
		t.Fatalf("accountId 应为 13 字符 Crockford base32: %q", result.AccountID)
	}
	if result.DeviceID != "d1" || result.Role != RoleApp {
		t.Fatalf("设备/角色不符: %+v", result)
	}
	if len(result.Token) != TokenLength {
		t.Fatalf("token 长度 %d，期望 %d", len(result.Token), TokenLength)
	}
	if !recoveryPubkeyPattern.MatchString(validRegisterRequest().RecoveryPubkey) {
		t.Fatalf("恢复公钥格式不符: %q", validRegisterRequest().RecoveryPubkey)
	}
	if result.Account.AccountID != result.AccountID || result.Account.Nickname != "新用户" {
		t.Fatalf("account DTO 不符: %+v", result.Account)
	}
	if result.ServerTime != env.clock.ms {
		t.Fatalf("serverTime 不符: %d", result.ServerTime)
	}

	// token 立即可用（首 token 与设备绑定）。
	principal, authErr := env.service.Authenticate(context.Background(), result.Token, "")
	if authErr != nil {
		t.Fatalf("注册返回的 token 应可用: %+v", authErr)
	}
	if principal.AccountID != result.AccountID || principal.DeviceID != "d1" || principal.Role != RoleApp {
		t.Fatalf("Principal 不符: %+v", principal)
	}

	// 落库：账号含密码哈希与恢复公钥（不返回恢复码/种子）；设备名/平台/指纹正确；首设备 app 角色。
	account, err := env.repo.GetAccount(context.Background(), result.AccountID)
	if err != nil || account.PasswordHash == nil || *account.PasswordHash == "" {
		t.Fatalf("账号应落库且含密码哈希: account=%+v err=%v", account, err)
	}
	if account.RecoveryPubkey == nil || *account.RecoveryPubkey != testRecoveryPubkeyBase64URL {
		t.Fatalf("恢复公钥应落库: %+v", account)
	}
	device, err := env.repo.GetDevice(context.Background(), result.AccountID, "d1")
	if err != nil || device.Name != DefaultDeviceNameDesktop || device.Platform == nil || *device.Platform != "windows" {
		t.Fatalf("设备落库不符: device=%+v err=%v", device, err)
	}
	if device.Fingerprint != testFingerprint(t, testPubkeyBase64URL) {
		t.Fatalf("设备指纹不符: %q", device.Fingerprint)
	}
	if roles, err := env.repo.ListDeviceRoles(context.Background(), "d1"); err != nil || len(roles) != 1 || roles[0] != string(RoleApp) {
		t.Fatalf("首设备角色应为 [app]: %v, %v", roles, err)
	}
}

// TestRegisterDefaultNickname 覆盖昵称缺省值 `Pod 用户`（账号系统 v0.3 §3.1/§5）。
func TestRegisterDefaultNickname(t *testing.T) {
	env := newFakeEnv(t, nil)
	request := validRegisterRequest()
	request.Nickname = ""
	result, authErr := env.service.Register(context.Background(), request, "127.0.0.1")
	if authErr != nil {
		t.Fatalf("Register: %+v", authErr)
	}
	if result.Account.Nickname != DefaultNickname || DefaultNickname != "Pod 用户" {
		t.Fatalf("默认昵称应为 %q，实际 %q", DefaultNickname, result.Account.Nickname)
	}
}

// TestRegisterDefaultDeviceName 覆盖注册时服务端按 platform 分配默认设备名（客户端不再上传 name）：
// windows → Pod桌面端；android（大小写/首尾空白归一后）→ Pod移动端；缺省/未知平台 → Pod桌面端。
func TestRegisterDefaultDeviceName(t *testing.T) {
	cases := []struct {
		name         string
		platform     string
		wantName     string
		wantPlatform string // "" 表示落库 platform 为 NULL
	}{
		{"windows", "windows", DefaultDeviceNameDesktop, "windows"},
		{"android", "android", DefaultDeviceNameAndroid, "android"},
		{"android-trim-uppercase", "  AnDrOiD  ", DefaultDeviceNameAndroid, "android"},
		{"missing-platform", "", DefaultDeviceNameDesktop, ""},
		{"unknown-platform", "ios", DefaultDeviceNameDesktop, "other"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			env := newFakeEnv(t, nil)
			request := validRegisterRequest()
			request.Device.Platform = testCase.platform
			result, authErr := env.service.Register(context.Background(), request, "127.0.0.1")
			if authErr != nil {
				t.Fatalf("Register: %+v", authErr)
			}
			device, err := env.repo.GetDevice(context.Background(), result.AccountID, result.DeviceID)
			if err != nil {
				t.Fatalf("GetDevice: %v", err)
			}
			if device.Name != testCase.wantName {
				t.Fatalf("默认设备名 = %q，期望 %q", device.Name, testCase.wantName)
			}
			gotPlatform := ""
			if device.Platform != nil {
				gotPlatform = *device.Platform
			}
			if gotPlatform != testCase.wantPlatform {
				t.Fatalf("落库 platform = %q，期望 %q", gotPlatform, testCase.wantPlatform)
			}
		})
	}
}

// TestRegisterValidationOrder 覆盖字段规则与提示顺序（password 先于 nickname 等）。
func TestRegisterValidationOrder(t *testing.T) {
	cases := []struct {
		name     string
		mutate   func(*RegisterRequest)
		wantCode string
	}{
		{"password-too-short", func(req *RegisterRequest) { req.Password = "short" }, CodeInvalidPassword},
		{"password-leading-space", func(req *RegisterRequest) { req.Password = " correct-horse" }, CodeInvalidPassword},
		{"password-with-nul", func(req *RegisterRequest) { req.Password = "correct\x00horse" }, CodeInvalidPassword},
		{"nickname-too-long", func(req *RegisterRequest) { req.Nickname = strings.Repeat("长", 33) }, CodeInvalidNickname},
		{"pubkey-not-32-bytes", func(req *RegisterRequest) { req.Device.Pubkey = "AAAA" }, CodeInvalidPubkey},
		{"recovery-pubkey-invalid", func(req *RegisterRequest) { req.RecoveryPubkey = "AAAA" }, CodeInvalidRecoveryPubkey},
		{"recovery-proof-missing", func(req *RegisterRequest) { req.RecoveryProof = RecoveryProofInput{} }, CodeInvalidProof},
		{"recovery-proof-stale", func(req *RegisterRequest) {
			req.RecoveryProof.At = testClockMillis - recoveryProofWindowMS - 1
		}, CodeInvalidProof},
		{"recovery-proof-wrong-key", func(req *RegisterRequest) {
			// 用设备私钥替恢复私钥签名：结构合法但验签失败。
			req.RecoveryProof.Signature = signCanonical(privateKeyFromHexNoT(testSeedHex),
				CanonicalRecoveryProof(req.RecoveryPubkey, testClockMillis))
		}, CodeInvalidProof},
		{"password-before-nickname", func(req *RegisterRequest) {
			req.Password = "short"
			req.Nickname = strings.Repeat("长", 33)
		}, CodeInvalidPassword},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			env := newFakeEnv(t, nil)
			request := validRegisterRequest()
			testCase.mutate(&request)
			_, authErr := env.service.Register(context.Background(), request, "127.0.0.1")
			if authErr == nil || authErr.Code != testCase.wantCode {
				t.Fatalf("期望 %s，实际 %+v", testCase.wantCode, authErr)
			}
		})
	}
}

// TestRegisterAccountIDCollisionRetry 覆盖 accountId 唯一冲突重试：第一次撞上已有 ID，
// 换随机 ID 后成功（且已有账号不被覆盖）。
func TestRegisterAccountIDCollisionRetry(t *testing.T) {
	collisionRaw := bytes.Repeat([]byte{0x00}, accountIDRandomBytes)
	collisionID := encodeAccountID(collisionRaw)
	secondRaw := bytes.Repeat([]byte{0x01}, accountIDRandomBytes)
	secondID := encodeAccountID(secondRaw)
	if collisionID == secondID {
		t.Fatal("测试构造的两个 accountId 不应相同")
	}

	// 随机流（v0.4 注册不再生成恢复口令）：第一次 accountId 9B → 第二次 accountId 9B → token 32B。
	random := bytes.NewReader(concatBytes(
		collisionRaw,
		secondRaw,
		bytes.Repeat([]byte{0xBB}, SecretBytes),
	))
	env := newFakeEnv(t, func(options *ServiceOptions) { options.Random = random })
	now := env.clock.ms
	env.repo.seedAccount(&store.Account{ID: collisionID, Nickname: "已存在", CreatedAt: now})

	result, authErr := env.service.Register(context.Background(), validRegisterRequest(), "127.0.0.1")
	if authErr != nil {
		t.Fatalf("冲突重试后应注册成功: %+v", authErr)
	}
	if result.AccountID != secondID {
		t.Fatalf("accountId = %q，期望重试后的 %q", result.AccountID, secondID)
	}
	if existing, err := env.repo.GetAccount(context.Background(), collisionID); err != nil || existing.Nickname != "已存在" {
		t.Fatalf("已有账号不应被覆盖: %+v err=%v", existing, err)
	}
	if len(env.repo.accounts) != 2 {
		t.Fatalf("账号数 = %d，期望 2", len(env.repo.accounts))
	}
}

// TestRegisterAccountIDCollisionExhausted 覆盖连续 5 次冲突 → 500 internal（不无限重试）。
func TestRegisterAccountIDCollisionExhausted(t *testing.T) {
	collisionRaw := bytes.Repeat([]byte{0x7F}, accountIDRandomBytes)
	collisionID := encodeAccountID(collisionRaw)
	chunks := make([][]byte, 0, maxAccountIDAttempts)
	for attempt := 0; attempt < maxAccountIDAttempts; attempt++ {
		chunks = append(chunks, collisionRaw)
	}
	random := bytes.NewReader(concatBytes(chunks...))
	env := newFakeEnv(t, func(options *ServiceOptions) { options.Random = random })
	env.repo.seedAccount(&store.Account{ID: collisionID, Nickname: "已存在", CreatedAt: env.clock.ms})

	_, authErr := env.service.Register(context.Background(), validRegisterRequest(), "127.0.0.1")
	if authErr == nil || authErr.Code != CodeInternal {
		t.Fatalf("连续冲突应 500 internal，实际 %+v", authErr)
	}
	if len(env.repo.accounts) != 1 {
		t.Fatalf("不应创建新账号，实际 %d 个", len(env.repo.accounts))
	}
}

// TestGenerateAccountIDProperties 覆盖生成器的格式/字符集/唯一性（密码学随机由 crypto/rand 提供）。
func TestGenerateAccountIDProperties(t *testing.T) {
	seen := make(map[string]struct{}, 256)
	for index := 0; index < 256; index++ {
		id, err := GenerateAccountID(rand.Reader)
		if err != nil {
			t.Fatalf("GenerateAccountID: %v", err)
		}
		if !accountIDTestPattern.MatchString(id) || len(id) != AccountIDLength {
			t.Fatalf("accountId 格式不符: %q", id)
		}
		seen[id] = struct{}{}
	}
	if len(seen) < 250 {
		t.Fatalf("随机源应几乎不重复，实际去重后 %d/256", len(seen))
	}
	if _, ok := NormalizeAccountID("UPPER-Not-Valid"); ok {
		t.Fatal("非法 accountId 不应通过规范化")
	}
	normalized, ok := NormalizeAccountID("  ACC0000000001  ")
	if !ok || normalized != "acc0000000001" {
		t.Fatalf("accountId 应 trim+小写规范化: %q %v", normalized, ok)
	}
}

// TestRegisterGateModes 覆盖注册门禁三态（open/code/closed）。
func TestRegisterGateModes(t *testing.T) {
	t.Run("closed", func(t *testing.T) {
		env := newFakeEnv(t, func(options *ServiceOptions) {
			options.Config.RegistrationMode = config.ModeClosed
		})
		if _, authErr := env.service.Register(context.Background(), validRegisterRequest(), "127.0.0.1"); authErr == nil || authErr.Code != CodeRegistrationClosed {
			t.Fatalf("closed 应 403 registration_closed，实际 %+v", authErr)
		}
	})
	t.Run("code-wrong", func(t *testing.T) {
		env := newFakeEnv(t, func(options *ServiceOptions) {
			options.Config.RegistrationMode = config.ModeCode
			options.Config.InviteCode = "secret-invite"
		})
		if _, authErr := env.service.Register(context.Background(), validRegisterRequest(), "127.0.0.1"); authErr == nil || authErr.Code != CodeInvalidInviteCode {
			t.Fatalf("邀请码错应 403 invalid_invite_code，实际 %+v", authErr)
		}
	})
	t.Run("code-ok", func(t *testing.T) {
		env := newFakeEnv(t, func(options *ServiceOptions) {
			options.Config.RegistrationMode = config.ModeCode
			options.Config.InviteCode = "secret-invite"
		})
		request := validRegisterRequest()
		request.InviteCode = "secret-invite"
		if _, authErr := env.service.Register(context.Background(), request, "127.0.0.1"); authErr != nil {
			t.Fatalf("邀请码正确应成功: %+v", authErr)
		}
	})
}

// TestRegisterFirstAccountInvite 覆盖首启一次性邀请码：仅空库首个账号可用、用后失效。
func TestRegisterFirstAccountInvite(t *testing.T) {
	env := newFakeEnv(t, func(options *ServiceOptions) {
		options.Config.RegistrationMode = config.ModeCode
		options.Config.InviteCode = ""
		options.FirstInviteCode = "FIRST-CODE"
	})
	wrong := validRegisterRequest()
	wrong.InviteCode = "WRONG-CODE"
	if _, authErr := env.service.Register(context.Background(), wrong, "127.0.0.1"); authErr == nil || authErr.Code != CodeInvalidInviteCode {
		t.Fatalf("错误邀请码应 403 invalid_invite_code，实际 %+v", authErr)
	}

	first := validRegisterRequest()
	first.InviteCode = "FIRST-CODE"
	if _, authErr := env.service.Register(context.Background(), first, "127.0.0.1"); authErr != nil {
		t.Fatalf("首账号应接受一次性邀请码: %+v", authErr)
	}

	second := validRegisterRequest()
	second.Device.Pubkey = "PUAXw-hDiVqStwqnTRt-vJyYLM8uxJaMwM1V8Sr0Zgw"
	second.InviteCode = "FIRST-CODE"
	if _, authErr := env.service.Register(context.Background(), second, "127.0.0.1"); authErr == nil || authErr.Code != CodeInvalidInviteCode {
		t.Fatalf("一次性邀请码用后应失效，实际 %+v", authErr)
	}
}

// TestRegisterMaxAccounts 覆盖账号数上限（超限同 registration_closed）。
func TestRegisterMaxAccounts(t *testing.T) {
	env := newFakeEnv(t, func(options *ServiceOptions) {
		options.Config.MaxAccounts = 1
	})
	if _, authErr := env.service.Register(context.Background(), validRegisterRequest(), "127.0.0.1"); authErr != nil {
		t.Fatalf("首个账号应成功: %+v", authErr)
	}
	second := validRegisterRequest()
	second.Device.Pubkey = "PUAXw-hDiVqStwqnTRt-vJyYLM8uxJaMwM1V8Sr0Zgw"
	if _, authErr := env.service.Register(context.Background(), second, "127.0.0.1"); authErr == nil || authErr.Code != CodeRegistrationClosed {
		t.Fatalf("超账号上限应 403 registration_closed，实际 %+v", authErr)
	}
}

// TestRegisterRequiresPasswordHasher 覆盖未注入密码哈希器时 fail closed（500 internal）。
func TestRegisterRequiresPasswordHasher(t *testing.T) {
	env := newFakeEnv(t, func(options *ServiceOptions) {
		options.Config.RegistrationMode = config.ModeOpen
		options.Passwords = nil
	})
	if _, authErr := env.service.Register(context.Background(), validRegisterRequest(), "127.0.0.1"); authErr == nil || authErr.Code != CodeInternal {
		t.Fatalf("未注入 PasswordHasher 应 500 internal，实际 %+v", authErr)
	}
}

// TestRegisterRateLimitLast 覆盖注册限流在校验顺序最后：非法字段不消耗 IP 配额。
func TestRegisterRateLimitLast(t *testing.T) {
	env := newFakeEnv(t, func(options *ServiceOptions) {
		limits := DefaultRateLimits()
		limits.RegisterIP = 1
		options.Config.RateLimits = limits
	})
	// 5 次非法字段请求不触发限流（字段错误先于限流）。
	for index := 0; index < 5; index++ {
		request := validRegisterRequest()
		request.Password = "short"
		if _, authErr := env.service.Register(context.Background(), request, "127.0.0.1"); authErr == nil || authErr.Code != CodeInvalidPassword {
			t.Fatalf("非法密码应 400 invalid_password，实际 %+v", authErr)
		}
	}
	// 第 1 次合法注册成功。
	if _, authErr := env.service.Register(context.Background(), validRegisterRequest(), "127.0.0.1"); authErr != nil {
		t.Fatalf("首次合法注册应成功: %+v", authErr)
	}
	// 第 2 次合法注册 → 429（IP 1/日）。
	second := validRegisterRequest()
	second.Device.Pubkey = "PUAXw-hDiVqStwqnTRt-vJyYLM8uxJaMwM1V8Sr0Zgw"
	_, authErr := env.service.Register(context.Background(), second, "127.0.0.1")
	if authErr == nil || authErr.Code != CodeTooManyAttempts {
		t.Fatalf("第二次合法注册应 429，实际 %+v", authErr)
	}
	if authErr.RetryAfterMs == nil {
		t.Fatal("429 应带 retryAfterMs")
	}
}

// concatBytes 拼接多段字节（测试随机流构造用）。
func concatBytes(chunks ...[]byte) []byte {
	total := 0
	for _, chunk := range chunks {
		total += len(chunk)
	}
	joined := make([]byte, 0, total)
	for _, chunk := range chunks {
		joined = append(joined, chunk...)
	}
	return joined
}
