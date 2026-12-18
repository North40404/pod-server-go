package auth

// 本文件覆盖 v0.4 新设备/桥接入网 pending 与批准（登录系统 v0.4 §6）：
//
//	POST /auth/device-requests（创建 pending：proof + 可选密码）
//	GET  /auth/device-requests/{id}（轮询，X-Device-Request-Token）
//	GET  /auth/device-requests（app 老设备 pending 列表）
//	POST /auth/device-requests/{id}/approve | reject（app token + 设备签名 / 拒绝）
//
// 使用真实临时 SQLite（device_requests 复合事务由 store 实现），复用 account_test.go 的 accountEnv。

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"strings"
	"testing"

	"pod-server-go/internal/store"
)

// assertNoDeviceRequestCode 断言 device-request 的结果/状态 JSON 不含 code 字段。
func assertNoDeviceRequestCode(t *testing.T, label string, value any) {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("%s json.Marshal: %v", label, err)
	}
	if strings.Contains(string(raw), `"code"`) {
		t.Fatalf("%s 不应再输出 code 字段: %s", label, raw)
	}
}

// newDeviceKeys 生成一把新的设备密钥对（新设备/桥接在测试中的自签身份）。
func newDeviceKeys(t *testing.T) (ed25519.PrivateKey, string) {
	t.Helper()
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("ed25519.GenerateKey: %v", err)
	}
	return privateKey, EncodePublicKey(publicKey)
}

// createPending 用新设备私钥自签 pod-v4-device-request 并创建 pending。
func (env *accountEnv) createPending(t *testing.T, privateKey ed25519.PrivateKey, pubkey string,
	roles []string, password, deviceName string) *DeviceRequestCreateResult {
	t.Helper()
	at := env.clock.ms
	canonical, authErr := CanonicalDeviceRequest("acc0000000001", roles, pubkey, at)
	if authErr != nil {
		t.Fatalf("CanonicalDeviceRequest: %+v", authErr)
	}
	result, authErr := env.service.CreateDeviceRequest(context.Background(), DeviceRequestCreateRequest{
		AccountID: "acc0000000001",
		Password:  password,
		Roles:     roles,
		Device: DeviceRequestDeviceInput{
			Pubkey:   pubkey,
			Name:     deviceName,
			Platform: "android",
		},
		Proof: RecoveryProofInput{At: at, Signature: signCanonical(privateKey, canonical)},
	}, "127.0.0.1")
	if authErr != nil {
		t.Fatalf("CreateDeviceRequest: %+v", authErr)
	}
	return result
}

// approveRequest 构造 app 设备 d1 的批准请求（老设备私钥签 pod-v4-approve-device）。
func (env *accountEnv) approveRequest(t *testing.T, requestID, newDevicePubkey, fingerprint string,
	roles []string) DeviceRequestApproveRequest {
	t.Helper()
	at := env.clock.ms
	canonical, authErr := CanonicalApproveDevice("acc0000000001", requestID, newDevicePubkey, fingerprint, roles, at)
	if authErr != nil {
		t.Fatalf("CanonicalApproveDevice: %+v", authErr)
	}
	return DeviceRequestApproveRequest{
		At:        at,
		Signature: signCanonical(privateKeyFromHex(t, testSeedHex), canonical),
	}
}

// TestCreateDeviceRequestHappyPath 覆盖创建 pending 的响应字段、轮询与老设备列表。
func TestCreateDeviceRequestHappyPath(t *testing.T) {
	env := newAccountEnv(t)
	ctx := context.Background()
	newKey, newPubkey := newDeviceKeys(t)

	created := env.createPending(t, newKey, newPubkey, []string{string(RoleApp)}, testExistingPassword, "新手机")
	if !strings.HasPrefix(created.RequestID, "dr") || !LooksLikeDeviceID(created.DeviceID) {
		t.Fatalf("requestId/deviceId 形态不符: %+v", created)
	}
	if len(created.RequestToken) != 22 {
		t.Fatalf("requestToken 应为 128-bit/22 字符，实际 %d", len(created.RequestToken))
	}
	if created.Fingerprint != testFingerprint(t, newPubkey) {
		t.Fatalf("指纹应由服务端从公钥计算: %q", created.Fingerprint)
	}
	if len(created.Roles) != 1 || created.Roles[0] != string(RoleApp) {
		t.Fatalf("roles 不符: %+v", created)
	}
	assertNoDeviceRequestCode(t, "create result", created)
	if created.ExpiresAt != env.clock.ms+DeviceRequestTTL {
		t.Fatalf("expiresAt 应为 now+10min，实际 %d", created.ExpiresAt)
	}
	// 只存 requestToken 的 sha256：库里应能按摘要查到、且不是明文。
	request, err := store.GetDeviceRequest(ctx, env.db, "acc0000000001", created.RequestID)
	if err != nil {
		t.Fatalf("GetDeviceRequest: %v", err)
	}
	if request.RequestTokenHash == created.RequestToken || request.RequestTokenHash != TokenDigest(created.RequestToken) {
		t.Fatalf("requestToken 只应存 sha256 摘要: %q", request.RequestTokenHash)
	}
	if request.State != "pending" || request.Pubkey != newPubkey || request.Fingerprint != created.Fingerprint {
		t.Fatalf("pending 行字段不符: %+v", request)
	}

	// 轮询 pending：状态 + deviceId。
	polled, authErr := env.service.PollDeviceRequest(ctx, created.RequestID, created.RequestToken)
	if authErr != nil {
		t.Fatalf("PollDeviceRequest: %+v", authErr)
	}
	if polled.State != "pending" || polled.DeviceID != created.DeviceID || polled.NewDevicePubkey != newPubkey {
		t.Fatalf("轮询响应不符: %+v", polled)
	}
	assertNoDeviceRequestCode(t, "poll pending result", polled)

	// 老设备 pending 列表（app token）：不返回 requestToken，但带 newDevicePubkey/fingerprint。
	requests, authErr := env.service.ListDeviceRequests(ctx, appPrincipal("acc0000000001", "d1"))
	if authErr != nil {
		t.Fatalf("ListDeviceRequests: %+v", authErr)
	}
	if len(requests) != 1 || requests[0].RequestID != created.RequestID ||
		requests[0].Fingerprint != created.Fingerprint || requests[0].State != "pending" {
		t.Fatalf("pending 列表不符: %+v", requests)
	}
	assertNoDeviceRequestCode(t, "pending list result", requests)
}

// TestDeviceRequestDefaultDeviceName 覆盖 pending 新设备默认名：Name 可省/空白 → 按 platform 分配
// 服务端默认名（android → Pod移动端；windows/缺省/未知 → Pod桌面端）；轮询/列表/批准后的设备行一致。
func TestDeviceRequestDefaultDeviceName(t *testing.T) {
	cases := []struct {
		name         string
		platform     string
		nameInput    string
		wantName     string
		wantPlatform string // "" 表示落库 platform 为 NULL
	}{
		{"android-omitted", "android", "", DefaultDeviceNameAndroid, "android"},
		{"android-blank", "android", "   ", DefaultDeviceNameAndroid, "android"},
		{"windows-omitted", "windows", "", DefaultDeviceNameDesktop, "windows"},
		{"missing-platform", "", "", DefaultDeviceNameDesktop, ""},
		{"unknown-platform", "ios", "", DefaultDeviceNameDesktop, "other"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			env := newAccountEnv(t)
			ctx := context.Background()
			var events []Event
			env.service.emit = func(event Event) { events = append(events, event) }
			key, pubkey := newDeviceKeys(t)
			roles := []string{string(RoleHarness)}
			canonical, authErr := CanonicalDeviceRequest("acc0000000001", roles, pubkey, env.clock.ms)
			if authErr != nil {
				t.Fatalf("CanonicalDeviceRequest: %+v", authErr)
			}
			created, authErr := env.service.CreateDeviceRequest(ctx, DeviceRequestCreateRequest{
				AccountID: "acc0000000001",
				Roles:     roles,
				Device: DeviceRequestDeviceInput{
					Pubkey: pubkey, Name: testCase.nameInput, Platform: testCase.platform,
				},
				Proof: RecoveryProofInput{At: env.clock.ms, Signature: signCanonical(key, canonical)},
			}, "127.0.0.1")
			if authErr != nil {
				t.Fatalf("CreateDeviceRequest: %+v", authErr)
			}
			createdEvent := false
			for _, event := range events {
				if event.Kind == EventDeviceRequestCreated && event.DeviceRequest != nil {
					createdEvent = true
					if event.DeviceRequest.DeviceName != testCase.wantName {
						t.Fatalf("created 事件 DeviceName = %q，期望 %q", event.DeviceRequest.DeviceName, testCase.wantName)
					}
				}
			}
			if !createdEvent {
				t.Fatalf("应发出 device_request created 事件: %+v", events)
			}
			stored, err := store.GetDeviceRequest(ctx, env.db, "acc0000000001", created.RequestID)
			if err != nil {
				t.Fatalf("GetDeviceRequest: %v", err)
			}
			if stored.Name != testCase.wantName {
				t.Fatalf("pending 落库 deviceName = %q，期望 %q", stored.Name, testCase.wantName)
			}
			polled, authErr := env.service.PollDeviceRequest(ctx, created.RequestID, created.RequestToken)
			if authErr != nil {
				t.Fatalf("PollDeviceRequest: %+v", authErr)
			}
			if polled.DeviceName != testCase.wantName {
				t.Fatalf("轮询 deviceName = %q，期望 %q", polled.DeviceName, testCase.wantName)
			}
			gotPlatform := ""
			if polled.Platform != nil {
				gotPlatform = *polled.Platform
			}
			if gotPlatform != testCase.wantPlatform {
				t.Fatalf("轮询 platform = %q，期望 %q", gotPlatform, testCase.wantPlatform)
			}
			pending, authErr := env.service.ListDeviceRequests(ctx, appPrincipal("acc0000000001", "d1"))
			if authErr != nil {
				t.Fatalf("ListDeviceRequests: %+v", authErr)
			}
			if len(pending) != 1 || pending[0].DeviceName != testCase.wantName {
				t.Fatalf("pending 列表 deviceName 不符: %+v", pending)
			}
			approved, authErr := env.service.ApproveDeviceRequest(ctx,
				appPrincipal("acc0000000001", "d1"), created.RequestID,
				env.approveRequest(t, created.RequestID, pubkey, created.Fingerprint, roles))
			if authErr != nil {
				t.Fatalf("ApproveDeviceRequest: %+v", authErr)
			}
			resolvedEvent := false
			for _, event := range events {
				if event.Kind == EventDeviceRequestResolved && event.DeviceRequest != nil && event.DeviceRequest.State == "approved" {
					resolvedEvent = true
					if event.DeviceRequest.DeviceName != testCase.wantName {
						t.Fatalf("resolved 事件 DeviceName = %q，期望 %q", event.DeviceRequest.DeviceName, testCase.wantName)
					}
				}
			}
			if !resolvedEvent {
				t.Fatalf("应发出 device_request resolved 事件: %+v", events)
			}
			device, err := store.GetDevice(ctx, env.db, "acc0000000001", approved.DeviceID)
			if err != nil {
				t.Fatalf("GetDevice: %v", err)
			}
			if device.Name != testCase.wantName {
				t.Fatalf("批准后设备名 = %q，期望 %q", device.Name, testCase.wantName)
			}
			gotPlatform = ""
			if device.Platform != nil {
				gotPlatform = *device.Platform
			}
			if gotPlatform != testCase.wantPlatform {
				t.Fatalf("批准后 platform = %q，期望 %q", gotPlatform, testCase.wantPlatform)
			}
		})
	}
}

// TestCreateDeviceRequestValidation 覆盖创建 pending 的入参/凭证校验（v0.4 §6.1）。
func TestCreateDeviceRequestValidation(t *testing.T) {
	env := newAccountEnv(t)
	ctx := context.Background()

	// 非法 accountId（先于密码校验，防枚举）。
	badAccountKey, badAccountPubkey := newDeviceKeys(t)
	if _, authErr := env.service.CreateDeviceRequest(ctx, DeviceRequestCreateRequest{
		AccountID: "u1", Roles: []string{string(RoleHarness)},
		Device: DeviceRequestDeviceInput{Pubkey: badAccountPubkey, Name: "x"},
		Proof:  RecoveryProofInput{At: env.clock.ms, Signature: strings.Repeat("A", SignatureLength)},
	}, "127.0.0.1"); authErr == nil || authErr.Code != CodeInvalidCredentials {
		t.Fatalf("非法 accountId 应 401 invalid_credentials，实际 %+v", authErr)
	}
	_ = badAccountKey

	// roles 非法/为空。
	for _, roles := range [][]string{{}, {"admin"}, {string(RoleApp), "admin"}} {
		key, pubkey := newDeviceKeys(t)
		if _, authErr := env.service.CreateDeviceRequest(ctx, DeviceRequestCreateRequest{
			AccountID: "acc0000000001", Password: testExistingPassword, Roles: roles,
			Device: DeviceRequestDeviceInput{Pubkey: pubkey, Name: "x"},
		}, "127.0.0.1"); authErr == nil || authErr.Code != CodeInvalidRoles {
			t.Fatalf("非法 roles %v 应 400 invalid_roles，实际 %+v", roles, authErr)
		}
		_ = key
	}

	// 含 app 时密码必填/必须正确（失败统一 401 invalid_credentials）。
	appKey, appPubkey := newDeviceKeys(t)
	canonical, authErr := CanonicalDeviceRequest("acc0000000001", []string{string(RoleApp)}, appPubkey, env.clock.ms)
	if authErr != nil {
		t.Fatalf("CanonicalDeviceRequest: %+v", authErr)
	}
	proof := RecoveryProofInput{At: env.clock.ms, Signature: signCanonical(appKey, canonical)}
	if _, authErr := env.service.CreateDeviceRequest(ctx, DeviceRequestCreateRequest{
		AccountID: "acc0000000001", Roles: []string{string(RoleApp)},
		Device: DeviceRequestDeviceInput{Pubkey: appPubkey, Name: "新手机"},
		Proof:  proof,
	}, "127.0.0.1"); authErr == nil || authErr.Code != CodeInvalidCredentials {
		t.Fatalf("缺 app 密码应 401 invalid_credentials，实际 %+v", authErr)
	}
	if _, authErr := env.service.CreateDeviceRequest(ctx, DeviceRequestCreateRequest{
		AccountID: "acc0000000001", Password: "wrong-password", Roles: []string{string(RoleApp)},
		Device: DeviceRequestDeviceInput{Pubkey: appPubkey, Name: "新手机"}, Proof: proof,
	}, "127.0.0.1"); authErr == nil || authErr.Code != CodeInvalidCredentials {
		t.Fatalf("app 密码错应 401 invalid_credentials，实际 %+v", authErr)
	}

	// 纯 harness 不需要密码；但 proof 必须由新设备私钥签（错 key/过期 at → 400 invalid_proof）。
	harnessKey, harnessPubkey := newDeviceKeys(t)
	harnessCanonical, authErr := CanonicalDeviceRequest("acc0000000001", []string{string(RoleHarness)}, harnessPubkey, env.clock.ms)
	if authErr != nil {
		t.Fatalf("CanonicalDeviceRequest: %+v", authErr)
	}
	wrongKey, _ := newDeviceKeys(t)
	if _, authErr := env.service.CreateDeviceRequest(ctx, DeviceRequestCreateRequest{
		AccountID: "acc0000000001", Roles: []string{string(RoleHarness)},
		Device: DeviceRequestDeviceInput{Pubkey: harnessPubkey, Name: "桥接"},
		Proof:  RecoveryProofInput{At: env.clock.ms, Signature: signCanonical(wrongKey, harnessCanonical)},
	}, "127.0.0.1"); authErr == nil || authErr.Code != CodeInvalidProof {
		t.Fatalf("错误 proof 应 400 invalid_proof，实际 %+v", authErr)
	}
	if _, authErr := env.service.CreateDeviceRequest(ctx, DeviceRequestCreateRequest{
		AccountID: "acc0000000001", Roles: []string{string(RoleHarness)},
		Device: DeviceRequestDeviceInput{Pubkey: harnessPubkey, Name: "桥接"},
		Proof: RecoveryProofInput{
			At:        env.clock.ms - recoveryProofWindowMS - 1,
			Signature: signCanonical(harnessKey, harnessCanonical),
		},
	}, "127.0.0.1"); authErr == nil || authErr.Code != CodeInvalidProof {
		t.Fatalf("过期 proof 应 400 invalid_proof，实际 %+v", authErr)
	}
	// 非空设备名仍沿用既有校验：超过 32 字符 → 400 invalid_device_name（空/缺省改为服务端默认名）。
	if _, authErr := env.service.CreateDeviceRequest(ctx, DeviceRequestCreateRequest{
		AccountID: "acc0000000001", Roles: []string{string(RoleHarness)},
		Device: DeviceRequestDeviceInput{Pubkey: harnessPubkey, Name: strings.Repeat("长", 33)},
		Proof:  RecoveryProofInput{At: env.clock.ms, Signature: signCanonical(harnessKey, harnessCanonical)},
	}, "127.0.0.1"); authErr == nil || authErr.Code != CodeInvalidDeviceName {
		t.Fatalf("超长设备名应 400 invalid_device_name，实际 %+v", authErr)
	}
}

// TestDeviceRequestIdempotentRecreate 覆盖同账号同公钥重复创建：幂等返回同一 requestId/deviceId，
// 并重新生成 requestToken（旧 token 立即失效，v0.4 §6.1）。
func TestDeviceRequestIdempotentRecreate(t *testing.T) {
	env := newAccountEnv(t)
	ctx := context.Background()
	newKey, newPubkey := newDeviceKeys(t)

	first := env.createPending(t, newKey, newPubkey, []string{string(RoleApp)}, testExistingPassword, "新手机")
	second := env.createPending(t, newKey, newPubkey, []string{string(RoleApp)}, testExistingPassword, "新手机")
	if second.RequestID != first.RequestID || second.DeviceID != first.DeviceID {
		t.Fatalf("重复创建应幂等返回同一 request/device: first=%+v second=%+v", first, second)
	}
	if second.RequestToken == first.RequestToken {
		t.Fatal("幂等重取应重新生成 requestToken")
	}
	if _, authErr := env.service.PollDeviceRequest(ctx, first.RequestID, first.RequestToken); authErr == nil || authErr.Code != CodeDeviceRequestNotFound {
		t.Fatalf("旧 requestToken 应立即失效（404），实际 %+v", authErr)
	}
	if _, authErr := env.service.PollDeviceRequest(ctx, second.RequestID, second.RequestToken); authErr != nil {
		t.Fatalf("新 requestToken 应可用: %+v", authErr)
	}

	// 同账号同公钥但 roles 不一致 → 409 device_request_exists。
	mismatchRoles := []string{string(RoleApp), string(RoleHarness)}
	appCanonical, authErr := CanonicalDeviceRequest("acc0000000001", mismatchRoles, newPubkey, env.clock.ms)
	if authErr != nil {
		t.Fatalf("CanonicalDeviceRequest: %+v", authErr)
	}
	if _, authErr := env.service.CreateDeviceRequest(ctx, DeviceRequestCreateRequest{
		AccountID: "acc0000000001", Password: testExistingPassword, Roles: mismatchRoles,
		Device: DeviceRequestDeviceInput{Pubkey: newPubkey, Name: "新手机"},
		Proof:  RecoveryProofInput{At: env.clock.ms, Signature: signCanonical(newKey, appCanonical)},
	}, "127.0.0.1"); authErr == nil || authErr.Code != CodeDeviceRequestExists {
		t.Fatalf("roles 不一致应 409 device_request_exists，实际 %+v", authErr)
	}
}

// TestDeviceRequestPendingLimit 覆盖同账号 pending 上限（≤2，v0.4 §6.1）。
func TestDeviceRequestPendingLimit(t *testing.T) {
	env := newAccountEnv(t)
	for index := 0; index < deviceRequestsPerAccount; index++ {
		key, pubkey := newDeviceKeys(t)
		env.createPending(t, key, pubkey, []string{string(RoleHarness)}, "", "桥接")
	}
	key, pubkey := newDeviceKeys(t)
	canonical, authErr := CanonicalDeviceRequest("acc0000000001", []string{string(RoleHarness)}, pubkey, env.clock.ms)
	if authErr != nil {
		t.Fatalf("CanonicalDeviceRequest: %+v", authErr)
	}
	_, authErr = env.service.CreateDeviceRequest(context.Background(), DeviceRequestCreateRequest{
		AccountID: "acc0000000001", Roles: []string{string(RoleHarness)},
		Device: DeviceRequestDeviceInput{Pubkey: pubkey, Name: "第三个桥接"},
		Proof:  RecoveryProofInput{At: env.clock.ms, Signature: signCanonical(key, canonical)},
	}, "127.0.0.1")
	if authErr == nil || authErr.Code != CodeDeviceRequestExists {
		t.Fatalf("超 pending 上限应 409 device_request_exists，实际 %+v", authErr)
	}
}

// TestPollDeviceRequestNotFound 覆盖轮询的 404 语义（缺/错 token、跨 requestId、未知 request）。
func TestPollDeviceRequestNotFound(t *testing.T) {
	env := newAccountEnv(t)
	ctx := context.Background()
	newKey, newPubkey := newDeviceKeys(t)
	created := env.createPending(t, newKey, newPubkey, []string{string(RoleApp)}, testExistingPassword, "新手机")

	for name, token := range map[string]string{
		"empty":  "",
		"wrong":  strings.Repeat("x", 22),
		"digest": TokenDigest(created.RequestToken),
	} {
		if _, authErr := env.service.PollDeviceRequest(ctx, created.RequestID, token); authErr == nil || authErr.Code != CodeDeviceRequestNotFound {
			t.Fatalf("%s token 应 404 device_request_not_found，实际 %+v", name, authErr)
		}
	}
	if _, authErr := env.service.PollDeviceRequest(ctx, "dr999", created.RequestToken); authErr == nil || authErr.Code != CodeDeviceRequestNotFound {
		t.Fatalf("requestId 不匹配应 404，实际 %+v", authErr)
	}
}

// TestPollExpiredDeviceRequest 覆盖 TTL 到期后轮询为 expired（v0.4 §6.1：pending TTL 10min）。
func TestPollExpiredDeviceRequest(t *testing.T) {
	env := newAccountEnv(t)
	ctx := context.Background()
	newKey, newPubkey := newDeviceKeys(t)
	created := env.createPending(t, newKey, newPubkey, []string{string(RoleApp)}, testExistingPassword, "新手机")

	env.clock.Advance(DeviceRequestTTL)
	polled, authErr := env.service.PollDeviceRequest(ctx, created.RequestID, created.RequestToken)
	if authErr != nil {
		t.Fatalf("PollDeviceRequest: %+v", authErr)
	}
	if polled.State != "expired" {
		t.Fatalf("到期后应 expired，实际 %q", polled.State)
	}
	// 老设备列表里的同一条记录应为 expired（当前实现保留刚过期的行并标记状态，便于 UI 兜底）。
	requests, authErr := env.service.ListDeviceRequests(ctx, appPrincipal("acc0000000001", "d1"))
	if authErr != nil {
		t.Fatalf("ListDeviceRequests: %+v", authErr)
	}
	for _, request := range requests {
		if request.State == "pending" {
			t.Fatalf("到期后不应再返回 pending 状态: %+v", requests)
		}
	}
}

// TestApproveDeviceRequest 覆盖批准链路：错误签名 → 401；批准 → 轮询 approved → 新设备可登录 app。
func TestApproveDeviceRequest(t *testing.T) {
	env := newAccountEnv(t)
	ctx := context.Background()
	newKey, newPubkey := newDeviceKeys(t)
	created := env.createPending(t, newKey, newPubkey, []string{string(RoleApp)}, testExistingPassword, "新手机")
	fingerprint := created.Fingerprint
	principal := appPrincipal("acc0000000001", "d1")

	// 错误签名（用新设备私钥签批准 canonical）→ 401 invalid_credentials。
	at := env.clock.ms
	canonical, authErr := CanonicalApproveDevice("acc0000000001", created.RequestID, newPubkey, fingerprint, created.Roles, at)
	if authErr != nil {
		t.Fatalf("CanonicalApproveDevice: %+v", authErr)
	}
	_, authErr = env.service.ApproveDeviceRequest(ctx, principal, created.RequestID, DeviceRequestApproveRequest{
		At: at, Signature: signCanonical(newKey, canonical),
	})
	if authErr == nil || authErr.Code != CodeInvalidCredentials {
		t.Fatalf("错误批准签名应 401 invalid_credentials，实际 %+v", authErr)
	}
	// 批准 canonical 的 at 必须在服务端时间 ±120s（v0.4 §6.4）。
	stale := env.approveRequest(t, created.RequestID, newPubkey, fingerprint, created.Roles)
	stale.At = env.clock.ms - recoveryProofWindowMS - 1
	if _, authErr := env.service.ApproveDeviceRequest(ctx, principal, created.RequestID, stale); authErr == nil || authErr.Code != CodeInvalidProof {
		t.Fatalf("批准 at 超窗应 400 invalid_proof，实际 %+v", authErr)
	}

	// 正确批准：老设备 d1（app 角色）签名。
	approved, authErr := env.service.ApproveDeviceRequest(ctx, principal, created.RequestID,
		env.approveRequest(t, created.RequestID, newPubkey, fingerprint, created.Roles))
	if authErr != nil {
		t.Fatalf("ApproveDeviceRequest: %+v", authErr)
	}
	if approved.State != "approved" || approved.RequestID != created.RequestID || approved.DeviceID != created.DeviceID {
		t.Fatalf("批准响应不符: %+v", approved)
	}
	// 已批准再批准：幂等 200，返回同一 deviceId（v0.4 §6.4）。
	again, authErr := env.service.ApproveDeviceRequest(ctx, principal, created.RequestID,
		env.approveRequest(t, created.RequestID, newPubkey, fingerprint, created.Roles))
	if authErr != nil || again.DeviceID != created.DeviceID || again.State != "approved" {
		t.Fatalf("已批准再批准应幂等 200，实际 %+v / %+v", again, authErr)
	}

	// 新设备轮询得到 approved + deviceId（无需 old token）。
	polled, authErr := env.service.PollDeviceRequest(ctx, created.RequestID, created.RequestToken)
	if authErr != nil {
		t.Fatalf("PollDeviceRequest: %+v", authErr)
	}
	if polled.State != "approved" || polled.DeviceID != created.DeviceID {
		t.Fatalf("批准后轮询应 approved: %+v", polled)
	}
	// 新设备此刻可用自己的 deviceId 走 challenge/login，获得 app token。
	env.clock.Advance(1_000)
	login := env.loginWithNewDevice(t, newKey, created.DeviceID)
	if login.DeviceID != created.DeviceID || login.Role != RoleApp {
		t.Fatalf("新设备登录结果不符: %+v", login)
	}
	// 设备行已建立并授予 app 角色，指纹一致。
	if roles, err := store.ListDeviceRoles(ctx, env.db, created.DeviceID); err != nil || len(roles) != 1 || roles[0] != string(RoleApp) {
		t.Fatalf("批准后设备角色应为 [app]: %v, %v", roles, err)
	}
}

// loginWithNewDevice 用新设备私钥走 challenge + v4 签名登录。
func (env *accountEnv) loginWithNewDevice(t *testing.T, privateKey ed25519.PrivateKey, deviceID string) *LoginResult {
	t.Helper()
	challenge, authErr := env.service.Challenge(context.Background(),
		ChallengeRequest{AccountID: "acc0000000001", DeviceID: deviceID}, "127.0.0.1")
	if authErr != nil {
		t.Fatalf("Challenge: %+v", authErr)
	}
	result, authErr := env.service.Login(context.Background(), LoginRequest{
		AccountID: "acc0000000001",
		DeviceID:  deviceID,
		Nonce:     challenge.Nonce,
		At:        challenge.At,
		Signature: signLoginV4(privateKey, "acc0000000001", deviceID, RoleApp, challenge.Nonce, challenge.At),
		Role:      string(RoleApp),
	}, "127.0.0.1")
	if authErr != nil {
		t.Fatalf("新设备 Login: %+v", authErr)
	}
	return result
}

// TestRejectDeviceRequest 覆盖拒绝链路与终态边界。
func TestRejectDeviceRequest(t *testing.T) {
	env := newAccountEnv(t)
	ctx := context.Background()
	newKey, newPubkey := newDeviceKeys(t)
	created := env.createPending(t, newKey, newPubkey, []string{string(RoleHarness)}, "", "桥接")
	principal := appPrincipal("acc0000000001", "d1")

	// harness token 不能批准/拒绝（403 forbidden_role）。
	if authErr := env.service.RejectDeviceRequest(ctx,
		&Principal{AccountID: "acc0000000001", DeviceID: "d1", Role: RoleHarness},
		created.RequestID, DeviceRequestRejectRequest{Reason: "不认识的设备"}); authErr == nil || authErr.Code != CodeForbiddenRole {
		t.Fatalf("harness 拒绝应 403 forbidden_role，实际 %+v", authErr)
	}

	if authErr := env.service.RejectDeviceRequest(ctx, principal, created.RequestID,
		DeviceRequestRejectRequest{Reason: "不认识的设备"}); authErr != nil {
		t.Fatalf("RejectDeviceRequest: %+v", authErr)
	}
	// 新设备轮询 rejected。
	polled, authErr := env.service.PollDeviceRequest(ctx, created.RequestID, created.RequestToken)
	if authErr != nil {
		t.Fatalf("PollDeviceRequest: %+v", authErr)
	}
	if polled.State != "rejected" {
		t.Fatalf("拒绝后轮询应 rejected，实际 %q", polled.State)
	}
	// 已拒绝再拒绝：幂等 200（v0.4 §6.4）。
	if authErr := env.service.RejectDeviceRequest(ctx, principal, created.RequestID,
		DeviceRequestRejectRequest{}); authErr != nil {
		t.Fatalf("已拒绝再拒绝应幂等 200，实际 %+v", authErr)
	}
	// 已拒绝再批准 → 409。
	if _, authErr := env.service.ApproveDeviceRequest(ctx, principal, created.RequestID,
		env.approveRequest(t, created.RequestID, newPubkey, created.Fingerprint, created.Roles)); authErr == nil || authErr.Code != CodeDeviceRequestAlreadyResolved {
		t.Fatalf("已拒绝再批准应 409，实际 %+v", authErr)
	}
	// 未知 requestId → 404。
	if authErr := env.service.RejectDeviceRequest(ctx, principal, "dr999", DeviceRequestRejectRequest{}); authErr == nil || authErr.Code != CodeDeviceRequestNotFound {
		t.Fatalf("未知 request 应 404 device_request_not_found，实际 %+v", authErr)
	}
}

// TestApproveDeviceRequestForbidden 覆盖批准者必须是 trusted app 设备。
func TestApproveDeviceRequestForbidden(t *testing.T) {
	env := newAccountEnv(t)
	ctx := context.Background()
	newKey, newPubkey := newDeviceKeys(t)
	created := env.createPending(t, newKey, newPubkey, []string{string(RoleApp)}, testExistingPassword, "新手机")

	if _, authErr := env.service.ApproveDeviceRequest(ctx,
		&Principal{AccountID: "acc0000000001", DeviceID: "d1", Role: RoleHarness},
		created.RequestID, env.approveRequest(t, created.RequestID, newPubkey, created.Fingerprint, created.Roles)); authErr == nil || authErr.Code != CodeForbiddenRole {
		t.Fatalf("harness 批准应 403 forbidden_role，实际 %+v", authErr)
	}
	// app token 但设备不属于该账号 → 403 forbidden_device。
	if _, authErr := env.service.ApproveDeviceRequest(ctx,
		&Principal{AccountID: "acc0000000001", DeviceID: "d99", Role: RoleApp},
		created.RequestID, env.approveRequest(t, created.RequestID, newPubkey, created.Fingerprint, created.Roles)); authErr == nil || authErr.Code != CodeForbiddenDevice {
		t.Fatalf("非本账号设备批准应 403 forbidden_device，实际 %+v", authErr)
	}
}

// tryCreatePending 发起一次 pending 创建并直接返回服务层结果/错误（负向用例断言 409 用）。
func (env *accountEnv) tryCreatePending(t *testing.T, privateKey ed25519.PrivateKey, pubkey string,
	roles []string, password, deviceName string) (*DeviceRequestCreateResult, *Error) {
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
			Name:     deviceName,
			Platform: "android",
		},
		Proof: RecoveryProofInput{At: at, Signature: signCanonical(privateKey, canonical)},
	}, "127.0.0.1")
}

// TestDeviceRequestExpiredPendingReleasesQuota 回归（M2 EX-4）：
// pending 过期后必须先在 begin 的同事务内落 expired，不再占用「同账号 pending ≤2」配额，
// 否则累计 2 条过期/本地取消后的旧行会让新 begin 永久 409 device_request_exists。
// 同时确认：未过期时 2 条上限仍生效；过期行 poll/approve 保持既有语义（不扩范围）。
func TestDeviceRequestExpiredPendingReleasesQuota(t *testing.T) {
	env := newAccountEnv(t)
	ctx := context.Background()
	principal := appPrincipal("acc0000000001", "d1")
	// 本用例只验证 pending 配额/过期释放：把新的纯 harness IP 限流放宽，限流本身另测。
	env.service.cfg.RateLimits.DeviceRequestCreateHarnessIP = 100

	// 两条未过期 pending 占满配额（上限 2）；此时第三条仍应 409（未过期上限不放松）。
	firstKey, firstPubkey := newDeviceKeys(t)
	secondKey, secondPubkey := newDeviceKeys(t)
	first := env.createPending(t, firstKey, firstPubkey, []string{string(RoleHarness)}, "", "桥接 A")
	second := env.createPending(t, secondKey, secondPubkey, []string{string(RoleHarness)}, "", "桥接 B")
	blockedKey, blockedPubkey := newDeviceKeys(t)
	if _, authErr := env.tryCreatePending(t, blockedKey, blockedPubkey, []string{string(RoleHarness)}, "", "桥接 X"); authErr == nil || authErr.Code != CodeDeviceRequestExists {
		t.Fatalf("未过期 2 条 pending 时第三条应 409 device_request_exists，实际 %+v", authErr)
	}

	// 推进时钟到 TTL 边界：store 以 expires_at <= now 为过期，两条 pending 同时到期。
	env.clock.Advance(DeviceRequestTTL)
	expiredAt := env.clock.ms

	// 过期后新 begin 成功（回归点：修复前这里会 409 device_request_exists）。
	thirdKey, thirdPubkey := newDeviceKeys(t)
	third := env.createPending(t, thirdKey, thirdPubkey, []string{string(RoleHarness)}, "", "桥接 C")
	if third.RequestID == first.RequestID || third.RequestID == second.RequestID {
		t.Fatalf("过期后重新 begin 应得到新 requestId：third=%s first=%s second=%s", third.RequestID, first.RequestID, second.RequestID)
	}
	if third.ExpiresAt != expiredAt+DeviceRequestTTL {
		t.Fatalf("新 pending 的 expiresAt 应为 now+TTL=%d，实际 %d", expiredAt+DeviceRequestTTL, third.ExpiresAt)
	}

	// 两条过期行已在同一事务落 expired（含 resolved_at）；旧 request 的 poll/approve 保持既有语义。
	for _, old := range []struct {
		created *DeviceRequestCreateResult
		pubkey  string
	}{{first, firstPubkey}, {second, secondPubkey}} {
		row, err := store.GetDeviceRequest(ctx, env.db, "acc0000000001", old.created.RequestID)
		if err != nil || row.State != "expired" || row.ResolvedAt == nil || *row.ResolvedAt != expiredAt {
			t.Fatalf("旧 pending %s 应同事务落 expired(resolved_at=%d)：row=%+v err=%v", old.created.RequestID, expiredAt, row, err)
		}
		// 轮询旧 request：既有读时语义 → 200 且 state=expired（不因落库而变成 404）。
		polled, authErr := env.service.PollDeviceRequest(ctx, old.created.RequestID, old.created.RequestToken)
		if authErr != nil || polled.State != "expired" || polled.RequestID != old.created.RequestID {
			t.Fatalf("过期清理后轮询旧 request 应 state=expired：%+v / %+v", polled, authErr)
		}
		// 批准旧 request：终态语义 → 409 device_request_already_resolved（与既有过期批准错误码一致）。
		if _, authErr := env.service.ApproveDeviceRequest(ctx, principal, old.created.RequestID,
			env.approveRequest(t, old.created.RequestID, old.pubkey, old.created.Fingerprint, old.created.Roles)); authErr == nil || authErr.Code != CodeDeviceRequestAlreadyResolved {
			t.Fatalf("过期清理后批准旧 request 应 409 device_request_already_resolved，实际 %+v", authErr)
		}
	}

	// 老设备 pending 列表只返回未过期的新 request（过期行不再占列表/配额）。
	requests, authErr := env.service.ListDeviceRequests(ctx, principal)
	if authErr != nil || len(requests) != 1 || requests[0].RequestID != third.RequestID || requests[0].State != "pending" {
		t.Fatalf("pending 列表应只含未过期的 %s：%+v / %+v", third.RequestID, requests, authErr)
	}

	// 计数不含过期：清理后从 0 重新计，第三/第四条占满 2 条，第五条再次 409。
	fourthKey, fourthPubkey := newDeviceKeys(t)
	fourth := env.createPending(t, fourthKey, fourthPubkey, []string{string(RoleHarness)}, "", "桥接 D")
	if fourth.RequestID == third.RequestID || fourth.RequestID == first.RequestID || fourth.RequestID == second.RequestID {
		t.Fatalf("清理后新建应得到新 requestId：%s", fourth.RequestID)
	}
	fifthKey, fifthPubkey := newDeviceKeys(t)
	if _, authErr := env.tryCreatePending(t, fifthKey, fifthPubkey, []string{string(RoleHarness)}, "", "桥接 E"); authErr == nil || authErr.Code != CodeDeviceRequestExists {
		t.Fatalf("清理后未过期的 2 条 pending 仍应触发 409 device_request_exists，实际 %+v", authErr)
	}
}

// TestDeviceRequestExpiredSamePubkeyRebegin 回归（M2 EX-4）：
// 同 (accountId, pubkey) 的旧 pending 过期后不再被当作幂等项（不轮换旧 token、不按 roles 拒绝），
// 重新 begin 应得到新 requestId/新 deviceId/新的 expiresAt，旧行终态 expired 且 poll 仍可看到 expired。
func TestDeviceRequestExpiredSamePubkeyRebegin(t *testing.T) {
	env := newAccountEnv(t)
	ctx := context.Background()
	principal := appPrincipal("acc0000000001", "d1")
	key, pubkey := newDeviceKeys(t)
	roles := []string{string(RoleHarness)}

	first := env.createPending(t, key, pubkey, roles, "", "桥接")
	firstRow, err := store.GetDeviceRequest(ctx, env.db, "acc0000000001", first.RequestID)
	if err != nil {
		t.Fatalf("GetDeviceRequest(first): %v", err)
	}
	firstTokenHash := firstRow.RequestTokenHash

	// TTL+1ms：严格过期。修复前同 pubkey 过期 pending 会被当幂等项 → 返回旧 requestId 并轮换 token。
	env.clock.Advance(DeviceRequestTTL + 1)
	now := env.clock.ms
	second := env.createPending(t, key, pubkey, roles, "", "桥接")
	if second.RequestID == first.RequestID {
		t.Fatalf("同 pubkey 过期后重新 begin 应得到新 requestId，仍为旧 %s", first.RequestID)
	}
	if second.DeviceID == first.DeviceID {
		t.Fatalf("过期后重新 begin 应预分配新 deviceId（旧=%s）", first.DeviceID)
	}
	if second.ExpiresAt != now+DeviceRequestTTL {
		t.Fatalf("新 request 的 expiresAt 应为 now+TTL=%d，实际 %d", now+DeviceRequestTTL, second.ExpiresAt)
	}
	if second.RequestToken == first.RequestToken {
		t.Fatal("重新 begin 应生成新 requestToken")
	}
	if second.Fingerprint != first.Fingerprint {
		t.Fatalf("同 pubkey 的 fingerprint 应一致：%q vs %q", second.Fingerprint, first.Fingerprint)
	}

	// 旧行 expired 且 token 摘要未被轮换（不是幂等项）；新行 pending 且过期时间正确。
	oldRow, err := store.GetDeviceRequest(ctx, env.db, "acc0000000001", first.RequestID)
	if err != nil || oldRow.State != "expired" || oldRow.RequestTokenHash != firstTokenHash || oldRow.ResolvedAt == nil {
		t.Fatalf("旧 pending 应落 expired 且 token 摘要不被轮换：row=%+v err=%v", oldRow, err)
	}
	newRow, err := store.GetDeviceRequest(ctx, env.db, "acc0000000001", second.RequestID)
	if err != nil || newRow.State != "pending" || newRow.ExpiresAt != second.ExpiresAt || newRow.Pubkey != pubkey {
		t.Fatalf("新 pending 行状态/过期时间不符：row=%+v err=%v", newRow, err)
	}

	// 旧 requestToken 仍指向旧行 → poll 得 expired；新 token → poll 得 pending + 新 deviceId。
	polledOld, authErr := env.service.PollDeviceRequest(ctx, first.RequestID, first.RequestToken)
	if authErr != nil || polledOld.State != "expired" || polledOld.RequestID != first.RequestID {
		t.Fatalf("旧 requestToken 轮询应为 expired：%+v / %+v", polledOld, authErr)
	}
	polledNew, authErr := env.service.PollDeviceRequest(ctx, second.RequestID, second.RequestToken)
	if authErr != nil || polledNew.State != "pending" || polledNew.RequestID != second.RequestID || polledNew.DeviceID != second.DeviceID {
		t.Fatalf("新 requestToken 轮询应为 pending：%+v / %+v", polledNew, authErr)
	}

	// 旧 request 已终态：approve → 409 already_resolved（既有语义）。
	if _, authErr := env.service.ApproveDeviceRequest(ctx, principal, first.RequestID,
		env.approveRequest(t, first.RequestID, pubkey, first.Fingerprint, roles)); authErr == nil || authErr.Code != CodeDeviceRequestAlreadyResolved {
		t.Fatalf("过期后批准旧 request 应 409 device_request_already_resolved，实际 %+v", authErr)
	}

	// 旧 pending 也不应按「roles 不一致」拦住新 begin：再次过期后换 roles 创建 → 新 request 成功。
	env.clock.Advance(DeviceRequestTTL + 1)
	now2 := env.clock.ms
	combined := []string{string(RoleApp), string(RoleHarness)}
	third := env.createPending(t, key, pubkey, combined, testExistingPassword, "桥接+手机")
	if third.RequestID == second.RequestID || third.RequestID == first.RequestID {
		t.Fatalf("换 roles 重新 begin 应得到新 requestId：%s", third.RequestID)
	}
	if third.ExpiresAt != now2+DeviceRequestTTL {
		t.Fatalf("换 roles 新 request 的 expiresAt 应为 now+TTL=%d，实际 %d", now2+DeviceRequestTTL, third.ExpiresAt)
	}
	if len(third.Roles) != 2 || third.Roles[0] != string(RoleApp) || third.Roles[1] != string(RoleHarness) {
		t.Fatalf("换 roles 新 request 的 roles 应保留为 [app harness]：%v", third.Roles)
	}
	if row, err := store.GetDeviceRequest(ctx, env.db, "acc0000000001", second.RequestID); err != nil || row.State != "expired" {
		t.Fatalf("第二条 pending 过期后应落 expired：row=%+v err=%v", row, err)
	}
	if row, err := store.GetDeviceRequest(ctx, env.db, "acc0000000001", third.RequestID); err != nil || row.State != "pending" {
		t.Fatalf("换 roles 新 request 应 pending：row=%+v err=%v", row, err)
	}
}
