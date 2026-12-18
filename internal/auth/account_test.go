// 本文件是账号注销/找回的集成测试（真实临时 SQLite + fake 密码哈希器）：
//
//   - POST /auth/account/delete：confirm/密码校验与级联清理；
//   - POST /auth/recover/challenge + POST /auth/recover（登录系统 v0.4 §3.3）：
//     challenge 绑定四元组、旧恢复私钥签 pod-v4-recover、成功后吊销旧设备/token、
//     新首设备（app 角色）+ 新恢复公钥 + 新密码、作废 pending；响应不含恢复种子。
package auth

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"pod-server-go/internal/domain"
	"pod-server-go/internal/store"
)

const (
	// testExistingPassword 是种子账号密码（fake 哈希器）。
	testExistingPassword = "correct-horse-9"
	// testNewPassword 是找回时提交的新密码。
	testNewPassword = "new-correct-horse-9"
)

// accountEnv 是注销/找回测试环境。
type accountEnv struct {
	service     *Service
	db          *store.DB
	clock       *fakeClock
	token       string // acc0000000001/d1 app token 明文
	recoveryKey ed25519.PrivateKey
}

// newAccountEnv 建临时库并写入 acc0000000001（密码 + 恢复公钥 + d1 app 角色 + 会话与一条消息），
// 以及会话成员 acc0000000002。
func newAccountEnv(t *testing.T) *accountEnv {
	t.Helper()
	ctx := context.Background()
	db, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Setup(ctx); err != nil {
		t.Fatalf("db.Setup: %v", err)
	}
	clock := &fakeClock{ms: testClockMillis}
	service, err := NewService(ServiceOptions{
		Repo:           NewRepository(db, store.AuthExtras{}),
		Logger:         slog.New(slog.DiscardHandler),
		Now:            clock.Now,
		Passwords:      fakePasswordHasher{},
		AccountAdmin:   NewAccountAdmin(db),
		DeviceRequests: NewDeviceRequestAdmin(db),
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	t.Cleanup(func() { _ = service.Close() })

	now := clock.ms
	passwordHash, _ := (fakePasswordHasher{}).Hash(testExistingPassword)
	recoveryPubkey := testRecoveryPubkeyBase64URL
	if err := store.CreateAccount(ctx, db, &store.Account{
		ID: "acc0000000001", Nickname: "阿岚", CreatedAt: now,
		PasswordHash: &passwordHash, RecoveryPubkey: &recoveryPubkey,
	}); err != nil {
		t.Fatalf("create account: %v", err)
	}
	// acc0000000002 是会话成员（v0.4 schema：活动账号必须有恢复公钥）。
	otherHash, _ := (fakePasswordHasher{}).Hash("other-password-1")
	// 用 Test 1 公钥，避免与 acc0000000001 找回后使用的 Test 2 新恢复公钥全局撞唯一索引。
	otherRecovery := "11qYAYKxCrfVS_7TyWQHOg7hcvPapiMlrwIaaPcHURo"
	if err := store.CreateAccount(ctx, db, &store.Account{
		ID: "acc0000000002", Nickname: "小满", CreatedAt: now,
		PasswordHash: &otherHash, RecoveryPubkey: &otherRecovery,
	}); err != nil {
		t.Fatalf("create account acc0000000002: %v", err)
	}
	if err := store.CreateDevice(ctx, db, &store.Device{
		ID: "d1", AccountID: "acc0000000001", Pubkey: testPubkeyBase64URL,
		Fingerprint: testFingerprint(t, testPubkeyBase64URL), Name: "台式机", CreatedAt: now,
	}); err != nil {
		t.Fatalf("create device: %v", err)
	}
	if err := store.AddDeviceRole(ctx, db, "d1", store.TokenRoleApp, now); err != nil {
		t.Fatalf("add device role: %v", err)
	}
	// 推进设备号段（seed 直接写固定 ID），找回的新首设备从 d2 起。
	if err := db.WithinTx(ctx, func(tx *store.Tx) error {
		_, err := store.NextID(ctx, tx, store.SeqDevice, now)
		return err
	}); err != nil {
		t.Fatalf("advance device seq: %v", err)
	}
	plain, digest, err := GenerateToken(strings.NewReader(strings.Repeat("t", 64)))
	if err != nil {
		t.Fatalf("GenerateToken: %v", err)
	}
	if err := store.InsertToken(ctx, db, &store.Token{
		AccountID: "acc0000000001", DeviceID: "d1", Role: store.TokenRoleApp, Digest: digest, CreatedAt: now,
	}); err != nil {
		t.Fatalf("insert token: %v", err)
	}

	// 会话 c1（dm_user acc0000000001/acc0000000002）+ 一条 acc0000000001 消息（注销后应被删除）。
	repo := store.NewRepo(db)
	if _, _, _, err := repo.CreateConversation(ctx, domain.CreateConversationCommand{
		Type: domain.ConversationDMUser, Title: "小满", DMKey: "acc0000000001:acc0000000002", CreatedBy: "acc0000000001",
		Members: []domain.ConversationMember{
			{Kind: domain.KindAccount, ID: "acc0000000001", Role: domain.RoleMember, JoinedAt: now},
			{Kind: domain.KindAccount, ID: "acc0000000002", Role: domain.RoleMember, JoinedAt: now},
		},
		Now: now, ViewerAccountID: "acc0000000001", ViewerDeviceID: "d1",
	}); err != nil {
		t.Fatalf("create conversation: %v", err)
	}
	if _, err := repo.AppendMessage(ctx, domain.AppendMessageCommand{
		ConversationID: "c1", ClientMsgID: "cmid-1", PrincipalKind: domain.KindAccount,
		PrincipalID: "acc0000000001", AccountID: "acc0000000001", SenderKind: domain.KindAccount, SenderID: "acc0000000001",
		SenderName: "阿岚", Text: "晚上好", BodyHash: strings.Repeat("a", 64),
		Now: now, ExpiresAt: now + 600000,
	}); err != nil {
		t.Fatalf("append message: %v", err)
	}
	return &accountEnv{
		service: service, db: db, clock: clock, token: plain,
		recoveryKey: privateKeyFromHex(t, testRecoverySeedHex),
	}
}

// issueRecoverChallenge 走 /auth/recover/challenge 并返回绑定四元组的 challenge。
func (env *accountEnv) issueRecoverChallenge(t *testing.T, newDevicePubkey, newRecoveryPubkey, newPassword string) RecoverChallengeResult {
	t.Helper()
	result, authErr := env.service.RecoverChallenge(context.Background(), RecoverChallengeRequest{
		AccountID:         "acc0000000001",
		NewDevicePubkey:   newDevicePubkey,
		NewRecoveryPubkey: newRecoveryPubkey,
		NewPasswordHash:   NewPasswordHash(newPassword),
	})
	if authErr != nil {
		t.Fatalf("RecoverChallenge: %+v", authErr)
	}
	return *result
}

// signedRecoverRequest 用旧恢复私钥签 pod-v4-recover canonical，返回可直接提交的 RecoverRequest。
func (env *accountEnv) signedRecoverRequest(t *testing.T, challenge RecoverChallengeResult,
	newDevicePubkey, newRecoveryPubkey, newPassword string, signingKey ed25519.PrivateKey) RecoverRequest {
	t.Helper()
	canonical := CanonicalRecover(
		"acc0000000001", newDevicePubkey, newRecoveryPubkey,
		NewPasswordHash(newPassword), challenge.Nonce, challenge.At)
	return RecoverRequest{
		AccountID:         "acc0000000001",
		Nonce:             challenge.Nonce,
		At:                challenge.At,
		Signature:         signCanonical(signingKey, canonical),
		NewPassword:       newPassword,
		NewRecoveryPubkey: newRecoveryPubkey,
		Device:            RecoverDeviceInput{Pubkey: newDevicePubkey, Platform: "android"},
	}
}

// TestDeleteAccountRejectsWrongConfirm 覆盖 confirmText 校验先于密码校验（400 invalid_confirm）。
func TestDeleteAccountRejectsWrongConfirm(t *testing.T) {
	env := newAccountEnv(t)
	ctx := context.Background()
	authErr := env.service.DeleteAccount(ctx, &Principal{AccountID: "acc0000000001", DeviceID: "d1", Role: RoleApp},
		DeleteAccountRequest{Password: testExistingPassword, ConfirmText: "delete"})
	if authErr == nil || authErr.Code != CodeInvalidConfirm {
		t.Fatalf("期望 invalid_confirm，实际 %+v", authErr)
	}
	account, err := store.GetAccountByID(ctx, env.db, "acc0000000001")
	if err != nil || account.DeletedAt != nil {
		t.Fatalf("校验失败不应注销账号: account=%+v err=%v", account, err)
	}
}

// TestDeleteAccountWrongPassword 覆盖密码错 → 401 invalid_credentials（不注销）。
func TestDeleteAccountWrongPassword(t *testing.T) {
	env := newAccountEnv(t)
	ctx := context.Background()
	authErr := env.service.DeleteAccount(ctx, &Principal{AccountID: "acc0000000001", DeviceID: "d1", Role: RoleApp},
		DeleteAccountRequest{Password: "wrong-password", ConfirmText: "DELETE"})
	if authErr == nil || authErr.Code != CodeInvalidCredentials {
		t.Fatalf("期望 invalid_credentials，实际 %+v", authErr)
	}
	account, _ := store.GetAccountByID(ctx, env.db, "acc0000000001")
	if account.DeletedAt != nil {
		t.Fatal("密码错不应注销账号")
	}
}

// TestDeleteAccountHarnessForbidden 覆盖 harness token 不能注销账号（403 forbidden_role）。
func TestDeleteAccountHarnessForbidden(t *testing.T) {
	env := newAccountEnv(t)
	authErr := env.service.DeleteAccount(context.Background(),
		&Principal{AccountID: "acc0000000001", DeviceID: "d1", Role: RoleHarness},
		DeleteAccountRequest{Password: testExistingPassword, ConfirmText: "DELETE"})
	if authErr == nil || authErr.Code != CodeForbiddenRole {
		t.Fatalf("harness 注销应 403 forbidden_role，实际 %+v", authErr)
	}
}

// TestDeleteAccountCascades 覆盖 tombstone + token/设备吊销 + 消息清理 + SSE 事件。
func TestDeleteAccountCascades(t *testing.T) {
	env := newAccountEnv(t)
	ctx := context.Background()
	var events []Event
	env.service.emit = func(event Event) { events = append(events, event) }

	authErr := env.service.DeleteAccount(ctx, &Principal{AccountID: "acc0000000001", DeviceID: "d1", Role: RoleApp},
		DeleteAccountRequest{Password: testExistingPassword, ConfirmText: "DELETE"})
	if authErr != nil {
		t.Fatalf("DeleteAccount: %+v", authErr)
	}

	account, err := store.GetAccountByID(ctx, env.db, "acc0000000001")
	if err != nil {
		t.Fatalf("GetAccountByID: %v", err)
	}
	if account.DeletedAt == nil || account.PasswordHash != nil || account.Nickname != "" || account.RecoveryPubkey != nil {
		t.Fatalf("tombstone 形态错误（v4 恢复公钥也应清空）: %+v", account)
	}
	device, err := store.GetDevice(ctx, env.db, "acc0000000001", "d1")
	if err != nil || device.RevokedAt == nil {
		t.Fatalf("设备应被吊销: %+v err=%v", device, err)
	}
	token, err := store.FindToken(ctx, env.db, TokenDigest(env.token))
	if err != nil || token.RevokedAt == nil {
		t.Fatalf("token 应被吊销: %+v err=%v", token, err)
	}
	// 消息被删除：会话仍在但已无消息。
	page, err := store.NewRepo(env.db).ListMessages(ctx, "c1", nil, nil, 50)
	if err != nil {
		t.Fatalf("ListMessages: %v", err)
	}
	if len(page.Messages) != 0 {
		t.Fatalf("注销后消息应被删除，剩余 %d 条", len(page.Messages))
	}
	// 成员行被删除：acc0000000002 视角的会话列表仍可读（acc0000000001 已不是成员，acc0000000002 仍是）。
	conversations, _, err := store.NewRepo(env.db).ListConversations(ctx, "acc0000000002", "d4", nil, 10)
	if err != nil || len(conversations) != 1 {
		t.Fatalf("acc0000000002 会话列表异常: %d err=%v", len(conversations), err)
	}
	found := false
	for _, event := range events {
		if event.Kind == EventAccountDeleted && event.AccountID == "acc0000000001" {
			found = true
		}
	}
	if !found {
		t.Fatalf("应发出 account_deleted 事件断 SSE: %+v", events)
	}
}

// TestRecoverRejectsBadSignature 覆盖旧恢复私钥不对 → 401 invalid_credentials（旧设备/令牌不变）。
func TestRecoverRejectsBadSignature(t *testing.T) {
	env := newAccountEnv(t)
	ctx := context.Background()
	challenge := env.issueRecoverChallenge(t, testNewDevicePubkeyBase64URL, testNewRecoveryPubkeyBase64URL, testNewPassword)
	// 用设备私钥（非恢复私钥）签名。
	request := env.signedRecoverRequest(t, challenge, testNewDevicePubkeyBase64URL,
		testNewRecoveryPubkeyBase64URL, testNewPassword, privateKeyFromHex(t, testSeedHex))
	result, authErr := env.service.Recover(ctx, request)
	if authErr == nil || authErr.Code != CodeInvalidCredentials || result != nil {
		t.Fatalf("期望 invalid_credentials，实际 %+v", authErr)
	}
	device, _ := store.GetDevice(ctx, env.db, "acc0000000001", "d1")
	if device.RevokedAt != nil {
		t.Fatal("找回失败不应吊销旧设备")
	}
	if _, err := store.FindToken(ctx, env.db, TokenDigest(env.token)); err != nil {
		t.Fatalf("找回失败不应删旧 token: %v", err)
	}
	account, _ := store.GetAccountByID(ctx, env.db, "acc0000000001")
	if account.RecoveryPubkey == nil || *account.RecoveryPubkey != testRecoveryPubkeyBase64URL {
		t.Fatalf("找回失败不应替换恢复公钥: %+v", account)
	}
	// challenge 一次性：即使签名正确也必须重新取 challenge。
	request = env.signedRecoverRequest(t, challenge, testNewDevicePubkeyBase64URL,
		testNewRecoveryPubkeyBase64URL, testNewPassword, env.recoveryKey)
	if _, authErr := env.service.Recover(ctx, request); authErr == nil || authErr.Code != CodeInvalidCredentials {
		t.Fatalf("challenge 已消费，应 401 invalid_credentials，实际 %+v", authErr)
	}
}

// TestRecoverRotatesCredentials 覆盖找回成功（v0.4 §3.3）：吊销旧设备/令牌、新首设备只授 app 角色、
// 新密码 + 新恢复公钥生效、旧恢复私钥立即失效、pending 作废、事件 account_recovered。
func TestRecoverRotatesCredentials(t *testing.T) {
	env := newAccountEnv(t)
	ctx := context.Background()
	var events []Event
	env.service.emit = func(event Event) { events = append(events, event) }

	// 先造一条 harness pending（证明找回成功后旧 pending 全部作废）。
	pendingPub, pendingPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	pendingPubkey := EncodePublicKey(pendingPub)
	pendingProofAt := env.clock.ms
	pendingCanonical, authErr := CanonicalDeviceRequest("acc0000000001", []string{string(RoleHarness)}, pendingPubkey, pendingProofAt)
	if authErr != nil {
		t.Fatalf("CanonicalDeviceRequest: %+v", authErr)
	}
	pending, authErr := env.service.CreateDeviceRequest(ctx, DeviceRequestCreateRequest{
		AccountID: "acc0000000001",
		Roles:     []string{string(RoleHarness)},
		Device:    DeviceRequestDeviceInput{Pubkey: pendingPubkey, Name: "桥接设备"},
		Proof:     RecoveryProofInput{At: pendingProofAt, Signature: signCanonical(pendingPriv, pendingCanonical)},
	}, "127.0.0.1")
	if authErr != nil {
		t.Fatalf("CreateDeviceRequest: %+v", authErr)
	}

	challenge := env.issueRecoverChallenge(t, testNewDevicePubkeyBase64URL, testNewRecoveryPubkeyBase64URL, testNewPassword)
	result, authErr := env.service.Recover(ctx, env.signedRecoverRequest(t, challenge,
		testNewDevicePubkeyBase64URL, testNewRecoveryPubkeyBase64URL, testNewPassword, env.recoveryKey))
	if authErr != nil {
		t.Fatalf("Recover: %+v", authErr)
	}
	if result.AccountID != "acc0000000001" || result.Token == "" || result.Role != RoleApp {
		t.Fatalf("找回响应异常: %+v", result)
	}
	if len(result.Token) != TokenLength {
		t.Fatalf("找回应签发 app token（43 字符），实际 %d", len(result.Token))
	}
	newDeviceID := result.DeviceID
	if !LooksLikeDeviceID(newDeviceID) || newDeviceID == "d1" {
		t.Fatalf("新首设备 ID 异常: %q", newDeviceID)
	}
	// 新 token 可鉴权。
	principal, authErr := env.service.Authenticate(ctx, result.Token, "")
	if authErr != nil || principal.AccountID != "acc0000000001" || principal.DeviceID != newDeviceID || principal.Role != RoleApp {
		t.Fatalf("新 token 鉴权失败: %+v %+v", principal, authErr)
	}
	// 旧设备行已删除（v0.4 §3.3：找回成功后删旧设备行）、旧 token 随之级联删除。
	if _, err := store.GetDevice(ctx, env.db, "acc0000000001", "d1"); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("旧设备行应被删除")
	}
	if _, err := store.FindToken(ctx, env.db, TokenDigest(env.token)); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("旧 token 应随旧设备级联删除")
	}
	// 新首设备：公钥/指纹正确，只授予 app 角色。
	device, err := store.GetDevice(ctx, env.db, "acc0000000001", newDeviceID)
	if err != nil || device.Pubkey != testNewDevicePubkeyBase64URL ||
		device.Fingerprint != testFingerprint(t, testNewDevicePubkeyBase64URL) {
		t.Fatalf("新首设备不符: %+v err=%v", device, err)
	}
	if device.Name != DefaultDeviceNameAndroid {
		t.Fatalf("找回新设备默认名 = %q，期望 %q（android）", device.Name, DefaultDeviceNameAndroid)
	}
	if roles, err := store.ListDeviceRoles(ctx, env.db, newDeviceID); err != nil || len(roles) != 1 || roles[0] != store.TokenRoleApp {
		t.Fatalf("新首设备应只授 app 角色: %v, %v", roles, err)
	}
	// 凭证轮换：新密码哈希与新恢复公钥都生效，账号仍活动。
	account, err := store.GetAccountByID(ctx, env.db, "acc0000000001")
	if err != nil {
		t.Fatalf("GetAccountByID: %v", err)
	}
	if account.DeletedAt != nil || account.PasswordHash == nil || account.RecoveryPubkey == nil {
		t.Fatalf("账号状态异常: %+v", account)
	}
	if *account.RecoveryPubkey != testNewRecoveryPubkeyBase64URL {
		t.Fatalf("恢复公钥未替换: %q", *account.RecoveryPubkey)
	}
	if verified, _ := (fakePasswordHasher{}).Verify(*account.PasswordHash, testNewPassword); !verified {
		t.Fatal("新密码未生效")
	}
	if verified, _ := (fakePasswordHasher{}).Verify(*account.PasswordHash, testExistingPassword); verified {
		t.Fatal("旧密码应失效")
	}
	// pending 作废（状态 invalidated，不再出现在 pending 列表）。
	resolved, err := store.GetDeviceRequest(ctx, env.db, "acc0000000001", pending.RequestID)
	if err != nil || resolved.State != "invalidated" {
		t.Fatalf("找回后旧 pending 应 invalidated: %+v err=%v", resolved, err)
	}
	if requests, err := store.ListPendingDeviceRequests(ctx, env.db, "acc0000000001"); err != nil || len(requests) != 0 {
		t.Fatalf("找回后不应有 pending: %d, %v", len(requests), err)
	}
	// 旧恢复私钥立即失效：用旧种子对同一账号再走一次找回 → 401。
	challenge = env.issueRecoverChallenge(t, pendingPubkey, testRecoveryPubkeyBase64URL, "another-password-1")
	_, authErr = env.service.Recover(ctx, env.signedRecoverRequest(t, challenge,
		pendingPubkey, testRecoveryPubkeyBase64URL, "another-password-1", env.recoveryKey))
	if authErr == nil || authErr.Code != CodeInvalidCredentials {
		t.Fatalf("旧恢复私钥应失效，实际 %+v", authErr)
	}
	found := false
	for _, event := range events {
		if event.Kind == EventAccountRecovered {
			found = true
		}
	}
	if !found {
		t.Fatalf("应发出 account_recovered 事件: %+v", events)
	}
}

// TestRecoverDefaultDeviceNameByPlatform 覆盖找回时客户端不再上传设备名，服务端按 platform 分配默认名：
// android → Pod移动端；windows/缺省 → Pod桌面端（设备行落库即权威值）。
func TestRecoverDefaultDeviceNameByPlatform(t *testing.T) {
	cases := []struct {
		name     string
		platform string
		wantName string
	}{
		{"android", "android", DefaultDeviceNameAndroid},
		{"windows", "windows", DefaultDeviceNameDesktop},
		{"missing-platform", "", DefaultDeviceNameDesktop},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			env := newAccountEnv(t)
			ctx := context.Background()
			challenge := env.issueRecoverChallenge(t, testNewDevicePubkeyBase64URL,
				testNewRecoveryPubkeyBase64URL, testNewPassword)
			request := env.signedRecoverRequest(t, challenge,
				testNewDevicePubkeyBase64URL, testNewRecoveryPubkeyBase64URL, testNewPassword, env.recoveryKey)
			request.Device.Platform = testCase.platform
			result, authErr := env.service.Recover(ctx, request)
			if authErr != nil {
				t.Fatalf("Recover: %+v", authErr)
			}
			device, err := store.GetDevice(ctx, env.db, "acc0000000001", result.DeviceID)
			if err != nil {
				t.Fatalf("GetDevice: %v", err)
			}
			if device.Name != testCase.wantName {
				t.Fatalf("找回新设备默认名 = %q，期望 %q", device.Name, testCase.wantName)
			}
		})
	}
}

// TestRecoverRejectsInvalidPassword 覆盖新密码规则（400 invalid_password）先于任何写库。
func TestRecoverRejectsInvalidPassword(t *testing.T) {
	env := newAccountEnv(t)
	ctx := context.Background()
	challenge := env.issueRecoverChallenge(t, testNewDevicePubkeyBase64URL, testNewRecoveryPubkeyBase64URL, "short")
	_, authErr := env.service.Recover(ctx, env.signedRecoverRequest(t, challenge,
		testNewDevicePubkeyBase64URL, testNewRecoveryPubkeyBase64URL, "short", env.recoveryKey))
	if authErr == nil || authErr.Code != CodeInvalidPassword {
		t.Fatalf("期望 invalid_password，实际 %+v", authErr)
	}
	if device, _ := store.GetDevice(ctx, env.db, "acc0000000001", "d1"); device != nil && device.RevokedAt != nil {
		t.Fatal("参数错误不应吊销设备")
	}
}

// TestRecoverBySeedOnly 覆盖只凭恢复公钥（种子派生）找回：服务端解析 accountId，
// 客户端不需要输入/记忆 accountId。
func TestRecoverBySeedOnly(t *testing.T) {
	env := newAccountEnv(t)
	ctx := context.Background()
	challenge, authErr := env.service.RecoverChallenge(ctx, RecoverChallengeRequest{
		RecoveryPubkey:    testRecoveryPubkeyBase64URL,
		NewDevicePubkey:   testNewDevicePubkeyBase64URL,
		NewRecoveryPubkey: testNewRecoveryPubkeyBase64URL,
		NewPasswordHash:   NewPasswordHash(testNewPassword),
	})
	if authErr != nil {
		t.Fatalf("RecoverChallenge(seed-only): %+v", authErr)
	}
	if challenge.AccountID != "acc0000000001" {
		t.Fatalf("恢复公钥未解析到正确账号: %+v", challenge)
	}
	result, authErr := env.service.Recover(ctx, env.signedRecoverRequest(t, *challenge,
		testNewDevicePubkeyBase64URL, testNewRecoveryPubkeyBase64URL, testNewPassword, env.recoveryKey))
	if authErr != nil {
		t.Fatalf("Recover(seed-only): %+v", authErr)
	}
	if result.AccountID != "acc0000000001" || result.Token == "" {
		t.Fatalf("seed-only 找回响应异常: %+v", result)
	}
}

// TestRecoverChallengeValidation 覆盖 challenge 入参校验与反枚举（账号不存在也返回 200）。
func TestRecoverChallengeValidation(t *testing.T) {
	env := newAccountEnv(t)
	ctx := context.Background()

	if _, authErr := env.service.RecoverChallenge(ctx, RecoverChallengeRequest{
		AccountID: "u1", NewDevicePubkey: testNewDevicePubkeyBase64URL,
		NewRecoveryPubkey: testNewRecoveryPubkeyBase64URL, NewPasswordHash: NewPasswordHash(testNewPassword),
	}); authErr == nil || authErr.Code != CodeInvalidCredentials {
		t.Fatalf("非法 accountId 应 401 invalid_credentials，实际 %+v", authErr)
	}
	if _, authErr := env.service.RecoverChallenge(ctx, RecoverChallengeRequest{
		AccountID: "acc0000000001", NewDevicePubkey: testNewDevicePubkeyBase64URL,
		NewRecoveryPubkey: "AAAA", NewPasswordHash: NewPasswordHash(testNewPassword),
	}); authErr == nil || authErr.Code != CodeInvalidRecoveryPubkey {
		t.Fatalf("非法恢复公钥应 400 invalid_recovery_pubkey，实际 %+v", authErr)
	}
	if _, authErr := env.service.RecoverChallenge(ctx, RecoverChallengeRequest{
		AccountID: "acc0000000001", NewDevicePubkey: "AAAA",
		NewRecoveryPubkey: testNewRecoveryPubkeyBase64URL, NewPasswordHash: NewPasswordHash(testNewPassword),
	}); authErr == nil || authErr.Code != CodeInvalidPubkey {
		t.Fatalf("非法新设备公钥应 400 invalid_pubkey，实际 %+v", authErr)
	}
	if _, authErr := env.service.RecoverChallenge(ctx, RecoverChallengeRequest{
		AccountID: "acc0000000001", NewDevicePubkey: testNewDevicePubkeyBase64URL,
		NewRecoveryPubkey: testNewRecoveryPubkeyBase64URL, NewPasswordHash: "not-a-hash",
	}); authErr == nil || authErr.Code != CodeInvalidPassword {
		t.Fatalf("非法 newPasswordHash 应 400 invalid_password，实际 %+v", authErr)
	}

	// 反枚举：不存在的账号也返回 200 + 随机 nonce；后续 /auth/recover 统一 401。
	unknown, authErr := env.service.RecoverChallenge(ctx, RecoverChallengeRequest{
		AccountID: "acc0000000099", NewDevicePubkey: testNewDevicePubkeyBase64URL,
		NewRecoveryPubkey: testNewRecoveryPubkeyBase64URL, NewPasswordHash: NewPasswordHash(testNewPassword),
	})
	if authErr != nil {
		t.Fatalf("不存在账号的 challenge 也应成功（反枚举）: %+v", authErr)
	}
	if len(unknown.Nonce) != NonceLength || unknown.ExpiresAt <= unknown.At {
		t.Fatalf("challenge 响应异常: %+v", unknown)
	}
	canonical := CanonicalRecover("acc0000000099", testNewDevicePubkeyBase64URL,
		testNewRecoveryPubkeyBase64URL, NewPasswordHash(testNewPassword), unknown.Nonce, unknown.At)
	_, authErr = env.service.Recover(ctx, RecoverRequest{
		AccountID: "acc0000000099", Nonce: unknown.Nonce, At: unknown.At,
		Signature: signCanonical(env.recoveryKey, canonical), NewPassword: testNewPassword,
		NewRecoveryPubkey: testNewRecoveryPubkeyBase64URL,
		Device:            RecoverDeviceInput{Pubkey: testNewDevicePubkeyBase64URL},
	})
	if authErr == nil || authErr.Code != CodeInvalidCredentials {
		t.Fatalf("未知账号找回应 401 invalid_credentials，实际 %+v", authErr)
	}
}

// TestRecoverFailureDoesNotBlockLaterSuccess 覆盖失败尝试只计数不锁定：连续签名错误后正确签名仍成功。
func TestRecoverFailureDoesNotBlockLaterSuccess(t *testing.T) {
	env := newAccountEnv(t)
	ctx := context.Background()
	for index := 0; index < 25; index++ {
		challenge := env.issueRecoverChallenge(t, testNewDevicePubkeyBase64URL,
			testNewRecoveryPubkeyBase64URL, testNewPassword)
		_, authErr := env.service.Recover(ctx, env.signedRecoverRequest(t, challenge,
			testNewDevicePubkeyBase64URL, testNewRecoveryPubkeyBase64URL, testNewPassword,
			privateKeyFromHex(t, testSeedHex)))
		if authErr == nil || authErr.Code != CodeInvalidCredentials {
			t.Fatalf("第 %d 次错误签名应 invalid_credentials，实际 %+v", index+1, authErr)
		}
	}
	challenge := env.issueRecoverChallenge(t, testNewDevicePubkeyBase64URL, testNewRecoveryPubkeyBase64URL, testNewPassword)
	result, authErr := env.service.Recover(ctx, env.signedRecoverRequest(t, challenge,
		testNewDevicePubkeyBase64URL, testNewRecoveryPubkeyBase64URL, testNewPassword, env.recoveryKey))
	if authErr != nil {
		t.Fatalf("正确签名的找回不应被失败计数阻断: %+v", authErr)
	}
	if result.AccountID != "acc0000000001" || result.DeviceID != "d2" {
		t.Fatalf("找回响应异常: %+v", result)
	}
}

// TestRecoverIPRateLimit 覆盖找回的 IP/全局限流会阻断（v0.4 §11：这两层先于凭证校验）。
func TestRecoverIPRateLimit(t *testing.T) {
	env := newAccountEnv(t)
	for index := 0; index < DefaultRateLimits().RecoverIP; index++ {
		if authErr := env.service.CheckRecoverIP("192.0.2.10"); authErr != nil {
			t.Fatalf("第 %d 次 IP 限流检查应放行: %+v", index+1, authErr)
		}
	}
	authErr := env.service.CheckRecoverIP("192.0.2.10")
	if authErr == nil || authErr.Code != CodeTooManyAttempts {
		t.Fatalf("超 IP 限流应 too_many_attempts，实际 %+v", authErr)
	}
	if authErr.RetryAfterMs == nil || *authErr.RetryAfterMs < 1 {
		t.Fatalf("429 应带 retryAfterMs: %+v", authErr)
	}
	// 换 IP 仍可（IP 桶按来源隔离）。
	if authErr := env.service.CheckRecoverIP("192.0.2.11"); authErr != nil {
		t.Fatalf("其它 IP 应放行: %+v", authErr)
	}
}

// TestRecoverGlobalRateLimit 覆盖全局限流：任意 IP 累计到阈值后阻断。
func TestRecoverGlobalRateLimit(t *testing.T) {
	env := newAccountEnv(t)
	limits := DefaultRateLimits()
	limits.RecoverGlobal = 2
	env.service.cfg.RateLimits = limits
	if authErr := env.service.CheckRecoverIP("192.0.2.21"); authErr != nil {
		t.Fatalf("第 1 次应放行: %+v", authErr)
	}
	if authErr := env.service.CheckRecoverIP("192.0.2.22"); authErr != nil {
		t.Fatalf("第 2 次应放行: %+v", authErr)
	}
	authErr := env.service.CheckRecoverIP("192.0.2.23")
	if authErr == nil || authErr.Code != CodeTooManyAttempts {
		t.Fatalf("全局限流命中应 too_many_attempts，实际 %+v", authErr)
	}
}
