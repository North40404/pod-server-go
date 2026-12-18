package auth

// 本文件锁定登录系统 v0.4 的 canonical/指纹原语（登录与设备信任规范 v0.4 §3/§5/§6/§9.2）：
//   - 登录 canonical 含 role（pod-v4-login\naccountId\ndeviceId\nrole\nnonce\nat）；
//   - 密码登录域分离（pod-v4-password-login，role 固定 app）；
//   - 注册恢复公钥持有证明、新设备 pending proof、老设备批准、找回 canonical；
//   - roles 序列化（去重 + 字典序逗号串）；
//   - 设备指纹 SHA-256(raw32)[0:8] 16 位小写 hex、newPasswordHash = SHA-256(密码 UTF-8) hex。
//
// 密钥用 RFC 8032 §7.1 Test 1/2/3 公开向量（非真实密钥）。

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
)

// ed25519PrivateKeyFromSeed 从 hex seed 还原测试私钥（RFC 8032 公开向量；非真实密钥）。
func ed25519PrivateKeyFromSeed(t *testing.T, seed []byte) ed25519.PrivateKey {
	t.Helper()
	if len(seed) != ed25519.SeedSize {
		t.Fatalf("seed 长度 %d，期望 %d", len(seed), ed25519.SeedSize)
	}
	return ed25519.NewKeyFromSeed(seed)
}

// mustDecodeHex 解码 hex 并在失败时终止测试。
func mustDecodeHex(t *testing.T, text string) []byte {
	t.Helper()
	decoded, err := hex.DecodeString(text)
	if err != nil {
		t.Fatalf("hex 解码 %q: %v", text, err)
	}
	return decoded
}

// assertCanonicalShape 断言 canonical 的通用字节口径：无 CR、无结尾 LF、行数正确。
func assertCanonicalShape(t *testing.T, canonical, prefix string, fieldCount int) {
	t.Helper()
	if !strings.HasPrefix(canonical, prefix+"\n") {
		t.Fatalf("canonical 应以 %q + LF 开头: %q", prefix, canonical)
	}
	if strings.HasSuffix(canonical, "\n") {
		t.Fatal("canonical 结尾不得有换行")
	}
	if strings.Contains(canonical, "\r") {
		t.Fatal("canonical 不得包含 CR")
	}
	if got := strings.Count(canonical, "\n"); got != fieldCount {
		t.Fatalf("canonical 行数 = %d（分隔 LF %d 个），期望 %d", got+1, got, fieldCount+1)
	}
}

// TestCanonicalLoginV4ExactBytes 锁定 v0.4 登录 canonical 的逐字节口径（含 role）。
func TestCanonicalLoginV4ExactBytes(t *testing.T) {
	const (
		accountID = "acc0000000001"
		deviceID  = "d6"
		nonce     = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA"
		at        = int64(1766580000000)
	)
	cases := []struct {
		role     Role
		expected string
	}{
		{RoleApp, "pod-v4-login\nacc0000000001\nd6\napp\nAQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA\n1766580000000"},
		{RoleHarness, "pod-v4-login\nacc0000000001\nd6\nharness\nAQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA\n1766580000000"},
	}
	for _, testCase := range cases {
		canonical := CanonicalLoginV4(accountID, deviceID, testCase.role, nonce, at)
		if canonical != testCase.expected {
			t.Fatalf("canonical 不匹配：\n got=%q\nwant=%q", canonical, testCase.expected)
		}
		assertCanonicalShape(t, canonical, CanonicalLoginPrefix, 5)
	}
	// at 使用十进制无前导零；role 不同则 canonical 不同（防跨角色复用签名）。
	if CanonicalLoginV4(accountID, deviceID, RoleApp, nonce, at) ==
		CanonicalLoginV4(accountID, deviceID, RoleHarness, nonce, at) {
		t.Fatal("不同 role 的登录 canonical 必须不同")
	}
	if !strings.HasSuffix(CanonicalLoginV4(accountID, deviceID, RoleApp, nonce, 0), "\n0") {
		t.Fatal("at=0 应序列化为 \"0\"")
	}
}

// TestCanonicalLoginV4SignVerify 覆盖 v0.4 登录签名的 sign→verify 与篡改失败。
func TestCanonicalLoginV4SignVerify(t *testing.T) {
	privateKey := privateKeyFromHex(t, testSeedHex)
	publicKey := privateKey.Public().(ed25519.PublicKey)
	canonical := CanonicalLoginV4("acc0000000001", "d1", RoleApp, strings.Repeat("n", NonceLength), 1766580000000)

	signature := signLoginV4(privateKey, "acc0000000001", "d1", RoleApp, strings.Repeat("n", NonceLength), 1766580000000)
	decoded, err := DecodeSignature(signature)
	if err != nil {
		t.Fatalf("DecodeSignature: %v", err)
	}
	if !VerifyCanonical(publicKey, canonical, decoded) {
		t.Fatal("固定向量验签应通过")
	}
	if !VerifyLogin(publicKey, canonical, decoded) {
		t.Fatal("VerifyLogin 应接受同一 canonical")
	}
	// 换 role 的 canonical 不应被同一签名验证通过（跨角色复用防护）。
	harnessCanonical := CanonicalLoginV4("acc0000000001", "d1", RoleHarness, strings.Repeat("n", NonceLength), 1766580000000)
	if VerifyCanonical(publicKey, harnessCanonical, decoded) {
		t.Fatal("app 签名不得通过 harness canonical 验签")
	}
	// 改 1 bit 签名 → 失败。
	tampered := append([]byte(nil), decoded...)
	tampered[0] ^= 0x01
	if VerifyCanonical(publicKey, canonical, tampered) {
		t.Fatal("改一字节签名不得通过验签")
	}
	// 长度非法的公钥/签名 → false（fail closed）。
	if VerifyCanonical(publicKey[:16], canonical, decoded) || VerifyCanonical(publicKey, canonical, decoded[:32]) {
		t.Fatal("长度非法的公钥/签名应判失败")
	}
}

// TestCanonicalPasswordLogin 覆盖密码登录 canonical 的域分离与 role 固定 app（v0.4 §5）。
func TestCanonicalPasswordLogin(t *testing.T) {
	const (
		accountID = "acc0000000001"
		deviceID  = "d1"
		nonce     = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA"
		at        = int64(1766580000000)
	)
	expected := "pod-v4-password-login\nacc0000000001\nd1\napp\nAQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA\n1766580000000"
	canonical := CanonicalPasswordLogin(accountID, deviceID, nonce, at)
	if canonical != expected {
		t.Fatalf("密码登录 canonical 不匹配：\n got=%q\nwant=%q", canonical, expected)
	}
	assertCanonicalShape(t, canonical, CanonicalPasswordLoginPrefix, 5)
	// 与自动登录域分离：即使 account/device/nonce/at 全同，canonical 也不同。
	if canonical == CanonicalLoginV4(accountID, deviceID, RoleApp, nonce, at) {
		t.Fatal("密码登录 canonical 必须与自动登录域分离")
	}
	privateKey := privateKeyFromHex(t, testSeedHex)
	publicKey := privateKey.Public().(ed25519.PublicKey)
	signature := signCanonical(privateKey, canonical)
	decoded, err := DecodeSignature(signature)
	if err != nil || !VerifyCanonical(publicKey, canonical, decoded) {
		t.Fatalf("密码登录签名验签失败: %v", err)
	}
}

// TestCanonicalRecoveryAndRecover 覆盖注册恢复公钥证明与找回 canonical（v0.4 §3.2/§3.3）。
func TestCanonicalRecoveryAndRecover(t *testing.T) {
	recoveryKey := privateKeyFromHex(t, testRecoverySeedHex)
	recoveryPubkey := EncodePublicKey(recoveryKey.Public().(ed25519.PublicKey))
	proofCanonical := CanonicalRecoveryProof(recoveryPubkey, 1766580000000)
	if proofCanonical != "pod-v4-recovery-proof\n"+recoveryPubkey+"\n1766580000000" {
		t.Fatalf("注册持有证明 canonical 不匹配: %q", proofCanonical)
	}
	assertCanonicalShape(t, proofCanonical, CanonicalRecoveryProofPrefix, 2)
	proofSignature, err := DecodeSignature(signCanonical(recoveryKey, proofCanonical))
	if err != nil || !VerifyCanonical(recoveryKey.Public().(ed25519.PublicKey), proofCanonical, proofSignature) {
		t.Fatalf("持有证明验签失败: %v", err)
	}

	const (
		accountID         = "acc0000000001"
		newDevicePubkey   = "PUAXw-hDiVqStwqnTRt-vJyYLM8uxJaMwM1V8Sr0Zgw"
		newRecoveryPubkey = "_FHNjmIYoaONpH7QAjDwWAgW7RO6MwOsXeuRFUiQgCU"
		newPasswordHash   = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
		nonce             = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA"
		at                = int64(1766580000000)
	)
	recoverCanonical := CanonicalRecover(accountID, newDevicePubkey, newRecoveryPubkey, newPasswordHash, nonce, at)
	expected := "pod-v4-recover\nacc0000000001\n" + newDevicePubkey + "\n" + newRecoveryPubkey +
		"\n" + newPasswordHash + "\n" + nonce + "\n1766580000000"
	if recoverCanonical != expected {
		t.Fatalf("找回 canonical 不匹配：\n got=%q\nwant=%q", recoverCanonical, expected)
	}
	assertCanonicalShape(t, recoverCanonical, CanonicalRecoverPrefix, 6)
	// canonical 覆盖新旧公钥与 newPasswordHash：任一变化都必须改变 canonical。
	for name, mutated := range map[string]string{
		"device-pubkey":   CanonicalRecover(accountID, newRecoveryPubkey, newRecoveryPubkey, newPasswordHash, nonce, at),
		"recovery-pubkey": CanonicalRecover(accountID, newDevicePubkey, newDevicePubkey, newPasswordHash, nonce, at),
		"password-hash":   CanonicalRecover(accountID, newDevicePubkey, newRecoveryPubkey, strings.Repeat("0", 64), nonce, at),
		"nonce":           CanonicalRecover(accountID, newDevicePubkey, newRecoveryPubkey, newPasswordHash, "other-nonce", at),
	} {
		if mutated == recoverCanonical {
			t.Fatalf("找回 canonical 必须覆盖 %s", name)
		}
	}
}

// TestCanonicalDeviceRequestAndApprove 覆盖 pending proof/批准 canonical 与 roles 序列化（v0.4 §6）。
func TestCanonicalDeviceRequestAndApprove(t *testing.T) {
	const (
		accountID       = "acc0000000001"
		requestID       = "dr1"
		newDevicePubkey = "PUAXw-hDiVqStwqnTRt-vJyYLM8uxJaMwM1V8Sr0Zgw"
		fingerprint     = "2044ef20b4c81c73"
		at              = int64(1766580000000)
	)
	// roles 序列化：去重 + 字典序（app < harness）+ 单逗号连接。
	if canonical, authErr := CanonicalRoles([]string{"harness", "app", "app"}); authErr != nil || canonical != "app,harness" {
		t.Fatalf("roles canonical = %q, %+v；期望 app,harness", canonical, authErr)
	}
	if canonical, authErr := CanonicalRoles([]string{"harness"}); authErr != nil || canonical != "harness" {
		t.Fatalf("单角色 canonical = %q, %+v", canonical, authErr)
	}
	for _, invalid := range [][]string{nil, {}, {"admin"}, {"app", "admin"}} {
		if _, authErr := CanonicalRoles(invalid); authErr == nil || authErr.Code != CodeInvalidRoles {
			t.Fatalf("非法 roles %v 应 400 invalid_roles，实际 %+v", invalid, authErr)
		}
	}

	deviceCanonical, authErr := CanonicalDeviceRequest(accountID, []string{"harness", "app"}, newDevicePubkey, at)
	if authErr != nil {
		t.Fatalf("CanonicalDeviceRequest: %+v", authErr)
	}
	expectedDevice := "pod-v4-device-request\nacc0000000001\napp,harness\n" + newDevicePubkey + "\n1766580000000"
	if deviceCanonical != expectedDevice {
		t.Fatalf("pending proof canonical 不匹配：\n got=%q\nwant=%q", deviceCanonical, expectedDevice)
	}
	assertCanonicalShape(t, deviceCanonical, CanonicalDeviceRequestPrefix, 4)

	approveCanonical, authErr := CanonicalApproveDevice(
		accountID, requestID, newDevicePubkey, fingerprint, []string{"app"}, at)
	if authErr != nil {
		t.Fatalf("CanonicalApproveDevice: %+v", authErr)
	}
	expectedApprove := "pod-v4-approve-device\nacc0000000001\ndr1\n" + newDevicePubkey +
		"\n" + fingerprint + "\napp\n1766580000000"
	if approveCanonical != expectedApprove {
		t.Fatalf("批准 canonical 不匹配：\n got=%q\nwant=%q", approveCanonical, expectedApprove)
	}
	assertCanonicalShape(t, approveCanonical, CanonicalApproveDevicePrefix, 6)
	// 批准 canonical 必须绑定 requestId/公钥/指纹/roles（防 body 篡改）。
	if same, _ := CanonicalApproveDevice(accountID, "dr2", newDevicePubkey, fingerprint, []string{"app"}, at); same == approveCanonical {
		t.Fatal("批准 canonical 必须绑定 requestId")
	}
}

// TestFingerprintAndPasswordHash 覆盖指纹与 newPasswordHash 的字节级口径（v0.4 §3.1/§6.1）。
func TestFingerprintAndPasswordHash(t *testing.T) {
	publicKey, err := ParseDevicePubkey(testPubkeyBase64URL)
	if err != nil {
		t.Fatalf("ParseDevicePubkey: %+v", err)
	}
	sum := sha256.Sum256(publicKey)
	expected := hex.EncodeToString(sum[:8])
	fingerprint := Fingerprint(publicKey)
	if fingerprint != expected || len(fingerprint) != FingerprintHexLength {
		t.Fatalf("指纹 = %q，期望 %q（16 位小写 hex）", fingerprint, expected)
	}
	if strings.ToLower(fingerprint) != fingerprint || strings.Trim(fingerprint, "0123456789abcdef") != "" {
		t.Fatalf("指纹必须是小写 hex: %q", fingerprint)
	}
	// 展示分组只在 UI 层（xxxx-xxxx-xxxx-xxxx）；canonical 用无分组小写 hex。
	if strings.Contains(fingerprint, "-") {
		t.Fatal("canonical 指纹不得带分组连字符")
	}

	if got := NewPasswordHash("abc"); got != "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad" {
		t.Fatalf("NewPasswordHash(abc) = %q", got)
	}
	if got := NewPasswordHash(""); got != "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855" {
		t.Fatalf("NewPasswordHash(\"\") = %q", got)
	}
	// 不做 Unicode 归一化/trim：同形不同字节必须不同。
	if NewPasswordHash("abc") == NewPasswordHash("abc ") || NewPasswordHash("é") == NewPasswordHash("e\u0301") {
		t.Fatal("newPasswordHash 不得做归一化/trim")
	}
}

// TestDecodeSignatureAndPublicKeyFormat 覆盖签名/公钥结构非法判定（400 输入映射）。
func TestDecodeSignatureAndPublicKeyFormat(t *testing.T) {
	validSignature := strings.Repeat("A", SignatureLength)
	if _, err := DecodeSignature(validSignature); err != nil {
		t.Fatalf("43*... 86 字符签名结构应合法: %v", err)
	}
	for _, candidate := range []string{"", "not-base64url!!", "AAAA", strings.Repeat("A", SignatureLength-1), strings.Repeat("A", SignatureLength) + "="} {
		if _, err := DecodeSignature(candidate); err == nil {
			t.Fatalf("签名候选 %q 应判为结构非法", candidate)
		} else if CodeOf(err) != CodeInvalidSignature {
			t.Fatalf("签名候选 %q 错误码应 invalid_signature，实际 %q", candidate, CodeOf(err))
		}
	}
	for _, candidate := range []string{"", "AAAA", "not-base64url!!", testPubkeyBase64URL + "="} {
		if _, err := DecodePublicKey(candidate); err == nil {
			t.Fatalf("公钥候选 %q 应判为非法", candidate)
		}
	}
	decoded, err := DecodePublicKey(testPubkeyBase64URL)
	if err != nil {
		t.Fatalf("DecodePublicKey: %v", err)
	}
	if EncodePublicKey(decoded) != testPubkeyBase64URL {
		t.Fatalf("公钥 base64url round-trip 失败: %q", EncodePublicKey(decoded))
	}
	if bytes.Equal(decoded, make([]byte, PubkeyBytes)) {
		t.Fatal("测试公钥不应是全零（避免指纹向量退化）")
	}
}
