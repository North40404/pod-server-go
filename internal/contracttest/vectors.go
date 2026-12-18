package contracttest

import (
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"strings"

	"pod-server-go/internal/api"
	"pod-server-go/internal/auth"
)

// evalVectorCase 执行 auth/01 纯密码学向量用例（ed25519/canonical/格式映射），返回断言根。
func evalVectorCase(testCase *Case) (*assertRoots, error) {
	vector := testCase.Vector
	if vector == nil {
		return nil, fmt.Errorf("vector 用例缺少 vector 对象")
	}
	algorithm := getString(vector, "algorithm")
	expect := testCase.Expect
	switch algorithm {
	case "ed25519":
		return evalEd25519Vector(testCase, vector, expect)
	case "canonical-string":
		return evalCanonicalVector(testCase, vector, expect)
	case "canonical-v4":
		return evalCanonicalV4Vector(vector, expect)
	case "fingerprint":
		return evalFingerprintVector(vector, expect)
	case "recovery-seed":
		return evalRecoverySeedVector(vector, expect)
	case "format":
		return evalSignatureFormatVector(vector, expect)
	default:
		return nil, fmt.Errorf("不支持的 vector.algorithm %q", algorithm)
	}
}

// canonicalV4Prefix 返回 v0.4 各 canonical 域前缀（未知 kind 返回空串）。
func canonicalV4Prefix(kind string) string {
	switch kind {
	case "login":
		return auth.CanonicalLoginPrefix + "\n"
	case "password-login":
		return auth.CanonicalPasswordLoginPrefix + "\n"
	case "recovery-proof":
		return auth.CanonicalRecoveryProofPrefix + "\n"
	case "device-request":
		return auth.CanonicalDeviceRequestPrefix + "\n"
	case "approve-device":
		return auth.CanonicalApproveDevicePrefix + "\n"
	case "recover":
		return auth.CanonicalRecoverPrefix + "\n"
	}
	return ""
}

// evalCanonicalV4Vector 校验 v0.4 各 canonical 明文精确字节（登录含 role、密码登录、
// 恢复持有证明、新设备 pending proof、批准、恢复种子找回）。
func evalCanonicalV4Vector(vector map[string]any, expect map[string]any) (*assertRoots, error) {
	kind := getString(vector, "kind")
	prefix := canonicalV4Prefix(kind)
	if prefix == "" {
		return nil, fmt.Errorf("canonical-v4.kind 非法 %q", kind)
	}
	accountID := getString(vector, "accountId")
	at, _ := asInt(vector["at"])
	var canonical string
	switch kind {
	case "login":
		role := getString(vector, "role")
		if role == "" {
			role = "app"
		}
		canonical = auth.CanonicalLoginV4(accountID, getString(vector, "deviceId"), auth.Role(role),
			getString(vector, "nonce"), at)
	case "password-login":
		canonical = auth.CanonicalPasswordLogin(accountID, getString(vector, "deviceId"),
			getString(vector, "nonce"), at)
	case "recovery-proof":
		canonical = auth.CanonicalRecoveryProof(getString(vector, "recoveryPubkey"), at)
	case "device-request":
		value, authErr := auth.CanonicalDeviceRequest(accountID, stringSlice(getSlice(vector, "roles")),
			getString(vector, "newDevicePubkey"), at)
		if authErr != nil {
			return nil, fmt.Errorf("CanonicalDeviceRequest: %v", authErr)
		}
		canonical = value
	case "approve-device":
		value, authErr := auth.CanonicalApproveDevice(accountID, getString(vector, "requestId"),
			getString(vector, "newDevicePubkey"), getString(vector, "fingerprint"),
			stringSlice(getSlice(vector, "roles")), at)
		if authErr != nil {
			return nil, fmt.Errorf("CanonicalApproveDevice: %v", authErr)
		}
		canonical = value
	case "recover":
		canonical = auth.CanonicalRecover(accountID, getString(vector, "newDevicePubkey"),
			getString(vector, "newRecoveryPubkey"), getString(vector, "newPasswordHash"),
			getString(vector, "nonce"), at)
	}
	static := map[string]any{
		"canonical": map[string]any{
			"utf8":            canonical,
			"hex":             hex.EncodeToString([]byte(canonical)),
			"utf8ByteLength":  int64(len(canonical)),
			"prefix":          prefix,
			"separatorCount":  int64(strings.Count(canonical, "\n")),
			"endsWithNewline": strings.HasSuffix(canonical, "\n"),
			"includesCR":      strings.Contains(canonical, "\r"),
		},
	}
	if expectedCanonical, ok := expect["canonical"].(map[string]any); ok {
		if expectedUtf8 := getString(expectedCanonical, "utf8"); expectedUtf8 != "" && expectedUtf8 != canonical {
			return nil, fmt.Errorf("canonical.utf8 不一致: %q != %q", canonical, expectedUtf8)
		}
		if expectedHex := getString(expectedCanonical, "hex"); expectedHex != "" {
			actualHex := hex.EncodeToString([]byte(canonical))
			if !strings.EqualFold(expectedHex, actualHex) {
				return nil, fmt.Errorf("canonical.hex 不一致: %s != %s", actualHex, expectedHex)
			}
		}
		if expectedLength, ok := asInt(expectedCanonical["utf8ByteLength"]); ok && expectedLength != int64(len(canonical)) {
			return nil, fmt.Errorf("canonical.utf8ByteLength = %d，期望 %d", len(canonical), expectedLength)
		}
	}
	return &assertRoots{Static: static}, nil
}

// evalFingerprintVector 校验设备指纹（SHA-256(raw 32 字节公钥) 前 8 字节的小写 16 hex）。
func evalFingerprintVector(vector map[string]any, expect map[string]any) (*assertRoots, error) {
	encoded := getString(vector, "pubkeyBase64url")
	decoded, err := decodeBase64URL(encoded)
	if err != nil || len(decoded) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("vector.pubkeyBase64url 非法: %v", err)
	}
	fingerprint := auth.Fingerprint(ed25519.PublicKey(decoded))
	if expected := getString(expect, "fingerprint"); expected != "" && expected != fingerprint {
		return nil, fmt.Errorf("fingerprint = %q，期望 %q", fingerprint, expected)
	}
	static := map[string]any{
		"fingerprint": map[string]any{
			"hex":    fingerprint,
			"length": int64(len(fingerprint)),
		},
	}
	return &assertRoots{Static: static}, nil
}

// crockfordAlphabet 是账号/恢复种子共用的 Crockford base32 小写字符集。
const crockfordAlphabet = "0123456789abcdefghjkmnpqrstvwxyz"

// decodeRecoverySeed 解码 26 字符 Crockford 恢复种子（v0.4 §3.1 位序：MSB-first 5 bit 分组，
// 第 26 字符低 2 bit 必须为 0）。
func decodeRecoverySeed(text string) ([]byte, error) {
	if len(text) != 26 {
		return nil, fmt.Errorf("恢复种子长度 %d != 26", len(text))
	}
	values := make([]int, 26)
	for index, char := range []byte(text) {
		position := strings.IndexByte(crockfordAlphabet, char)
		if position < 0 {
			return nil, fmt.Errorf("恢复种子含非法字符 %q", string(char))
		}
		values[index] = position
	}
	if values[25]&0b11 != 0 {
		return nil, fmt.Errorf("恢复种子第 26 字符低 2 bit 必须为 0")
	}
	bits := make([]byte, 0, 130)
	for _, value := range values {
		for offset := 4; offset >= 0; offset-- {
			bits = append(bits, byte((value>>offset)&1))
		}
	}
	seed := make([]byte, 16)
	for index := 0; index < 16; index++ {
		value := 0
		for offset := 0; offset < 8; offset++ {
			value = value<<1 | int(bits[index*8+offset])
		}
		seed[index] = byte(value)
	}
	return seed, nil
}

// encodeRecoverySeed 把 16 字节种子按 v0.4 §3.1 位序编码为 26 字符 Crockford。
func encodeRecoverySeed(seed []byte) string {
	var bits [128]byte
	for index, value := range seed {
		for offset := 0; offset < 8; offset++ {
			bits[index*8+offset] = (value >> (7 - offset)) & 1
		}
	}
	chars := make([]byte, 0, 26)
	for group := 0; group < 25; group++ {
		value := 0
		for offset := 0; offset < 5; offset++ {
			value = value<<1 | int(bits[group*5+offset])
		}
		chars = append(chars, crockfordAlphabet[value])
	}
	value := 0
	for offset := 125; offset < 128; offset++ {
		value = value<<1 | int(bits[offset])
	}
	chars = append(chars, crockfordAlphabet[value<<2])
	return string(chars)
}

// hkdfSHA256 实现 RFC 5869 HKDF-SHA256（salt 为空、指定 info、L=32）。
func hkdfSHA256(ikm, salt, info []byte, length int) []byte {
	if len(salt) == 0 {
		salt = make([]byte, sha256.Size)
	}
	extract := hmac.New(sha256.New, salt)
	extract.Write(ikm)
	prk := extract.Sum(nil)
	expand := hmac.New(sha256.New, prk)
	expand.Write(info)
	expand.Write([]byte{0x01})
	return expand.Sum(nil)[:length]
}

// evalRecoverySeedVector 校验恢复种子位序/编码 + HKDF 派生恢复密钥对/指纹（v0.4 §3.1）。
func evalRecoverySeedVector(vector map[string]any, expect map[string]any) (*assertRoots, error) {
	seedUtf8 := getString(vector, "seedUtf8")
	ikm, decodeErr := decodeRecoverySeed(seedUtf8)
	valid := decodeErr == nil
	if expectedValid, ok := expect["valid"].(bool); ok && expectedValid != valid {
		return nil, fmt.Errorf("recovery-seed 解码 valid=%v，期望 %v（%v）", valid, expectedValid, decodeErr)
	}
	if !valid {
		return &assertRoots{Static: map[string]any{}}, nil
	}
	if reencoded := encodeRecoverySeed(ikm); reencoded != seedUtf8 {
		return nil, fmt.Errorf("恢复种子往返编码不一致: %q != %q", reencoded, seedUtf8)
	}
	info := getString(vector, "hkdfInfo")
	if info == "" {
		info = "pod-recovery-v1"
	}
	derived := hkdfSHA256(ikm, nil, []byte(info), 32)
	publicKey := ed25519.NewKeyFromSeed(derived).Public().(ed25519.PublicKey)
	encodedPubkey := encodeBase64URL(publicKey)
	fingerprint := auth.Fingerprint(publicKey)
	if expected := getString(expect, "seedIkmHex"); expected != "" && expected != hex.EncodeToString(ikm) {
		return nil, fmt.Errorf("seedIkmHex = %q，期望 %q", hex.EncodeToString(ikm), expected)
	}
	if expected := getString(expect, "ed25519SeedHex"); expected != "" && expected != hex.EncodeToString(derived) {
		return nil, fmt.Errorf("ed25519SeedHex = %q，期望 %q", hex.EncodeToString(derived), expected)
	}
	if expected := getString(expect, "pubkeyBase64url"); expected != "" && expected != encodedPubkey {
		return nil, fmt.Errorf("recovery pubkey = %q，期望 %q", encodedPubkey, expected)
	}
	if expected := getString(expect, "fingerprint"); expected != "" && expected != fingerprint {
		return nil, fmt.Errorf("recovery fingerprint = %q，期望 %q", fingerprint, expected)
	}
	static := map[string]any{
		"recovery": map[string]any{
			"seedUtf8":        seedUtf8,
			"seedIkmHex":      hex.EncodeToString(ikm),
			"ed25519SeedHex":  hex.EncodeToString(derived),
			"pubkeyBase64url": encodedPubkey,
			"fingerprint":     fingerprint,
		},
	}
	return &assertRoots{Static: static}, nil
}

// evalEd25519Vector 校验 seed→pubkey、签名/验签与期望。
func evalEd25519Vector(testCase *Case, vector map[string]any, expect map[string]any) (*assertRoots, error) {
	_ = testCase
	static := make(map[string]any)
	var publicKey ed25519.PublicKey
	if seedHex := getString(vector, "seedHex"); seedHex != "" {
		seed, err := hex.DecodeString(seedHex)
		if err != nil || len(seed) != ed25519.SeedSize {
			return nil, fmt.Errorf("seedHex 非法: %v", err)
		}
		privateKey := ed25519.NewKeyFromSeed(seed)
		publicKey = privateKey.Public().(ed25519.PublicKey)
	}
	if pubkeyBase64 := getString(vector, "pubkeyBase64url"); pubkeyBase64 != "" {
		decoded, err := decodeBase64URL(pubkeyBase64)
		if err != nil || len(decoded) != ed25519.PublicKeySize {
			return nil, fmt.Errorf("vector.pubkeyBase64url 非法: %v", err)
		}
		if publicKey != nil && !publicKey.Equal(ed25519.PublicKey(decoded)) {
			return nil, fmt.Errorf("vector.pubkeyBase64url 与 seedHex 推导公钥不一致")
		}
		publicKey = ed25519.PublicKey(decoded)
	}

	// 消息：messageHex / messageUtf8。
	var message []byte
	if messageHex := getString(vector, "messageHex"); messageHex != "" {
		decoded, err := hex.DecodeString(messageHex)
		if err != nil {
			return nil, fmt.Errorf("vector.messageHex 非法: %v", err)
		}
		message = decoded
	} else if messageUtf8 := getString(vector, "messageUtf8"); messageUtf8 != "" {
		message = []byte(messageUtf8)
	}

	// 签名：signatureHex / signatureBase64url；seed 存在时也计算固定签名。
	if signatureHex := getString(vector, "signatureHex"); signatureHex != "" {
		decoded, err := hex.DecodeString(signatureHex)
		if err != nil || len(decoded) != ed25519.SignatureSize {
			return nil, fmt.Errorf("vector.signatureHex 非法: %v", err)
		}
		if publicKey == nil || !ed25519.Verify(publicKey, message, decoded) {
			if verify, ok := expect["verify"].(map[string]any); ok && getBool(verify, "valid") {
				return nil, fmt.Errorf("签名验签失败（期望 valid=true）")
			}
		}
		static["signature"] = map[string]any{
			"base64url":          encodeBase64URL(decoded),
			"decodedLengthBytes": int64(len(decoded)),
		}
	}

	signatureBase64 := getString(vector, "signatureBase64url")
	var signature []byte
	if signatureBase64 != "" {
		decoded, err := decodeBase64URL(signatureBase64)
		if err != nil {
			return nil, fmt.Errorf("vector.signatureBase64url 非法: %v", err)
		}
		signature = decoded
		static["signature"] = map[string]any{
			"base64url":          signatureBase64,
			"decodedLengthBytes": int64(len(decoded)),
		}
	}
	if seedHex := getString(vector, "seedHex"); seedHex != "" && signatureBase64 == "" && signature == nil {
		seed, _ := hex.DecodeString(seedHex)
		signature = ed25519.Sign(ed25519.NewKeyFromSeed(seed), message)
		static["signature"] = map[string]any{
			"base64url":          encodeBase64URL(signature),
			"decodedLengthBytes": int64(len(signature)),
		}
	}

	// 期望：verify（valid / 公钥）。
	if verify, ok := expect["verify"].(map[string]any); ok {
		valid := publicKey != nil && signature != nil && ed25519.Verify(publicKey, message, signature)
		if expectedValid := getBool(verify, "valid"); expectedValid != valid {
			return nil, fmt.Errorf("verify.valid = %v，期望 %v", valid, expectedValid)
		}
		if expectedPubkey := getString(verify, "pubkeyBase64url"); expectedPubkey != "" {
			actualPubkey := encodeBase64URL(publicKey)
			if expectedPubkey != actualPubkey {
				return nil, fmt.Errorf("verify.pubkeyBase64url = %q，期望 %q", actualPubkey, expectedPubkey)
			}
		}
		if expectedHex := getString(verify, "pubkeyHex"); expectedHex != "" {
			actualHex := hex.EncodeToString(publicKey)
			if !strings.EqualFold(expectedHex, actualHex) {
				return nil, fmt.Errorf("verify.pubkeyHex = %q，期望 %q", actualHex, expectedHex)
			}
		}
	}
	if publicKey != nil {
		static["pubkey"] = map[string]any{
			"base64url":          encodeBase64URL(publicKey),
			"hex":                hex.EncodeToString(publicKey),
			"decodedLengthBytes": int64(len(publicKey)),
		}
	}
	// 期望：固定签名逐字节（signatureHex）。
	if expectedSignatureHex := getString(expect, "signatureHex"); expectedSignatureHex != "" {
		if signature == nil {
			return nil, fmt.Errorf("expect.signatureHex 需要可用签名")
		}
		actual := hex.EncodeToString(signature)
		if !strings.EqualFold(actual, expectedSignatureHex) {
			return nil, fmt.Errorf("签名逐字节不一致: %s != %s", actual, expectedSignatureHex)
		}
	}
	return &assertRoots{Static: static}, nil
}

// evalCanonicalVector 校验 canonical 明文精确字节与候选变形。
func evalCanonicalVector(testCase *Case, vector map[string]any, expect map[string]any) (*assertRoots, error) {
	_ = testCase
	if specUtf8 := getString(vector, "specUtf8"); specUtf8 != "" {
		// canonical-trailing-and-crlf-are-invalid：候选变形均不得与 spec 等值。
		candidates := getSlice(vector, "candidates")
		results := make([]bool, 0, len(candidates))
		for _, item := range candidates {
			text, ok := item.(string)
			if !ok {
				results = append(results, false)
				continue
			}
			candidate := strings.ReplaceAll(text, "{spec}", specUtf8)
			results = append(results, unescapeCandidate(candidate) == specUtf8)
		}
		expectedValues := getSlice(expect, "candidateEqualsSpec")
		if len(expectedValues) != len(results) {
			return nil, fmt.Errorf("candidateEqualsSpec 长度 %d，期望 %d", len(results), len(expectedValues))
		}
		for index, expectedValue := range expectedValues {
			expectedBool, _ := expectedValue.(bool)
			if results[index] != expectedBool {
				return nil, fmt.Errorf("candidates[%d] equalsSpec = %v，期望 %v", index, results[index], expectedBool)
			}
		}
		return &assertRoots{Static: map[string]any{}}, nil
	}

	accountID := getString(vector, "accountId")
	deviceID := getString(vector, "deviceId")
	nonce := getString(vector, "nonce")
	at, _ := asInt(vector["at"])
	canonical := auth.CanonicalLogin(accountID, deviceID, nonce, at)
	static := map[string]any{
		"canonical": map[string]any{
			"utf8":            canonical,
			"hex":             hex.EncodeToString([]byte(canonical)),
			"utf8ByteLength":  int64(len(canonical)),
			"prefix":          "pod-v4-login\n",
			"separatorCount":  int64(strings.Count(canonical, "\n")),
			"endsWithNewline": strings.HasSuffix(canonical, "\n"),
			"atSegment":       fmt.Sprintf("%d", at),
			"includesCR":      strings.Contains(canonical, "\r"),
		},
	}
	if expectedCanonical, ok := expect["canonical"].(map[string]any); ok {
		if expectedUtf8 := getString(expectedCanonical, "utf8"); expectedUtf8 != "" && expectedUtf8 != canonical {
			return nil, fmt.Errorf("canonical.utf8 不一致: %q != %q", canonical, expectedUtf8)
		}
		if expectedHex := getString(expectedCanonical, "hex"); expectedHex != "" {
			actualHex := hex.EncodeToString([]byte(canonical))
			if !strings.EqualFold(expectedHex, actualHex) {
				return nil, fmt.Errorf("canonical.hex 不一致: %s != %s", actualHex, expectedHex)
			}
		}
		if expectedLength, ok := asInt(expectedCanonical["utf8ByteLength"]); ok && expectedLength != int64(len(canonical)) {
			return nil, fmt.Errorf("canonical.utf8ByteLength = %d，期望 %d", len(canonical), expectedLength)
		}
	}
	return &assertRoots{Static: static}, nil
}

// unescapeCandidate 把 candidates 中的 \\n / \\r\\n / \\u0020 文本还原为真实字符后比较。
func unescapeCandidate(text string) string {
	replacer := strings.NewReplacer(`\n`, "\n", `\r`, "\r", `\u0020`, " ")
	return replacer.Replace(text)
}

// evalSignatureFormatVector 校验签名结构合法性判定与 API 错误码映射。
func evalSignatureFormatVector(vector map[string]any, expect map[string]any) (*assertRoots, error) {
	candidates := getSlice(vector, "signatureCandidates")
	results := make([]bool, 0, len(candidates))
	for _, item := range candidates {
		text, ok := item.(string)
		if !ok {
			results = append(results, false)
			continue
		}
		results = append(results, signatureFormatValid(text))
	}
	expectedValues := getSlice(expect, "formatValid")
	if len(expectedValues) != len(results) {
		return nil, fmt.Errorf("formatValid 长度 %d，期望 %d", len(results), len(expectedValues))
	}
	for index, expectedValue := range expectedValues {
		expectedBool, _ := expectedValue.(bool)
		if results[index] != expectedBool {
			return nil, fmt.Errorf("signatureCandidates[%d] formatValid = %v，期望 %v", index, results[index], expectedBool)
		}
	}
	if clientExpect, ok := expect["clientExpect"].(map[string]any); ok {
		if err := checkClientExpect(clientExpect); err != nil {
			return nil, err
		}
	}
	return &assertRoots{Static: map[string]any{}}, nil
}

// signatureFormatValid 按接口格式判定签名结构合法性（base64url 无填充、64 字节）。
func signatureFormatValid(text string) bool {
	if text == "" {
		return false
	}
	decoded, err := decodeBase64URL(text)
	return err == nil && len(decoded) == ed25519.SignatureSize
}

// checkClientExpect 校验「纯向量 → API 错误码」在实现错误矩阵中的映射（api.StatusForCode）。
func checkClientExpect(clientExpect map[string]any) error {
	status, _ := asInt(clientExpect["status"])
	code := getString(clientExpect, "code")
	if code == "" {
		return fmt.Errorf("clientExpect 缺少 code")
	}
	actualStatus := api.StatusForCode(code)
	if actualStatus != int(status) {
		return fmt.Errorf("clientExpect: code %q 的状态码 = %d，期望 %d（实现错误矩阵不一致）", code, actualStatus, status)
	}
	if actualStatus == http.StatusOK {
		return fmt.Errorf("clientExpect: code %q 不应映射 200", code)
	}
	return nil
}

// getBool 取对象中的布尔值。
func getBool(object map[string]any, key string) bool {
	if object == nil {
		return false
	}
	value, _ := object[key].(bool)
	return value
}

// validateAuthMaterials 复核 auth/01 的 materials 与固定向量一致（防止 fixtures 自相矛盾）。
func validateAuthMaterials(pack *Pack) error {
	materials := getMap(pack.Raw, "materials")
	if materials == nil {
		return nil
	}
	// RFC 8032 Test 1/2/3：seed → pubkey。
	for name := range materials {
		entry := getMap(materials, name)
		if entry == nil {
			continue
		}
		seedHex := getString(entry, "seedHex")
		pubkeyHex := getString(entry, "pubkeyHex")
		if seedHex == "" || pubkeyHex == "" {
			continue
		}
		seed, err := hex.DecodeString(seedHex)
		if err != nil || len(seed) != ed25519.SeedSize {
			return fmt.Errorf("materials.%s.seedHex 非法", name)
		}
		derived := hex.EncodeToString(ed25519.NewKeyFromSeed(seed).Public().(ed25519.PublicKey))
		if !strings.EqualFold(derived, pubkeyHex) {
			return fmt.Errorf("materials.%s: seedHex 推导公钥 %s 与 pubkeyHex %s 不一致", name, derived, pubkeyHex)
		}
	}
	// canonicalLogin：canonical 字节、长度与固定签名（v0.4：canonical 含 role）。
	login := getMap(materials, "canonicalLogin")
	if login == nil {
		return nil
	}
	role := getString(login, "role")
	if role == "" {
		role = "app"
	}
	canonical := auth.CanonicalLoginV4(getString(login, "accountId"), getString(login, "deviceId"),
		auth.Role(role), getString(login, "nonce"), seedMS(login, "at"))
	if expected := getString(login, "canonicalUtf8"); expected != "" && expected != canonical {
		return fmt.Errorf("materials.canonicalLogin.canonicalUtf8 与冻结格式不一致")
	}
	if expectedLength, ok := asInt(login["utf8ByteLength"]); ok && expectedLength != int64(len(canonical)) {
		return fmt.Errorf("materials.canonicalLogin.utf8ByteLength = %d，期望 %d", len(canonical), expectedLength)
	}
	test1 := getMap(materials, "rfc8032Test1")
	if test1 != nil {
		seed, _ := hex.DecodeString(getString(test1, "seedHex"))
		signature := ed25519.Sign(ed25519.NewKeyFromSeed(seed), []byte(canonical))
		if expected := getString(login, "signatureBase64url"); expected != "" && expected != encodeBase64URL(signature) {
			return fmt.Errorf("materials.canonicalLogin.signatureBase64url 与固定 seed 签名不一致")
		}
		if expected := getString(login, "signatureHex"); expected != "" && !strings.EqualFold(expected, hex.EncodeToString(signature)) {
			return fmt.Errorf("materials.canonicalLogin.signatureHex 与固定 seed 签名不一致")
		}
	}
	return nil
}
