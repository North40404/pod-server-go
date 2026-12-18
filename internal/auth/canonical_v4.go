// v0.4 登录系统的 canonical 与设备指纹原语（登录与设备信任规范 v0.4 §3/§5/§6）。
//
// 所有 canonical 均为 UTF-8、LF 分隔、结尾不加 LF；数值一律十进制毫秒。
// roles 的数组序列化固定为：只允许 app/harness、去重、按字典序（app < harness）
// 用单个逗号连接（如 app、harness、app,harness），存储 roles_json 不参与 canonical。
package auth

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"strconv"
	"strings"
)

const (
	// CanonicalPasswordLoginPrefix 是密码+设备签名登录的域前缀。
	CanonicalPasswordLoginPrefix = "pod-v4-password-login"
	// CanonicalRecoveryProofPrefix 是注册时恢复公钥持有证明的域前缀。
	CanonicalRecoveryProofPrefix = "pod-v4-recovery-proof"
	// CanonicalDeviceRequestPrefix 是新设备/桥接创建 pending 的域前缀。
	CanonicalDeviceRequestPrefix = "pod-v4-device-request"
	// CanonicalApproveDevicePrefix 是老设备批准 pending 的域前缀。
	CanonicalApproveDevicePrefix = "pod-v4-approve-device"
	// CanonicalRecoverPrefix 是恢复种子签名找回的域前缀。
	CanonicalRecoverPrefix = "pod-v4-recover"

	// FingerprintHexLength 是设备指纹长度（SHA-256(raw32)[0:8] 小写 hex）。
	FingerprintHexLength = 16
)

// CanonicalLoginV4 在 v0.4 登录 canonical 中加入 role，防止同设备跨角色复用签名。
func CanonicalLoginV4(accountID, deviceID string, role Role, nonce string, at int64) string {
	return CanonicalLoginPrefix + "\n" + accountID + "\n" + deviceID + "\n" + string(role) + "\n" +
		nonce + "\n" + strconv.FormatInt(at, 10)
}

// CanonicalPasswordLogin 构造密码+设备签名登录 canonical；角色固定字面量 app。
func CanonicalPasswordLogin(accountID, deviceID, nonce string, at int64) string {
	return CanonicalPasswordLoginPrefix + "\n" + accountID + "\n" + deviceID + "\napp\n" +
		nonce + "\n" + strconv.FormatInt(at, 10)
}

// CanonicalRecoveryProof 构造注册时恢复公钥持有证明 canonical。
func CanonicalRecoveryProof(recoveryPubkey string, at int64) string {
	return CanonicalRecoveryProofPrefix + "\n" + recoveryPubkey + "\n" + strconv.FormatInt(at, 10)
}

// CanonicalDeviceRequest 构造新设备创建 pending 的 proof canonical。
func CanonicalDeviceRequest(accountID string, roles []string, newDevicePubkey string, at int64) (string, *Error) {
	rolesText, err := CanonicalRoles(roles)
	if err != nil {
		return "", err
	}
	return CanonicalDeviceRequestPrefix + "\n" + accountID + "\n" + rolesText + "\n" +
		newDevicePubkey + "\n" + strconv.FormatInt(at, 10), nil
}

// CanonicalApproveDevice 构造老设备批准 pending 的 canonical。
func CanonicalApproveDevice(accountID, requestID, newDevicePubkey, fingerprint string, roles []string, at int64) (string, *Error) {
	rolesText, err := CanonicalRoles(roles)
	if err != nil {
		return "", err
	}
	return CanonicalApproveDevicePrefix + "\n" + accountID + "\n" + requestID + "\n" +
		newDevicePubkey + "\n" + fingerprint + "\n" + rolesText + "\n" +
		strconv.FormatInt(at, 10), nil
}

// CanonicalRecover 构造恢复种子签名找回的 canonical。
func CanonicalRecover(accountID, newDevicePubkey, newRecoveryPubkey, newPasswordHash, nonce string, at int64) string {
	return CanonicalRecoverPrefix + "\n" + accountID + "\n" + newDevicePubkey + "\n" +
		newRecoveryPubkey + "\n" + newPasswordHash + "\n" + nonce + "\n" +
		strconv.FormatInt(at, 10)
}

// CanonicalRoles 把角色集合冻结为字典序逗号串；空集合/未知角色/重复以外的非法值报错。
func CanonicalRoles(roles []string) (string, *Error) {
	if len(roles) == 0 {
		return "", newError(CodeInvalidRoles, messageInvalidRoles)
	}
	seen := make(map[string]struct{}, len(roles))
	for _, role := range roles {
		if role != string(RoleApp) && role != string(RoleHarness) {
			return "", newError(CodeInvalidRoles, messageInvalidRoles)
		}
		seen[role] = struct{}{}
	}
	ordered := make([]string, 0, len(seen))
	for role := range seen {
		ordered = append(ordered, role)
	}
	sort.Strings(ordered)
	return strings.Join(ordered, ","), nil
}

// Fingerprint 返回 SHA-256(raw 32B Ed25519 pubkey) 前 8 字节的小写 16 hex。
func Fingerprint(publicKey ed25519.PublicKey) string {
	sum := sha256.Sum256(publicKey)
	return hex.EncodeToString(sum[:8])
}

// NewPasswordHash 返回 SHA-256(UTF-8 原样密码) 的小写 hex 64；不做 Unicode 归一化/trim。
func NewPasswordHash(password string) string {
	sum := sha256.Sum256([]byte(password))
	return hex.EncodeToString(sum[:])
}

// VerifyCanonical 用已登记公钥校验任意 canonical 的 ed25519 签名。
func VerifyCanonical(publicKey ed25519.PublicKey, canonical string, signature []byte) bool {
	return len(publicKey) == ed25519.PublicKeySize &&
		len(signature) == ed25519.SignatureSize &&
		ed25519.Verify(publicKey, []byte(canonical), signature)
}
