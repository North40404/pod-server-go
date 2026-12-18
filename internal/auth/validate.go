// 本文件实现认证域请求字段的规范化与校验（账号系统规范 v0.3 §2/§3/§5、S4 §3.1）。
//
// 规则（冻结）：
//   - accountId：服务端 CSPRNG 生成，13 个 Crockford base32 小写字符（65-bit，字符集
//     `0123456789abcdefghjkmnpqrstvwxyz`，无前缀、无语义、无递增）；登录/找回输入先 trim +
//     转小写再按同一正则校验；
//   - password：8–128 个 Unicode 码点，禁 NUL 与首尾空白（不强制复杂度）；
//   - nickname：1–32 个字符（可选，缺省 `Pod 用户`；注销后清空）；
//   - pubkey：base64url(无填充) 的 32 字节 Ed25519 公钥；
//   - 设备名：权威在服务端；注册/找回/入网未自报名字时按 platform 分配默认名
//     （android → `Pod移动端`；其它/未知/缺省 → `Pod桌面端`）；仅当前设备可改名
//     （trim 后 1–32 字符、禁控制字符、可重名）；platform 仅 windows/android/linux/macos/other。
package auth

import (
	"crypto/ed25519"
	"io"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

// 账号系统 v0.3 冻结常量。
const (
	// AccountIDLength 是 accountId 固定字符数（13 × 5 bit = 65 bit）。
	AccountIDLength = 13
	// accountIDRandomBytes 是生成 accountId 读取的熵源字节数（72 bit，取前 65 bit）。
	accountIDRandomBytes = 9
	// DefaultNickname 是注册未提供昵称时的默认显示名（账号系统 v0.3 §3.1/§5）。
	DefaultNickname = "Pod 用户"
	// DefaultDeviceNameAndroid 是 android 平台新设备的服务端默认名。
	DefaultDeviceNameAndroid = "Pod移动端"
	// DefaultDeviceNameDesktop 是桌面端及其它/未知/缺省平台新设备的服务端默认名。
	DefaultDeviceNameDesktop = "Pod桌面端"
)

// accountIDAlphabet 是 Crockford base32 小写字符集（去掉 i l o u，避免手抄歧义）。
const accountIDAlphabet = "0123456789abcdefghjkmnpqrstvwxyz"

// accountIDPattern 是账号系统 v0.3 §2.1 冻结正则（13 位 Crockford base32 小写）。
var accountIDPattern = regexp.MustCompile(`^[0-9abcdefghjkmnpqrstvwxyz]{13}$`)

// platformValues 是 devices.platform 的库级枚举（schema v3 CHECK）。
var platformValues = map[string]struct{}{
	"windows": {},
	"android": {},
	"linux":   {},
	"macos":   {},
	"other":   {},
}

// GenerateAccountID 用密码学安全随机生成 13 字符 Crockford base32 小写 accountId：
// 读 9 字节（72 bit）取前 65 bit、按 5 bit 一组编码为 13 个字符（每位均匀随机）。
func GenerateAccountID(random io.Reader) (string, error) {
	raw := make([]byte, accountIDRandomBytes)
	if _, err := io.ReadFull(random, raw); err != nil {
		return "", wrapError(CodeInternal, messageInternal, err)
	}
	return encodeAccountID(raw), nil
}

// encodeAccountID 把熵源字节按 MSB-first 取前 65 bit 编码为 13 个 Crockford 字符
// （独立函数便于单测固定字节 → 固定 ID）。
func encodeAccountID(raw []byte) string {
	var (
		encoded [AccountIDLength]byte
		accum   uint32
		bits    int
		written int
	)
	for _, value := range raw {
		accum = accum<<8 | uint32(value)
		bits += 8
		for bits >= 5 && written < AccountIDLength {
			bits -= 5
			encoded[written] = accountIDAlphabet[(accum>>uint(bits))&31]
			written++
			accum &= (1 << uint(bits)) - 1
		}
		if written == AccountIDLength {
			break
		}
	}
	return string(encoded[:])
}

// NormalizeAccountID 规范化 accountId 输入：trim + 转小写，再按冻结正则校验。
// 失败返回 false（找回/登录/加好友等调用方按协议映射错误码）。
func NormalizeAccountID(raw string) (string, bool) {
	normalized := strings.ToLower(strings.TrimSpace(raw))
	if !accountIDPattern.MatchString(normalized) {
		return "", false
	}
	return normalized, true
}

// ValidAccountID 判断字符串是否是规范形式的 accountId（13 字符 Crockford base32 小写）。
func ValidAccountID(raw string) bool {
	return accountIDPattern.MatchString(raw)
}

// ValidatePassword 校验密码规则：8–128 个 Unicode 码点、禁 NUL、禁首尾空白（01 §4.3）。
func ValidatePassword(password string) *Error {
	length := utf8.RuneCountInString(password)
	if length < 8 || length > 128 {
		return newError(CodeInvalidPassword, messageInvalidPassword)
	}
	if strings.IndexByte(password, 0) >= 0 {
		return newError(CodeInvalidPassword, messageInvalidPassword)
	}
	if strings.TrimSpace(password) != password {
		return newError(CodeInvalidPassword, messageInvalidPassword)
	}
	return nil
}

// NormalizeNickname 规范化昵称：缺省/空白回退到默认昵称 `Pod 用户`，
// 规则 1–32 个 Unicode 码点且禁控制字符（账号系统 v0.3 §5）。
func NormalizeNickname(raw string) (string, *Error) {
	nickname := strings.TrimSpace(raw)
	if nickname == "" {
		nickname = DefaultNickname
	}
	if !validHumanText(nickname, 1, 32) {
		return "", newError(CodeInvalidNickname, messageInvalidNickname)
	}
	return nickname, nil
}

// NormalizeDeviceName 规范化设备名：trim 后 1–32 字符、禁控制字符。
func NormalizeDeviceName(raw string) (string, *Error) {
	name := strings.TrimSpace(raw)
	if !validHumanText(name, 1, 32) {
		return "", newError(CodeInvalidDeviceName, messageInvalidDeviceName)
	}
	return name, nil
}

// DefaultDeviceName 返回按平台分配的服务端默认设备名：platform 经 trim + 小写后为 android →
// `Pod移动端`，其余（windows/linux/macos/other/未知/缺省）→ `Pod桌面端`。
// 设备名权威在服务端：注册/找回/新设备入网未自报名字时使用；客户端认证请求不再上传设备名。
func DefaultDeviceName(platform string) string {
	if strings.ToLower(strings.TrimSpace(platform)) == "android" {
		return DefaultDeviceNameAndroid
	}
	return DefaultDeviceNameDesktop
}

// ParseDevicePubkey 解码并校验设备公钥（32 字节 Ed25519，base64url 无填充）。
func ParseDevicePubkey(raw string) (ed25519.PublicKey, *Error) {
	publicKey, err := DecodePublicKey(raw)
	if err != nil {
		return nil, newError(CodeInvalidPubkey, messageInvalidPubkey)
	}
	return publicKey, nil
}

// ParseRecoveryPubkey 解码并校验恢复公钥（与设备公钥同为 32 字节 Ed25519）。
func ParseRecoveryPubkey(raw string) (ed25519.PublicKey, *Error) {
	publicKey, err := DecodePublicKey(raw)
	if err != nil {
		return nil, newError(CodeInvalidRecoveryPubkey, messageInvalidRecoveryPubkey)
	}
	return publicKey, nil
}

// NormalizePlatform 规范化 platform 展示字段：空 → nil；未知取值降级为 "other"（库级 CHECK 兜底）。
func NormalizePlatform(raw string) *string {
	platform := strings.ToLower(strings.TrimSpace(raw))
	if platform == "" {
		return nil
	}
	if _, ok := platformValues[platform]; !ok {
		platform = "other"
	}
	return &platform
}

// validHumanText 判断 s 的码点数在 [min,max] 且不含控制字符（昵称/设备名共用）。
func validHumanText(s string, minLength, maxLength int) bool {
	length := utf8.RuneCountInString(s)
	if length < minLength || length > maxLength {
		return false
	}
	for _, char := range s {
		if unicode.IsControl(char) {
			return false
		}
	}
	return true
}

// deviceIDPattern 仅用于日志与键空间约束：格式合法的 ID 才有界。
var deviceIDPattern = regexp.MustCompile(`^d[1-9][0-9]{0,18}$`)

// LooksLikeDeviceID 判断字符串是否符合设备 ID 形态（d{n}）。
func LooksLikeDeviceID(raw string) bool {
	return deviceIDPattern.MatchString(raw)
}
