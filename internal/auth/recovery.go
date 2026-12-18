// 本文件实现一次性恢复口令（recoveryCode）的生成、摘要与显示格式。
//
// 契约（S4 §3.1、01 §4.7/§11）：
//   - 20 字符 Crockford base32（≈100 bit），一次性返回给客户端离线保存；
//   - 服务端只存 sha256(规范化口令) hex 摘要 + created_at（高熵口令无需慢哈希）；
//   - 显示形如 `XXXX-XXXX-XXXX-XXXX-XXXX`（5 组 4 字符）；比对恒时（DigestEqual）；
//   - 找回/重签端点不在本任务范围，但摘要/比对原语在此统一实现，避免各处自写。
package auth

import (
	"io"
	"strings"
)

// 恢复口令参数（01 §4.7：20 字符、5 组 4 字符）。
const (
	// recoveryCodeLength 是恢复口令字符数（20 字符 × 5 bit = 100 bit）。
	recoveryCodeLength = 20
	// recoveryCodeBytes 是熵源字节数（13 字节 = 104 bit，取前 100 bit）。
	recoveryCodeBytes = 13
	// recoveryDisplayGroup 是显示分组长度（每 4 字符一组）。
	recoveryDisplayGroup = 4
)

// GenerateRecoveryCode 生成恢复口令：返回显示形（含连字符）与 sha256 摘要（hex）。
func GenerateRecoveryCode(random io.Reader) (display, digest string, err error) {
	buffer := make([]byte, recoveryCodeBytes)
	if _, err := io.ReadFull(random, buffer); err != nil {
		return "", "", wrapError(CodeInternal, messageInternal, err)
	}
	// 13 字节 base32 编码为 21 字符（104 bit），取前 20 字符 = 前 100 bit，余下 4 bit 丢弃。
	code := crockfordEncoding.EncodeToString(buffer)[:recoveryCodeLength]
	return FormatRecoveryCode(code), RecoveryDigest(code), nil
}

// recoveryAlphabet 是恢复口令的 Crockford base32 大写字符集（去 i l o u）。
const recoveryAlphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

// ValidNormalizedRecoveryCode 判断归一化后的恢复口令是否符合 20 字符 Crockford base32
// （账号系统 v0.3 §3.5：忽略大小写/连字符/空格后统一转大写校验；格式错误不进入账号失败桶）。
func ValidNormalizedRecoveryCode(code string) bool {
	if len(code) != recoveryCodeLength {
		return false
	}
	for index := 0; index < len(code); index++ {
		if !strings.ContainsRune(recoveryAlphabet, rune(code[index])) {
			return false
		}
	}
	return true
}

// RecoveryDigest 返回规范化恢复口令的 sha256 hex 摘要（落库到 accounts.recovery_hash）。
func RecoveryDigest(code string) string {
	return sha256Hex([]byte(NormalizeRecoveryCode(code)))
}

// NormalizeRecoveryCode 归一化恢复口令：去连字符/空白、转大写（Crockford 大小写不敏感）。
func NormalizeRecoveryCode(raw string) string {
	normalized := make([]rune, 0, recoveryCodeLength)
	for _, char := range raw {
		switch char {
		case '-', ' ', '\t', '\n', '\r':
			continue
		default:
			normalized = append(normalized, toUpperRune(char))
		}
	}
	return string(normalized)
}

// FormatRecoveryCode 把 20 字符恢复口令格式化为 5 组 4 字符的显示形。
func FormatRecoveryCode(code string) string {
	if len(code) != recoveryCodeLength {
		return code
	}
	groups := make([]string, 0, recoveryCodeLength/recoveryDisplayGroup)
	for start := 0; start < recoveryCodeLength; start += recoveryDisplayGroup {
		groups = append(groups, code[start:start+recoveryDisplayGroup])
	}
	return joinWithDash(groups)
}

// toUpperRune 把 ASCII 小写字母转大写（恢复口令只含 Crockford 字母表，无需处理非 ASCII）。
func toUpperRune(char rune) rune {
	if char >= 'a' && char <= 'z' {
		return char - ('a' - 'A')
	}
	return char
}

// joinWithDash 用连字符连接分组。
func joinWithDash(groups []string) string {
	result := ""
	for index, group := range groups {
		if index > 0 {
			result += "-"
		}
		result += group
	}
	return result
}
