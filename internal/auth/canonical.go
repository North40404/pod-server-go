// 本文件实现挑战-签名登录的密码学原语：冻结的 canonical string、ed25519 签发/验签、
// 以及协议要求的 base64url（无填充）编码解码。
//
// 冻结口径（草案 §2.3、01 §6.2；fixtures auth/01 逐字节锁定）：
//
//		pod-v4-login\n<accountId>\n<deviceId>\n<nonce>\n<at>
//
//	  - UTF-8；固定顺序；分隔符单个 LF（0x0A）；**结尾不加换行**；
//	  - at 为十进制毫秒整数、无前导零/正负号；
//	  - accountId/deviceId/nonce 原样拼接（不 trim、不改大小写）；
//	  - 签名 = ed25519(私钥, canonical 字节)，签名与公钥均为 base64url（无填充）。
//
// 服务端重建 canonical 时必须用**自己保存的 nonce/at**，请求体字段只用于定位挑战记录（草案 §2.3）。
package auth

import (
	"crypto/ed25519"
	"encoding/base64"
	"strconv"
)

// CanonicalLoginPrefix 是登录 canonical 的用途前缀；其它签名用途统一 pod-v4-<purpose>（01 §6.2）。
const CanonicalLoginPrefix = "pod-v4-login"

// 协议冻结的长度常量（草案 §2.1/§2.3）。
const (
	// PubkeyLength 是 base64url(无填充) 的 32 字节 Ed25519 公钥长度（43 字符）。
	PubkeyLength = 43
	// SignatureLength 是 base64url(无填充) 的 64 字节签名长度（86 字符）。
	SignatureLength = 86
	// NonceLength 是 base64url(无填充) 的 32 字节 nonce 长度（43 字符）。
	NonceLength = 43
	// TokenLength 是 base64url(无填充) 的 32 字节 token 明文长度（43 字符）。
	TokenLength = 43
	// PubkeyBytes / SignatureBytes / SecretBytes 是解码后的原始字节长度。
	PubkeyBytes    = ed25519.PublicKeySize // 32
	SignatureBytes = ed25519.SignatureSize // 64
	SecretBytes    = 32                    // nonce / token 的 CSPRNG 字节数
)

// canonicalEncoding 是协议唯一的 base64 变体：URL 安全、无填充（01 §3.1）。
var canonicalEncoding = base64.RawURLEncoding

// CanonicalLogin 按冻结口径构造登录 canonical string（结尾不加换行）。
func CanonicalLogin(accountID, deviceID, nonce string, at int64) string {
	return CanonicalLoginPrefix + "\n" + accountID + "\n" + deviceID + "\n" + nonce + "\n" + strconv.FormatInt(at, 10)
}

// SignLogin 用设备私钥对登录 canonical 签名，返回 base64url(无填充) 签名（86 字符）。
//
// 生产路径由客户端签名，本函数供服务端测试与 fixtures 复算使用。
func SignLogin(privateKey ed25519.PrivateKey, accountID, deviceID, nonce string, at int64) string {
	return EncodeSignature(ed25519.Sign(privateKey, []byte(CanonicalLogin(accountID, deviceID, nonce, at))))
}

// VerifyLogin 用设备已登记公钥校验登录签名（不接受请求自带公钥，草案 §2.4）。
// canonical 必须由服务端保存的 nonce/at 重建；signature 为解码后的 64 字节。
func VerifyLogin(publicKey ed25519.PublicKey, canonical string, signature []byte) bool {
	if len(publicKey) != ed25519.PublicKeySize || len(signature) != ed25519.SignatureSize {
		return false
	}
	return ed25519.Verify(publicKey, []byte(canonical), signature)
}

// EncodeSignature 把 64 字节签名编码为协议要求的 base64url(无填充) 形式。
func EncodeSignature(signature []byte) string {
	return canonicalEncoding.EncodeToString(signature)
}

// DecodeSignature 严格解码 base64url(无填充) 签名：非 base64url（含带填充）或非 64 字节 → 结构非法。
//
// 结构非法在登录流程中先于 nonce 校验返回 400 invalid_signature（草案 §2.3，N2 #7）。
func DecodeSignature(encoded string) ([]byte, error) {
	raw, err := canonicalEncoding.DecodeString(encoded)
	if err != nil || len(raw) != SignatureBytes {
		return nil, newError(CodeInvalidSignature, messageInvalidSignature)
	}
	return raw, nil
}

// DecodePublicKey 严格解码 base64url(无填充) 的 32 字节 Ed25519 公钥（43 字符，不带 PEM/SPKI）。
func DecodePublicKey(encoded string) (ed25519.PublicKey, error) {
	raw, err := canonicalEncoding.DecodeString(encoded)
	if err != nil || len(raw) != PubkeyBytes {
		return nil, newError(CodeInvalidPubkey, messageInvalidPubkey)
	}
	return ed25519.PublicKey(raw), nil
}

// EncodePublicKey 把 Ed25519 公钥编码为协议要求的 base64url(无填充) 形式。
func EncodePublicKey(publicKey ed25519.PublicKey) string {
	return canonicalEncoding.EncodeToString(publicKey)
}

// EncodeBase64URL 是协议 base64url（无填充）编码的公开别名，供 nonce/token/配对码摘要使用。
func EncodeBase64URL(raw []byte) string {
	return canonicalEncoding.EncodeToString(raw)
}

// DecodeBase64URL 是协议 base64url（无填充）解码的公开别名。
func DecodeBase64URL(encoded string) ([]byte, error) {
	return canonicalEncoding.DecodeString(encoded)
}
