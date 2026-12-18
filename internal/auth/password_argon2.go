// 本文件是 PasswordHasher 的 Argon2id 默认实现（S4 §3.1：m=64 MiB、t=3、p=2、salt 16B、hash 32B）。
//
// 依赖说明（重要）：
//   - 唯一使用 golang.org/x/crypto/argon2；该模块在 P1-A 的 go.mod 注释中已登记为
//     「Argon2id 密码哈希预留（S4 §3.1）；Batch 2 的 auth 引入」，不属于新增第三方依赖类别
//     （不引入限流/加密框架；限流仍为 auth/limiter.go 的内存实现）；
//   - go.mod 的 require 行不在本任务写入范围：集成构建前需 lead 执行
//     `go get golang.org/x/crypto` 或 `go mod tidy` 生成 require/go.sum；
//   - 如需完全规避该依赖：删除本文件，并在装配处注入其它 PasswordHasher（Register 会 fail closed 返回 500）。
package auth

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"golang.org/x/crypto/argon2"
)

// 密码哈希默认参数（S4 §3.1 建议值）。
const (
	// DefaultArgon2Memory 是内存开销（KiB），默认 64 MiB。
	DefaultArgon2Memory uint32 = 64 * 1024
	// DefaultArgon2Iterations 是迭代次数，默认 3。
	DefaultArgon2Iterations uint32 = 3
	// DefaultArgon2Parallelism 是并行度，默认 2。
	DefaultArgon2Parallelism uint8 = 2
	// DefaultArgon2SaltLength 是 salt 字节数，默认 16。
	DefaultArgon2SaltLength uint32 = 16
	// DefaultArgon2KeyLength 是输出 hash 字节数，默认 32。
	DefaultArgon2KeyLength uint32 = 32
	// argon2Identifier 是 PHC 字符串的算法标识。
	argon2Identifier = "argon2id"
	// argon2Version 是 Argon2 版本（v=19 对应 0x13）。
	argon2Version = argon2.Version
)

// ErrInvalidPasswordHash 表示库内 PHC 字符串不可解析（数据损坏，按内部错误处理）。
var ErrInvalidPasswordHash = errors.New("auth: 密码哈希格式非法")

// Argon2idHasher 是 PasswordHasher 的 Argon2id 实现；零值不可用，需 NewArgon2idHasher 构造。
type Argon2idHasher struct {
	memory      uint32
	iterations  uint32
	parallelism uint8
	saltLength  uint32
	keyLength   uint32
	random      io.Reader
}

// NewArgon2idHasher 构造 Argon2id 哈希器；参数为 0 时使用 S4 §3.1 默认值。
func NewArgon2idHasher(memory, iterations uint32, parallelism uint8, saltLength, keyLength uint32) *Argon2idHasher {
	if memory == 0 {
		memory = DefaultArgon2Memory
	}
	if iterations == 0 {
		iterations = DefaultArgon2Iterations
	}
	if parallelism == 0 {
		parallelism = DefaultArgon2Parallelism
	}
	if saltLength == 0 {
		saltLength = DefaultArgon2SaltLength
	}
	if keyLength == 0 {
		keyLength = DefaultArgon2KeyLength
	}
	return &Argon2idHasher{
		memory:      memory,
		iterations:  iterations,
		parallelism: parallelism,
		saltLength:  saltLength,
		keyLength:   keyLength,
		random:      rand.Reader,
	}
}

// Hash 计算密码的 PHC 字符串：$argon2id$v=19$m=...,t=...,p=...$<salt>$<hash>（无填充标准 base64）。
func (h *Argon2idHasher) Hash(password string) (string, error) {
	salt := make([]byte, h.saltLength)
	if _, err := io.ReadFull(h.random, salt); err != nil {
		return "", fmt.Errorf("auth: 生成密码 salt: %w", err)
	}
	key := argon2.IDKey([]byte(password), salt, h.iterations, h.memory, h.parallelism, h.keyLength)
	return fmt.Sprintf("$%s$v=%d$m=%d,t=%d,p=%d$%s$%s",
		argon2Identifier, argon2Version, h.memory, h.iterations, h.parallelism,
		base64.RawStdEncoding.EncodeToString(salt),
		base64.RawStdEncoding.EncodeToString(key)), nil
}

// Verify 校验明文密码是否匹配 PHC 字符串（按字符串内参数计算，支持参数演进）。
func (h *Argon2idHasher) Verify(encodedHash, password string) (bool, error) {
	params, salt, expected, err := parseArgon2idHash(encodedHash)
	if err != nil {
		return false, err
	}
	actual := argon2.IDKey([]byte(password), salt,
		params.iterations, params.memory, params.parallelism, params.keyLength)
	return subtle.ConstantTimeCompare(actual, expected) == 1, nil
}

// argon2Params 是从 PHC 字符串解析出的参数。
type argon2Params struct {
	memory      uint32
	iterations  uint32
	parallelism uint8
	keyLength   uint32
}

// parseArgon2idHash 解析 PHC 字符串（$argon2id$v=19$m=...,t=...,p=...$salt$hash）。
func parseArgon2idHash(encodedHash string) (argon2Params, []byte, []byte, error) {
	var params argon2Params
	parts := strings.Split(encodedHash, "$")
	if len(parts) != 6 || parts[0] != "" || parts[1] != argon2Identifier {
		return params, nil, nil, ErrInvalidPasswordHash
	}
	if parts[2] != "v="+strconv.Itoa(argon2Version) {
		return params, nil, nil, ErrInvalidPasswordHash
	}
	for _, item := range strings.Split(parts[3], ",") {
		key, value, ok := strings.Cut(item, "=")
		if !ok {
			return params, nil, nil, ErrInvalidPasswordHash
		}
		parsed, err := strconv.ParseUint(value, 10, 32)
		if err != nil {
			return params, nil, nil, ErrInvalidPasswordHash
		}
		switch key {
		case "m":
			params.memory = uint32(parsed)
		case "t":
			params.iterations = uint32(parsed)
		case "p":
			if parsed > 255 {
				return params, nil, nil, ErrInvalidPasswordHash
			}
			params.parallelism = uint8(parsed)
		default:
			return params, nil, nil, ErrInvalidPasswordHash
		}
	}
	salt, err := base64.RawStdEncoding.DecodeString(parts[4])
	if err != nil || len(salt) == 0 {
		return params, nil, nil, ErrInvalidPasswordHash
	}
	expected, err := base64.RawStdEncoding.DecodeString(parts[5])
	if err != nil || len(expected) == 0 {
		return params, nil, nil, ErrInvalidPasswordHash
	}
	params.keyLength = uint32(len(expected))
	return params, salt, expected, nil
}

// 编译期断言：Argon2idHasher 实现 PasswordHasher。
var _ PasswordHasher = (*Argon2idHasher)(nil)
