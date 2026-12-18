// 本文件实现设备增补（配对码）的后端接口与默认内存实现。
//
// 契约（草案 §2.2、01 §5.3、S4 §3.3）：
//   - 配对码 8 字符 Crockford base32（40 bit），显示形如 `K7M2-9QXA`；
//   - TTL 120s、一次性；同账号最多 3 个未用码（新码挤掉最旧）；
//   - 不存在/过期/已用统一返回 400 invalid_pairing_code（不区分原因，防探测）；
//   - 存储位置：schema v3 有 pairing_codes 表，S4 §3.3 规定「内存与落库不可双写，只有一个事实源」。
//     默认实现为进程内存（重启失效、单进程前提）；若需要重启后仍有效，由集成层提供
//     store-backed 实现并替换 PairingCodes，禁止同时写两边。
package auth

import (
	"context"
	"crypto/rand"
	"encoding/base32"
	"errors"
	"io"
	"strings"
	"sync"
	"time"
)

// 配对码默认参数（草案 §2.2 / 01 §5.3）。
const (
	// DefaultPairingTTL 是配对码有效期（120s）。
	DefaultPairingTTL = 120 * time.Second
	// DefaultPairingsPerAccount 是单账号未用配对码上限（3）。
	DefaultPairingsPerAccount = 3
	// pairingCodeLength 是配对码字符数（8 字符 Crockford base32 = 40 bit）。
	pairingCodeLength = 8
	// pairingCodeBytes 是配对码熵源的字节数（5 字节 = 40 bit）。
	pairingCodeBytes = 5
	// pairingDisplayGroup 是显示分组长度（XXXX-XXXX）。
	pairingDisplayGroup = 4
)

// crockfordAlphabet 是 Crockford base32 字母表（去 I/L/O/U，避免手抄歧义）。
const crockfordAlphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

// crockfordEncoding 是配对码/恢复口令使用的 base32 变体（无填充）。
var crockfordEncoding = base32.NewEncoding(crockfordAlphabet).WithPadding(base32.NoPadding)

// ErrInvalidPairingCode 表示配对码不存在/过期/已用（统一 400 invalid_pairing_code）。
var ErrInvalidPairingCode = errors.New("auth: 配对码无效或已过期")

// PairingCodes 是配对码后端端口（默认内存实现，可替换为 store-backed 实现；只允许一个事实源）。
type PairingCodes interface {
	// Issue 为账号签发一个新配对码，返回显示形配对码与过期毫秒时间。
	Issue(ctx context.Context, accountID string, now int64) (code string, expiresAt int64, err error)
	// Check 校验配对码但不消费；用于「先按配对码→pubkey→设备名→上限顺序校验」中的第一步。
	Check(ctx context.Context, code string, now int64) (accountID string, err error)
	// Redeem 原子校验并消费配对码（一次性）；并发兑换只有一个成功。
	Redeem(ctx context.Context, code string, now int64) (accountID string, err error)
}

// PairingStoreOptions 配置内存配对码存储；零值使用默认参数。
type PairingStoreOptions struct {
	// TTL 是配对码有效期，默认 120s。
	TTL time.Duration
	// MaxPerAccount 是单账号未用配对码上限，默认 3。
	MaxPerAccount int
	// Rand 是 CSPRNG 注入点，默认 crypto/rand.Reader。
	Rand io.Reader
}

// pairingEntry 是内存配对码记录（只存摘要，不存原文）。
type pairingEntry struct {
	digest    string
	accountID string
	expiresAt int64
	used      bool
	issuedAt  int64
}

// MemoryPairingCodes 是并发安全的内存配对码实现（PairingCodes 默认实现）。
type MemoryPairingCodes struct {
	mu        sync.Mutex
	opts      PairingStoreOptions
	entries   map[string]*pairingEntry // digest → entry
	byAccount map[string][]string      // accountID → digest 列表（按签发顺序，最旧在前）
}

// NewMemoryPairingCodes 构造内存配对码存储。
func NewMemoryPairingCodes(opts PairingStoreOptions) *MemoryPairingCodes {
	if opts.TTL <= 0 {
		opts.TTL = DefaultPairingTTL
	}
	if opts.MaxPerAccount <= 0 {
		opts.MaxPerAccount = DefaultPairingsPerAccount
	}
	if opts.Rand == nil {
		opts.Rand = rand.Reader
	}
	return &MemoryPairingCodes{
		opts:      opts,
		entries:   make(map[string]*pairingEntry),
		byAccount: make(map[string][]string),
	}
}

// Issue 签发配对码；同账号未用码超过上限时挤掉最旧（草案 §2.2）。
func (s *MemoryPairingCodes) Issue(_ context.Context, accountID string, now int64) (string, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.sweepAccountLocked(accountID, now)

	digest, code, err := s.newCodeLocked()
	if err != nil {
		return "", 0, err
	}
	expiresAt := now + s.opts.TTL.Milliseconds()
	s.entries[digest] = &pairingEntry{
		digest:    digest,
		accountID: accountID,
		expiresAt: expiresAt,
		issuedAt:  now,
	}
	s.byAccount[accountID] = append(s.byAccount[accountID], digest)

	for s.activeCountLocked(accountID, now) > s.opts.MaxPerAccount {
		oldest := s.oldestActiveLocked(accountID, now)
		if oldest == "" {
			break
		}
		s.removeEntryLocked(oldest)
	}
	return FormatPairingCode(code), expiresAt, nil
}

// Check 校验配对码但不消费；不存在/过期/已用统一返回 ErrInvalidPairingCode。
func (s *MemoryPairingCodes) Check(_ context.Context, code string, now int64) (string, error) {
	digest, ok := pairingDigest(code)
	if !ok {
		return "", ErrInvalidPairingCode
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lookupLocked(digest, now)
}

// Redeem 原子校验并消费配对码；不存在/过期/已用统一返回 ErrInvalidPairingCode。
func (s *MemoryPairingCodes) Redeem(_ context.Context, code string, now int64) (string, error) {
	digest, ok := pairingDigest(code)
	if !ok {
		return "", ErrInvalidPairingCode
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	accountID, err := s.lookupLocked(digest, now)
	if err != nil {
		return "", err
	}
	s.entries[digest].used = true
	return accountID, nil
}

// PendingForAccount 返回账号当前未用且未过期的配对码数（测试/指标用）。
func (s *MemoryPairingCodes) PendingForAccount(accountID string, now int64) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.activeCountLocked(accountID, now)
}

// lookupLocked 校验摘要记录；调用方需持锁。
func (s *MemoryPairingCodes) lookupLocked(digest string, now int64) (string, error) {
	entry, ok := s.entries[digest]
	if !ok || entry.used || now >= entry.expiresAt {
		return "", ErrInvalidPairingCode
	}
	return entry.accountID, nil
}

// newCodeLocked 生成不重复的配对码原文与摘要；调用方需持锁。
func (s *MemoryPairingCodes) newCodeLocked() (digest, code string, err error) {
	buffer := make([]byte, pairingCodeBytes)
	for attempt := 0; attempt < 8; attempt++ {
		if _, readErr := io.ReadFull(s.opts.Rand, buffer); readErr != nil {
			return "", "", wrapError(CodeInternal, messageInternal, readErr)
		}
		code = crockfordEncoding.EncodeToString(buffer)
		digest = TokenDigest(code)
		if _, exists := s.entries[digest]; !exists {
			return digest, code, nil
		}
	}
	return "", "", newError(CodeInternal, messageInternal)
}

// activeCountLocked 统计账号未用且未过期的配对码数；调用方需持锁。
func (s *MemoryPairingCodes) activeCountLocked(accountID string, now int64) int {
	count := 0
	for _, digest := range s.byAccount[accountID] {
		entry, ok := s.entries[digest]
		if ok && !entry.used && now < entry.expiresAt {
			count++
		}
	}
	return count
}

// oldestActiveLocked 返回账号最旧的未用配对码摘要；没有时返回空串。调用方需持锁。
func (s *MemoryPairingCodes) oldestActiveLocked(accountID string, now int64) string {
	for _, digest := range s.byAccount[accountID] {
		entry, ok := s.entries[digest]
		if ok && !entry.used && now < entry.expiresAt {
			return digest
		}
	}
	return ""
}

// sweepAccountLocked 清掉账号下已过期或已用的记录；调用方需持锁。
func (s *MemoryPairingCodes) sweepAccountLocked(accountID string, now int64) {
	kept := s.byAccount[accountID][:0]
	for _, digest := range s.byAccount[accountID] {
		entry, ok := s.entries[digest]
		if !ok || entry.used || now >= entry.expiresAt {
			delete(s.entries, digest)
			continue
		}
		kept = append(kept, digest)
	}
	if len(kept) == 0 {
		delete(s.byAccount, accountID)
		return
	}
	s.byAccount[accountID] = kept
}

// removeEntryLocked 从两个索引中移除一条记录；调用方需持锁。
func (s *MemoryPairingCodes) removeEntryLocked(digest string) {
	entry, ok := s.entries[digest]
	if !ok {
		return
	}
	delete(s.entries, digest)
	list := s.byAccount[entry.accountID]
	filtered := list[:0]
	for _, item := range list {
		if item != digest {
			filtered = append(filtered, item)
		}
	}
	if len(filtered) == 0 {
		delete(s.byAccount, entry.accountID)
		return
	}
	s.byAccount[entry.accountID] = filtered
}

// FormatPairingCode 把 8 字符配对码格式化为显示形 XXXX-XXXX（不改变存储/校验用的规范形式）。
func FormatPairingCode(code string) string {
	if len(code) != pairingCodeLength {
		return code
	}
	return code[:pairingDisplayGroup] + "-" + code[pairingDisplayGroup:]
}

// NormalizePairingCode 归一化客户端提交的配对码：去连字符/空白、转大写，
// 并按 Crockford 约定把易混字符 I/L 映射为 1、O 映射为 0（大小写不敏感，01 §3.3）。
func NormalizePairingCode(raw string) string {
	var builder strings.Builder
	builder.Grow(pairingCodeLength)
	for _, char := range strings.ToUpper(raw) {
		switch char {
		case '-', ' ', '\t':
			continue
		case 'I', 'L':
			builder.WriteRune('1')
		case 'O':
			builder.WriteRune('0')
		default:
			builder.WriteRune(char)
		}
	}
	return builder.String()
}

// pairingDigest 归一化并校验配对码结构（8 字符 Crockford base32），返回 sha256 摘要。
func pairingDigest(raw string) (string, bool) {
	normalized := NormalizePairingCode(raw)
	if len(normalized) != pairingCodeLength {
		return "", false
	}
	for _, char := range normalized {
		if !strings.ContainsRune(crockfordAlphabet, char) {
			return "", false
		}
	}
	return TokenDigest(normalized), true
}
