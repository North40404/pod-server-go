// 恢复 challenge 的内存存储（v0.4 §3.3）：TTL 120s、一次性、失败也消费。
//
// 记录绑定 (accountId, newDevicePubkey, newRecoveryPubkey, newPasswordHash) 与
// 服务端下发的 nonce/at；找回请求 body 的 nonce/at 必须与记录完全一致。
package auth

import (
	"crypto/rand"
	"errors"
	"io"
	"sync"
	"time"
)

const (
	// RecoveryChallengeTTL 是恢复 challenge 的有效期（v0.4 §3.3：TTL 120s）。
	RecoveryChallengeTTL = 120 * time.Second
	// recoveryChallengesPerAccount 是单账号未消费 challenge 上限（防内存放大）。
	recoveryChallengesPerAccount = 3
)

// ErrChallengeNotFound 表示恢复 challenge 不存在/已消费/过期/绑定字段不符。
var ErrChallengeNotFound = errors.New("auth: 恢复 challenge 不存在或已失效")

// RecoveryChallenge 是一条恢复 challenge 记录。
type RecoveryChallenge struct {
	AccountID         string
	NewDevicePubkey   string
	NewRecoveryPubkey string
	NewPasswordHash   string
	Nonce             string
	At                int64
	ExpiresAt         int64
}

// RecoveryChallengeStore 是单进程内存 challenge 存储。
type RecoveryChallengeStore struct {
	mu      sync.Mutex
	entries map[string]RecoveryChallenge
	ttl     time.Duration
	now     func() int64
	random  io.Reader
}

// NewRecoveryChallengeStore 构造存储；now 返回 UTC 毫秒，random 为空时使用 crypto/rand.Reader。
func NewRecoveryChallengeStore(now func() int64, random io.Reader) *RecoveryChallengeStore {
	if random == nil {
		random = rand.Reader
	}
	return &RecoveryChallengeStore{
		entries: make(map[string]RecoveryChallenge),
		ttl:     RecoveryChallengeTTL,
		now:     now,
		random:  random,
	}
}

// Issue 为一次恢复创建 challenge；账号是否存在不影响返回（反枚举）。
func (s *RecoveryChallengeStore) Issue(accountID, newDevicePubkey, newRecoveryPubkey, newPasswordHash string) (*RecoveryChallenge, *Error) {
	if s == nil {
		return nil, internalError(errors.New("auth: RecoveryChallengeStore 未初始化"))
	}
	nonceBytes := make([]byte, SecretBytes)
	if _, err := io.ReadFull(s.random, nonceBytes); err != nil {
		return nil, internalError(err)
	}
	now := s.now()
	challenge := RecoveryChallenge{
		AccountID:         accountID,
		NewDevicePubkey:   newDevicePubkey,
		NewRecoveryPubkey: newRecoveryPubkey,
		NewPasswordHash:   newPasswordHash,
		Nonce:             EncodeBase64URL(nonceBytes),
		At:                now,
		ExpiresAt:         now + s.ttl.Milliseconds(),
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	count := 0
	for nonce, existing := range s.entries {
		if existing.ExpiresAt <= now {
			delete(s.entries, nonce)
			continue
		}
		if existing.AccountID == accountID {
			count++
		}
	}
	if count >= recoveryChallengesPerAccount {
		return nil, tooManyAttempts(RecoveryChallengeTTL / 2)
	}
	s.entries[challenge.Nonce] = challenge
	return &challenge, nil
}

// Consume 原子消费 challenge；nonce/at 不匹配、账号不符、过期均返回错误。
func (s *RecoveryChallengeStore) Consume(accountID, nonce string, at int64) (*RecoveryChallenge, error) {
	if s == nil {
		return nil, errors.New("auth: RecoveryChallengeStore 未初始化")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	challenge, ok := s.entries[nonce]
	if !ok {
		return nil, ErrChallengeNotFound
	}
	delete(s.entries, nonce)
	if challenge.AccountID != accountID || challenge.At != at || challenge.ExpiresAt <= s.now() {
		return nil, ErrChallengeNotFound
	}
	return &challenge, nil
}
