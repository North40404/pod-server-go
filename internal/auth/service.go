// Package auth 实现 Pod App 服务端认证域：设备密钥挑战-签名登录、token 生命周期、
// 设备增补（配对码）、内存限流、进程内 nonce/配对码状态，以及 Bearer 鉴权中间件。
//
// # 职责与边界（S1 §5.2、S4）
//
//   - 凭证原语：canonical string、ed25519 签发/验签、token 生成/摘要、恒时比较、Argon2id 密码哈希；
//   - 短命状态：登录挑战 nonce（内存、TTL 120s、一次性、每对 3 个/每 IP 300 个）、配对码（内存、
//     TTL 120s、一次性、每账号 3 个）、限流计数（内存滑动窗口）——均为单进程前提（D3）；
//   - 持久状态：账号/设备/token 经 Repository 端口落 store（SQLite），一个用例 = 一个写事务（S2 §3.3）；
//   - 协议错误：typed error 只带 code/中文文案/retryAfterMs，HTTP 状态由 api.StatusForCode 唯一推导；
//   - 依赖方向：本包**不** import internal/api（api 依赖 auth，不是反向）；失败信封由 api 层通过
//     FailureWriter 注入（信封唯一实现仍是 api/reply.go）。中间件本身只用标准库 net/http。
//   - 本包不 import internal/sse：吊销/轮换事件经 EmitFunc 外发，由 sse 层执行断连（S4 §2.5）。
//
// # 文件地图
//
//	canonical.go  冻结 canonical + ed25519 + base64url 编解码
//	challenge.go  内存挑战 nonce 存储（TTL/一次性/上限/清扫）
//	pairing.go    配对码后端接口 + 内存实现
//	token.go      token 生成/摘要/恒时比较/状态判定/签发（同设备同 role 替换）
//	device.go     设备增补/列表/改名/吊销用例
//	password.go   PasswordHasher 端口；password_argon2.go 为 Argon2id 实现
//	recovery.go   恢复口令生成/摘要/显示格式
//	validate.go   用户名/密码/昵称/设备名/公钥/平台校验
//	limiter.go    内存滑动窗口限流 + 端点阈值（S4 §4.2）
//	middleware.go Principal/context/Bearer 鉴权中间件/角色门禁
//	service.go    Service 装配、注册/挑战/登录/me 用例与限流检查
//	dto.go        线上 DTO 与 store 行映射
//	repo.go       Repository/TxRepository 端口 + store 适配器 + Extras 缺口清单
//	events.go     吊销/轮换事件（SSE 断连契约）
//	errors.go     认证域错误码与 typed error
//
// # 集成入口
//
// 集成方式（main 装配 → api 挂载路由/中间件）、store 缺口 Extras 的实现清单与代码片段见
// 本目录 INTEGRATION.md；go.mod 的 golang.org/x/crypto 依赖说明见 password_argon2.go 头部。
package auth

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"io"
	"log/slog"
	"sync"
	"time"

	"pod-server-go/internal/config"
	"pod-server-go/internal/store"
)

// ServiceOptions 是构造认证用例服务所需的依赖；全部由 main 装配（本包不读文件/环境变量）。
type ServiceOptions struct {
	// Repo 是持久化端口（生产用 NewRepository(storeDB, extras)）；必填。
	Repo Repository
	// Config 是认证域配置；零值字段使用默认值。
	Config Config
	// Logger 是结构化日志；为空时使用 slog.Default()。
	Logger *slog.Logger
	// Now 是时钟注入点；为空时使用 time.Now。
	Now func() time.Time
	// Random 是 CSPRNG 注入点；为空时使用 crypto/rand.Reader。
	Random io.Reader
	// Passwords 是密码哈希器；Register 需要，nil 时注册返回 500（fail closed）。
	Passwords PasswordHasher
	// Challenges 是挑战 nonce 存储；为空时按 Config 构造（Service.Close 会停止其清扫 goroutine）。
	Challenges *ChallengeStore
	// Pairings 是配对码后端；为空时使用内存实现。
	Pairings PairingCodes
	// RecoveryChallenges 是恢复 challenge 存储；为空时按默认 TTL 构造。
	RecoveryChallenges *RecoveryChallengeStore
	// Limiter 是限流器；为空时新建。
	Limiter *Limiter
	// Emit 是吊销/轮换事件回调（SSE 断连集成点）；nil 表示不接。
	Emit EmitFunc
	// AccountAdmin 是注销/找回的复合写事务端口（生产用 NewAccountAdmin(storeDB)）；
	// nil 时 /auth/recover 与 /auth/account/delete 返回 500（fail closed，其余端点不受影响）。
	AccountAdmin AccountAdmin
	// DeviceRequests 是新设备 pending/批准的事务端口（生产用 NewDeviceRequestAdmin(storeDB)）。
	DeviceRequests DeviceRequestAdmin
	// FirstInviteCode 是首启打印的一次性邀请码（空表示不启用「空库首账号例外」）。
	FirstInviteCode string
}

// Service 是认证用例服务：注册/挑战/登录/设备/token/me 与限流检查。
//
// 并发：Service 自身无共享可变业务状态（进程内状态都在 ChallengeStore / Limiter / 互斥字段里），
// 可被 HTTP handler 并发调用。
type Service struct {
	repo               Repository
	cfg                Config
	log                *slog.Logger
	now                func() time.Time
	random             io.Reader
	passwords          PasswordHasher
	challenges         *ChallengeStore
	pairings           PairingCodes
	recoveryChallenges *RecoveryChallengeStore
	limiter            *Limiter
	emit               EmitFunc
	accountAdmin       AccountAdmin
	deviceRequests     DeviceRequestAdmin

	mu              sync.Mutex
	firstInviteCode string
	firstInviteUsed bool
	lastSeen        map[string]int64 // (accountId, deviceId) → 最近一次写库毫秒（≥60s 节流）
}

// NewService 构造认证服务并补齐默认依赖。
func NewService(opts ServiceOptions) (*Service, error) {
	if opts.Repo == nil {
		return nil, errors.New("auth: NewService 需要 Repo")
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Random == nil {
		opts.Random = rand.Reader
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	cfg := opts.Config
	if cfg.RegistrationMode == "" {
		cfg.RegistrationMode = config.ModeCode
	}
	if cfg.MaxDevicesPerAccount <= 0 {
		cfg.MaxDevicesPerAccount = config.DefaultMaxDevicesPerAccount
	}
	if cfg.NonceTTL <= 0 {
		cfg.NonceTTL = DefaultNonceTTL
	}
	if cfg.PairingTTL <= 0 {
		cfg.PairingTTL = DefaultPairingTTL
	}
	if cfg.ChallengesPerPair <= 0 {
		cfg.ChallengesPerPair = DefaultChallengesPerPair
	}
	if cfg.ChallengesPerIP <= 0 {
		cfg.ChallengesPerIP = DefaultChallengesPerIP
	}
	cfg.RateLimits = cfg.RateLimits.withDefaults()

	service := &Service{
		repo:            opts.Repo,
		cfg:             cfg,
		log:             opts.Logger,
		now:             opts.Now,
		random:          opts.Random,
		passwords:       opts.Passwords,
		limiter:         opts.Limiter,
		emit:            opts.Emit,
		accountAdmin:    opts.AccountAdmin,
		deviceRequests:  opts.DeviceRequests,
		firstInviteCode: opts.FirstInviteCode,
		lastSeen:        make(map[string]int64),
	}
	if service.limiter == nil {
		service.limiter = NewLimiter(opts.Now)
	}
	if opts.Challenges != nil {
		service.challenges = opts.Challenges
	} else {
		service.challenges = NewChallengeStore(ChallengeOptions{
			TTL:             cfg.NonceTTL,
			MaxPerPair:      cfg.ChallengesPerPair,
			MaxPerIP:        cfg.ChallengesPerIP,
			CleanupInterval: DefaultChallengeCleanupInterval,
			Now:             opts.Now,
			Rand:            opts.Random,
		})
	}
	if opts.Pairings != nil {
		service.pairings = opts.Pairings
	} else {
		service.pairings = NewMemoryPairingCodes(PairingStoreOptions{
			TTL:  cfg.PairingTTL,
			Rand: opts.Random,
		})
	}
	if opts.RecoveryChallenges != nil {
		service.recoveryChallenges = opts.RecoveryChallenges
	} else {
		service.recoveryChallenges = NewRecoveryChallengeStore(service.nowMillis, opts.Random)
	}
	return service, nil
}

// Close 释放认证域后台资源（挑战 nonce 清扫 goroutine）。
func (s *Service) Close() error {
	if s.challenges != nil {
		s.challenges.Close()
	}
	return nil
}

// Config 返回生效的认证域配置（只读）。
func (s *Service) Config() Config {
	return s.cfg
}

// Challenges 返回挑战 nonce 存储。仅供契约 fixtures 测试钩子（mocks.challenge 注入固定 nonce）
// 与单测使用；业务代码不要直接操作。
func (s *Service) Challenges() *ChallengeStore {
	return s.challenges
}

// Limiter 返回进程内限流器。仅供契约 fixtures 测试钩子（exhaustRateLimit 等）与单测使用；
// 业务代码只经 Check*/Login 等用例间接使用限流。
func (s *Service) Limiter() *Limiter {
	return s.limiter
}

// nowMillis 返回当前 UTC 毫秒（所有写入时间都来自这里，S1 §3.8）。
func (s *Service) nowMillis() int64 {
	return s.now().UnixMilli()
}

// SetFirstInviteCode 注入首启一次性邀请码（空库首个账号例外；用后失效，S4 §3.1）。
//
// 由 main 在启动时调用（首启生成/打印）；允许在测试中固定值。
func (s *Service) SetFirstInviteCode(code string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.firstInviteCode = code
	s.firstInviteUsed = false
}

// firstInvite 返回可用的首启一次性邀请码（没有/已用返回 false）。
func (s *Service) firstInvite() (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.firstInviteCode == "" || s.firstInviteUsed {
		return "", false
	}
	return s.firstInviteCode, true
}

// markFirstInviteUsed 标记首启邀请码已使用。
func (s *Service) markFirstInviteUsed() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.firstInviteUsed = true
}

// maxAccountIDAttempts 是注册时 accountId 唯一冲突的最大重试次数（账号系统 v0.3 §2.1：最多 5 次）。
const maxAccountIDAttempts = 5

// errAccountIDCollision 是事务内检测到 accountId 已被占用的内部信号（换随机 ID 重试）。
var errAccountIDCollision = errors.New("auth: accountId 唯一冲突")

// recoveryProofWindowMS 是恢复公钥持有证明 at 的允许偏差（v0.4 §3.2/§11：客户端用
// /info.serverTime 校正后签名，服务端按本机时间 ±120s 接受）。
const recoveryProofWindowMS int64 = 120_000

// verifyRecoveryProof 校验注册时的恢复公钥持有证明，防止客户端写错公钥。
func (s *Service) verifyRecoveryProof(publicKey ed25519.PublicKey, proof RecoveryProofInput) *Error {
	if proof.Signature == "" {
		return newError(CodeInvalidProof, messageInvalidProof)
	}
	now := s.nowMillis()
	if proof.At < now-recoveryProofWindowMS || proof.At > now+recoveryProofWindowMS {
		return newError(CodeInvalidProof, messageInvalidProof)
	}
	signature, err := DecodeSignature(proof.Signature)
	if err != nil {
		return newError(CodeInvalidProof, messageInvalidProof)
	}
	if !VerifyCanonical(publicKey, CanonicalRecoveryProof(EncodePublicKey(publicKey), proof.At), signature) {
		return newError(CodeInvalidProof, messageInvalidProof)
	}
	return nil
}

// Register 实现 POST /auth/register（S4 §3.1、01 §4；账号系统 v0.3 §3.1）。
//
// 校验顺序（即客户端提示顺序）：注册模式 → 邀请码 → password → nickname → 设备公钥 →
// 恢复公钥/持有证明 → 限流（最后）→ 账号数上限；账号 ID 由 CSPRNG 随机生成 13 字符 Crockford
// base32（唯一冲突重试最多 5 次），账号+首设备（app 角色）+首 token 同一事务落库。
func (s *Service) Register(ctx context.Context, req RegisterRequest, clientIP string) (*RegisterResult, *Error) {
	now := s.nowMillis()

	// 1. 注册门禁：模式 → 邀请码（首账号例外的账号数判断推迟到字段校验之后，避免误伤字段错误提示）。
	firstAccountInvite, authErr := s.checkRegistrationGate(req.InviteCode)
	if authErr != nil {
		return nil, authErr
	}

	// 2. 密码规则。
	if authErr := ValidatePassword(req.Password); authErr != nil {
		return nil, authErr
	}

	// 3. 昵称（可选，缺省 `Pod 用户`；不唯一）。
	nickname, authErr := NormalizeNickname(req.Nickname)
	if authErr != nil {
		return nil, authErr
	}

	// 4. 公钥（32 字节 Ed25519），落库用规范化 base64url（无填充）表达。
	publicKey, authErr := ParseDevicePubkey(req.Device.Pubkey)
	if authErr != nil {
		return nil, authErr
	}
	devicePubkey := EncodePublicKey(publicKey)

	// 5. 设备默认名与平台归一化（设备名权威在服务端：客户端不再上传名字，按 platform 分配）。
	platform := NormalizePlatform(req.Device.Platform)
	deviceName := DefaultDeviceName(req.Device.Platform)

	// 6. 恢复公钥 + 持有证明（v0.4 §3.2）：只上送公钥，种子永不离开客户端。
	recoveryPublicKey, authErr := ParseRecoveryPubkey(req.RecoveryPubkey)
	if authErr != nil {
		return nil, authErr
	}
	if authErr := s.verifyRecoveryProof(recoveryPublicKey, req.RecoveryProof); authErr != nil {
		return nil, authErr
	}
	recoveryPubkey := EncodePublicKey(recoveryPublicKey)

	// 7. 限流最后判（S4 §3.1 校验顺序最后一项；先于哈希等昂贵操作）。
	if authErr := s.checkRegisterLimit(clientIP); authErr != nil {
		return nil, authErr
	}

	// 8. 账号数上限 / 首账号例外（字段全部合法后再判，保证 fixtures 的字段错误优先级）。
	needAccountCount := firstAccountInvite || s.cfg.MaxAccounts > 0
	if needAccountCount {
		count, err := s.repo.CountAccounts(ctx)
		if err != nil {
			return nil, internalError(err)
		}
		if firstAccountInvite && count > 0 {
			return nil, newError(CodeInvalidInviteCode, messageInvalidInviteCode)
		}
		if s.cfg.MaxAccounts > 0 && count >= s.cfg.MaxAccounts {
			return nil, newError(CodeRegistrationClosed, messageRegistrationClosed)
		}
	}

	// 9. 密码哈希（落库前完成，事务内不做昂贵计算）。
	if s.passwords == nil {
		return nil, internalError(errors.New("auth: 未注入 PasswordHasher"))
	}
	passwordHash, err := s.passwords.Hash(req.Password)
	if err != nil {
		return nil, internalError(err)
	}
	// 10. 生成随机 accountId + 账号+首设备+首 token 同一事务；唯一冲突换 ID 重试（≤5 次）。
	for attempt := 1; attempt <= maxAccountIDAttempts; attempt++ {
		accountID, genErr := GenerateAccountID(s.random)
		if genErr != nil {
			return nil, internalError(genErr)
		}
		var result RegisterResult
		txErr := s.repo.WithinTx(ctx, func(tx TxRepository) error {
			if needAccountCount {
				count, err := tx.CountAccounts(ctx)
				if err != nil {
					return err
				}
				if firstAccountInvite && count > 0 {
					return newError(CodeInvalidInviteCode, messageInvalidInviteCode)
				}
				if s.cfg.MaxAccounts > 0 && count >= s.cfg.MaxAccounts {
					return newError(CodeRegistrationClosed, messageRegistrationClosed)
				}
			}
			// 事务内唯一性预检（BEGIN IMMEDIATE 写串行化；唯一约束仍是硬保证）。
			if _, err := tx.GetAccount(ctx, accountID); err == nil {
				return errAccountIDCollision
			} else if !errors.Is(err, store.ErrNotFound) {
				return err
			}
			deviceID, err := tx.NextID(ctx, store.SeqDevice, now)
			if err != nil {
				return err
			}
			account := &store.Account{
				ID:             accountID,
				Nickname:       nickname,
				Avatar:         "",
				PasswordHash:   &passwordHash,
				RecoveryPubkey: &recoveryPubkey,
				CreatedAt:      now,
			}
			if err := tx.CreateAccount(ctx, account); err != nil {
				if errors.Is(err, store.ErrAccountConflict) {
					return errAccountIDCollision
				}
				return err
			}
			device := &store.Device{
				ID:          deviceID,
				AccountID:   accountID,
				Pubkey:      devicePubkey,
				Fingerprint: Fingerprint(publicKey),
				Name:        deviceName,
				Platform:    platform,
				CreatedAt:   now,
			}
			if err := tx.CreateDevice(ctx, device); err != nil {
				return err
			}
			if err := tx.AddDeviceRole(ctx, deviceID, string(RoleApp), now); err != nil {
				return err
			}
			plain, digest, err := GenerateToken(s.random)
			if err != nil {
				return err
			}
			tokenRow := &store.Token{
				AccountID: accountID,
				DeviceID:  deviceID,
				Role:      string(RoleApp),
				Digest:    digest,
				CreatedAt: now,
			}
			if err := tx.InsertToken(ctx, tokenRow); err != nil {
				return err
			}
			result = RegisterResult{
				AccountID:  accountID,
				DeviceID:   deviceID,
				Token:      plain,
				Role:       RoleApp,
				Account:    NewAccountDTO(account),
				ServerTime: now,
			}
			return nil
		})
		if errors.Is(txErr, errAccountIDCollision) {
			s.log.Warn("auth.register.account_id_collision", "attempt", attempt)
			continue
		}
		if txErr != nil {
			var authErr *Error
			if errors.As(txErr, &authErr) {
				return nil, authErr
			}
			return nil, internalError(txErr)
		}
		if firstAccountInvite {
			s.markFirstInviteUsed()
		}
		s.log.Info("auth.register", "account_id", result.AccountID, "device_id", result.DeviceID)
		return &result, nil
	}
	return nil, internalError(errors.New("auth: accountId 连续冲突超过上限"))
}

// checkRegistrationGate 校验注册门禁（模式 → 邀请码结构）；返回是否使用「空库首账号例外」。
func (s *Service) checkRegistrationGate(inviteCode string) (firstAccountInvite bool, authErr *Error) {
	switch s.cfg.RegistrationMode {
	case config.ModeOpen:
		return false, nil
	case config.ModeClosed:
		return false, newError(CodeRegistrationClosed, messageRegistrationClosed)
	default: // mode=code
		if s.cfg.InviteCode != "" && ConstantTimeStringEqual(s.cfg.InviteCode, inviteCode) {
			return false, nil
		}
		if code, ok := s.firstInvite(); ok && ConstantTimeStringEqual(code, inviteCode) {
			return true, nil
		}
		return false, newError(CodeInvalidInviteCode, messageInvalidInviteCode)
	}
}

// NoteChallengeIP 在解析 body 前记录 /auth/challenge 的 IP 维度命中（账号系统 v0.3 §3.6）：
// IP 桶不单独拒绝，只有「账号桶 + IP 桶都超限」时才在 Challenge 内返回 429，避免公开 accountId
// 被未认证请求定向锁死。
func (s *Service) NoteChallengeIP(clientIP string) {
	s.limiter.Allow(limiterKeyChallengeIP+clientIP,
		s.cfg.RateLimits.ChallengeIP, s.cfg.RateLimits.ChallengeIPWindow)
}

// Challenge 实现 POST /auth/challenge：对任意格式合法组合恒返回随机 nonce（反枚举，草案 §2.2）。
//
// 限流（v0.3 §3.6）：账号桶与 IP 桶都超限才拒绝（单维度超限只计数不阻断）。
func (s *Service) Challenge(ctx context.Context, req ChallengeRequest, clientIP string) (*ChallengeResult, *Error) {
	accountAllowed, accountRetry := s.limiter.Allow(limiterKeyChallengeAcc+req.AccountID,
		s.cfg.RateLimits.ChallengeAccount, s.cfg.RateLimits.ChallengeAccountWindow)
	ipAllowed, ipRetry := s.limiter.Peek(limiterKeyChallengeIP+clientIP,
		s.cfg.RateLimits.ChallengeIP, s.cfg.RateLimits.ChallengeIPWindow)
	if !accountAllowed && !ipAllowed {
		return nil, tooManyAttempts(maxRetryAfter(accountRetry, ipRetry))
	}
	challenge, err := s.challenges.Issue(req.AccountID, req.DeviceID, clientIP)
	if err != nil {
		if errors.Is(err, ErrChallengeLimitReached) {
			// 每 IP 未用 nonce 达上限：等旧 nonce 过期即可（TTL 120s，取半作为退避建议）。
			return nil, tooManyAttempts(DefaultNonceTTL / 2)
		}
		return nil, internalError(err)
	}
	return &ChallengeResult{
		Nonce:     challenge.Nonce,
		At:        challenge.At,
		ExpiresAt: challenge.ExpiresAt,
	}, nil
}

// NoteLoginIP 在解析 body 前记录 /auth/login 的 IP 维度命中（v0.3 §3.6）：
// 与账号/设备桶都超限时才拒绝，单维度不阻断。
func (s *Service) NoteLoginIP(clientIP string) {
	s.limiter.Allow(limiterKeyLoginIP+clientIP,
		s.cfg.RateLimits.LoginIP, s.cfg.RateLimits.LoginIPWindow)
}

// Login 实现 POST /auth/login（S4 §3.2、草案 §2.3 判定顺序）。
//
// 固定顺序：签名结构（400 invalid_signature，先于 nonce/身份）→ 账号/设备+IP 组合限流 →
// nonce 校验（401 challenge_expired）→ 账号/设备存在性（401 invalid_credentials）→
// 验签（401 invalid_credentials）→ 状态（注销 401 / 封禁 403 / 设备吊销 403）→ 签发 token。
func (s *Service) Login(ctx context.Context, req LoginRequest, clientIP string) (*LoginResult, *Error) {
	// 1. 签名结构校验先于 nonce 与身份查询（草案 §2.3，N2 #7）。
	signature, signatureErr := DecodeSignature(req.Signature)
	if signatureErr != nil {
		return nil, wrapError(CodeInvalidSignature, messageInvalidSignature, signatureErr)
	}
	role, authErr := ParseRole(req.Role)
	if authErr != nil {
		return nil, authErr
	}

	// 2. 限流先于验签（v0.3 §3.6：账号+设备维度与 IP 维度都超限才拒绝；IP 命中已在 handler 记录）。
	accountAllowed, accountRetry := s.limiter.Allow(limiterKeyLoginAccount+req.AccountID,
		s.cfg.RateLimits.LoginAccount, s.cfg.RateLimits.LoginAccountWindow)
	deviceAllowed, deviceRetry := s.limiter.Allow(limiterKeyLoginDevice+req.DeviceID,
		s.cfg.RateLimits.LoginDevice, s.cfg.RateLimits.LoginDeviceWindow)
	ipAllowed, ipRetry := s.limiter.Peek(limiterKeyLoginIP+clientIP,
		s.cfg.RateLimits.LoginIP, s.cfg.RateLimits.LoginIPWindow)
	if (!accountAllowed || !deviceAllowed) && !ipAllowed {
		return nil, tooManyAttempts(maxRetryAfter(accountRetry, deviceRetry, ipRetry))
	}

	// 3. 一次性消费挑战（成功或失败都消费；未知/过期/已用/at 不符统一 challenge_expired）。
	challenge, err := s.challenges.Consume(req.AccountID, req.DeviceID, req.Nonce, req.At)
	if err != nil {
		s.log.Warn("auth.login.fail", "reason", "nonce", "account_id", req.AccountID, "device_id", req.DeviceID)
		return nil, newError(CodeChallengeExpired, messageChallengeExpired)
	}

	// 4. 账号/设备存在性（不存在/不属于该账号统一 invalid_credentials，防枚举）。
	account, err := s.repo.GetAccount(ctx, req.AccountID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
		}
		return nil, internalError(err)
	}
	device, err := s.repo.GetDevice(ctx, account.ID, req.DeviceID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
		}
		return nil, internalError(err)
	}
	roles, err := s.repo.ListDeviceRoles(ctx, device.ID)
	if err != nil {
		return nil, internalError(err)
	}
	if !containsRole(roles, string(role)) {
		return nil, newError(CodeForbiddenRole, messageForbiddenRole)
	}

	// 5. 用设备已登记公钥验签；canonical 由服务端保存的 nonce/at 重建（不采信请求体拼接）。
	publicKey, authErr := ParseDevicePubkey(device.Pubkey)
	if authErr != nil {
		// 库内公钥损坏属服务端数据问题：按凭证无效 fail closed，不泄露细节。
		return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
	}
	canonical := CanonicalLoginV4(account.ID, device.ID, role, challenge.Nonce, challenge.At)
	if !VerifyLogin(publicKey, canonical, signature) {
		s.log.Warn("auth.login.fail", "reason", "bad_signature", "account_id", account.ID, "device_id", device.ID)
		return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
	}

	// 6. 验签通过后才暴露具体状态（草案 §2.2：401 先于 403、token 无效先于封禁原因）。
	if account.DeletedAt != nil {
		return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
	}
	if account.BannedAt != nil {
		return nil, newError(CodeAccountBanned, messageAccountBanned)
	}
	if device.RevokedAt != nil {
		return nil, newError(CodeDeviceRevoked, messageDeviceRevoked)
	}

	// 7. 签发 token：同 (deviceId, role) 旧 token 在同一事务内被替换（token_replaced）。
	issued, err := s.issueToken(ctx, account.ID, device.ID, role)
	if err != nil {
		return nil, internalError(err)
	}

	// 9. 成功清零账号失败计数（S4 §4.2）。
	s.limiter.Clear(limiterKeyLoginAccount + account.ID)

	// 10. 先落库、后发事件（S4 §2.5）：SSE 断开旧 token 连接（closed.token_replaced）。
	s.emitEvent(Event{
		Kind:      EventTokenReplaced,
		AccountID: account.ID,
		DeviceID:  device.ID,
		Role:      role,
		TokenID:   issued.ID,
	})
	s.log.Info("auth.login.success", "account_id", account.ID, "device_id", device.ID, "role", string(role))

	return &LoginResult{
		Token:      issued.Plain,
		Role:       role,
		DeviceID:   device.ID,
		Account:    NewAccountDTO(account),
		ServerTime: s.nowMillis(),
	}, nil
}

// PasswordLogin 实现 POST /auth/login/password：密码 + 已信任 app 设备签名。
//
// 顺序：签名结构 → 限流 → 消费 challenge → 账号/设备/角色 → 验设备签名 → 验密码 → 状态 →
// 签发 app token。密码错误/签名错误都消费 challenge，错误统一 invalid_credentials。
func (s *Service) PasswordLogin(ctx context.Context, req PasswordLoginRequest, clientIP string) (*LoginResult, *Error) {
	signature, signatureErr := DecodeSignature(req.Signature)
	if signatureErr != nil {
		return nil, wrapError(CodeInvalidSignature, messageInvalidSignature, signatureErr)
	}
	accountAllowed, accountRetry := s.limiter.Allow(limiterKeyLoginAccount+req.AccountID,
		s.cfg.RateLimits.LoginAccount, s.cfg.RateLimits.LoginAccountWindow)
	deviceAllowed, deviceRetry := s.limiter.Allow(limiterKeyLoginDevice+req.DeviceID,
		s.cfg.RateLimits.LoginDevice, s.cfg.RateLimits.LoginDeviceWindow)
	ipAllowed, ipRetry := s.limiter.Peek(limiterKeyLoginIP+clientIP,
		s.cfg.RateLimits.LoginIP, s.cfg.RateLimits.LoginIPWindow)
	if (!accountAllowed || !deviceAllowed) && !ipAllowed {
		return nil, tooManyAttempts(maxRetryAfter(accountRetry, deviceRetry, ipRetry))
	}
	challenge, err := s.challenges.Consume(req.AccountID, req.DeviceID, req.Nonce, req.At)
	if err != nil {
		return nil, newError(CodeChallengeExpired, messageChallengeExpired)
	}
	account, err := s.repo.GetAccount(ctx, req.AccountID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
		}
		return nil, internalError(err)
	}
	device, err := s.repo.GetDevice(ctx, account.ID, req.DeviceID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
		}
		return nil, internalError(err)
	}
	roles, err := s.repo.ListDeviceRoles(ctx, device.ID)
	if err != nil {
		return nil, internalError(err)
	}
	if !containsRole(roles, string(RoleApp)) {
		return nil, newError(CodeForbiddenRole, messageForbiddenRole)
	}
	publicKey, authErr := ParseDevicePubkey(device.Pubkey)
	if authErr != nil {
		return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
	}
	canonical := CanonicalPasswordLogin(account.ID, device.ID, challenge.Nonce, challenge.At)
	if !VerifyCanonical(publicKey, canonical, signature) {
		return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
	}
	if account.DeletedAt != nil || account.PasswordHash == nil {
		return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
	}
	if account.BannedAt != nil {
		return nil, newError(CodeAccountBanned, messageAccountBanned)
	}
	if device.RevokedAt != nil {
		return nil, newError(CodeDeviceRevoked, messageDeviceRevoked)
	}
	if s.passwords == nil {
		return nil, internalError(errors.New("auth: 未注入 PasswordHasher"))
	}
	verified, err := s.passwords.Verify(*account.PasswordHash, req.Password)
	if err != nil {
		return nil, internalError(err)
	}
	if !verified {
		s.log.Warn("auth.login.password.fail", "reason", "bad_password", "account_id", account.ID)
		return nil, newError(CodeInvalidCredentials, messageInvalidCredentials)
	}
	issued, err := s.issueToken(ctx, account.ID, device.ID, RoleApp)
	if err != nil {
		return nil, internalError(err)
	}
	s.limiter.Clear(limiterKeyLoginAccount + account.ID)
	s.emitEvent(Event{
		Kind:      EventTokenReplaced,
		AccountID: account.ID,
		DeviceID:  device.ID,
		Role:      RoleApp,
		TokenID:   issued.ID,
	})
	return &LoginResult{
		Token:      issued.Plain,
		Role:       RoleApp,
		DeviceID:   device.ID,
		Account:    NewAccountDTO(account),
		ServerTime: s.nowMillis(),
	}, nil
}

// Me 实现 GET /auth/me（app/harness 均可，01 §2.2）。
func (s *Service) Me(ctx context.Context, principal *Principal) (*MeResult, *Error) {
	if principal == nil {
		return nil, newError(CodeInvalidToken, messageInvalidToken)
	}
	account, err := s.repo.GetAccount(ctx, principal.AccountID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, newError(CodeInvalidToken, messageInvalidToken)
		}
		return nil, internalError(err)
	}
	if account.DeletedAt != nil || account.BannedAt != nil {
		return nil, newError(CodeInvalidToken, messageInvalidToken)
	}
	device, err := s.repo.GetDevice(ctx, principal.AccountID, principal.DeviceID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, newError(CodeInvalidToken, messageInvalidToken)
		}
		return nil, internalError(err)
	}
	token, err := s.repo.FindToken(ctx, principal.Digest)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, newError(CodeInvalidToken, messageInvalidToken)
		}
		return nil, internalError(err)
	}
	if authErr := CheckTokenUsable(token, s.nowMillis()); authErr != nil {
		return nil, authErr
	}
	devicesCount, err := s.repo.CountActiveDevices(ctx, principal.AccountID)
	if err != nil {
		return nil, internalError(err)
	}
	return &MeResult{
		Account:      NewAccountDTO(account),
		Device:       NewDeviceInfoDTO(device, true),
		Token:        TokenInfoDTO{Role: Role(token.Role), CreatedAt: token.CreatedAt},
		DevicesCount: devicesCount,
	}, nil
}

// RotateToken 实现 POST /auth/token/rotate：签发同 role 新 token，旧 token 立即被替换（01 §7.3）。
func (s *Service) RotateToken(ctx context.Context, principal *Principal) (*TokenResult, *Error) {
	if principal == nil {
		return nil, newError(CodeInvalidToken, messageInvalidToken)
	}
	issued, err := s.issueToken(ctx, principal.AccountID, principal.DeviceID, principal.Role)
	if err != nil {
		return nil, internalError(err)
	}
	s.emitEvent(Event{
		Kind:      EventTokenRotated,
		AccountID: principal.AccountID,
		DeviceID:  principal.DeviceID,
		Role:      principal.Role,
		TokenID:   issued.ID,
	})
	return &TokenResult{
		Token:      issued.Plain,
		Role:       principal.Role,
		DeviceID:   principal.DeviceID,
		ServerTime: s.nowMillis(),
	}, nil
}

// Logout 实现 POST /auth/logout：吊销当前 token、设备保留、连接收 closed{logout}（01 §7.5）。
func (s *Service) Logout(ctx context.Context, principal *Principal) *Error {
	if principal == nil {
		return newError(CodeInvalidToken, messageInvalidToken)
	}
	if err := s.revokeToken(ctx, principal); err != nil {
		return internalError(err)
	}
	s.emitEvent(Event{
		Kind:      EventLogout,
		AccountID: principal.AccountID,
		DeviceID:  principal.DeviceID,
		Role:      principal.Role,
		TokenID:   principal.TokenID,
	})
	return nil
}

// allow 是限流判定的统一入口：超限返回 429 too_many_attempts（details.retryAfterMs）。
func (s *Service) allow(key string, limit int, window time.Duration) *Error {
	allowed, retryAfter := s.limiter.Allow(key, limit, window)
	if allowed {
		return nil
	}
	return tooManyAttempts(retryAfter)
}

// maxRetryAfter 返回多个维度退避时长的最大值（组合桶同时超限时给最长等待）。
func maxRetryAfter(values ...time.Duration) time.Duration {
	var max time.Duration
	for _, value := range values {
		if value > max {
			max = value
		}
	}
	if max <= 0 {
		max = time.Millisecond
	}
	return max
}

// checkRegisterLimit 判定注册限流：IP 维度 5/日 + 全站维度 50/小时（S4 §4.2）。
func (s *Service) checkRegisterLimit(clientIP string) *Error {
	if authErr := s.allow(limiterKeyRegisterIP+clientIP,
		s.cfg.RateLimits.RegisterIP, s.cfg.RateLimits.RegisterIPWindow); authErr != nil {
		return authErr
	}
	return s.allow(limiterKeyRegisterGlobal,
		s.cfg.RateLimits.RegisterGlobal, s.cfg.RateLimits.RegisterGlobalWindow)
}

// touchLastSeen 按 ≥60s 节流更新 devices.last_seen_at（S4 §2.3；写失败只告警、不影响请求）。
func (s *Service) touchLastSeen(accountID, deviceID string, now int64) {
	key := accountID + "\x00" + deviceID
	s.mu.Lock()
	last, ok := s.lastSeen[key]
	if ok && now-last < 60_000 {
		s.mu.Unlock()
		return
	}
	s.lastSeen[key] = now
	s.mu.Unlock()

	if err := s.repo.TouchDeviceLastSeen(context.WithoutCancel(context.Background()), accountID, deviceID, now); err != nil {
		s.log.Debug("auth.touch_last_seen_fail", "device_id", deviceID, "err", err)
	}
}
