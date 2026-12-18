// 本文件是 access 服务的装配与 harness 用例（注册/列表/详情/更新/删除/心跳/ack 观测）。
//
// 状态机与不变量（05 §2、§4.1；草案 §8）：
//   - 注册幂等单元 = deviceId：同设备重复注册返回已有 harness（created:false），不改字段；
//   - 删除用软删（revoked_at）：GET 视为不存在，承载 agent 级联 detached（历史行保留可读）；
//   - online = 活 harness SSE && now-lastSeenAt ≤ offlineAfter；心跳本身只刷新 lastSeenAt；
//   - 所有结构变化在事务内 bump rev，提交后经 Runtime 推 state（app+harness 连接）。
package access

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"pod-server-go/internal/domain"
	"pod-server-go/internal/store"
)

// Runtime 是 SSE 层的注入端口（由 main 用 sse.Hub 适配；本包不 import internal/sse）。
type Runtime interface {
	// HarnessOnline 判断 harness 是否存在活 SSE 连接。
	HarnessOnline(harnessID string) bool
	// HarnessAgentsChanged 在 attach/detach 后刷新 harness 订阅集（UpdateHarnessAgents），
	// 并向受影响的 app+harness 连接推 state{rev_changed}。
	HarnessAgentsChanged(harnessID string, agentIDs []string, accountIDs []string)
	// HarnessDeleted 在删除 harness 后向其 SSE 连接推 closed{harness_deleted}。
	HarnessDeleted(harnessID string)
	// StateChanged 向受影响账号的 app+harness 连接推 state{rev_changed}。
	StateChanged(accountIDs []string, rev int64)
	// AppStateChanged 只向受影响账号的 app 连接推 state{rev_changed}（不下发 harness）。
	// 用于删除 agent：app 设备刷新列表，但 harness 连接/订阅不收到任何通知（M4 §3.2）。
	AppStateChanged(accountIDs []string, rev int64)
}

// Options 是构造 Service 的依赖（全部由 main 装配）。
type Options struct {
	// DB 是已迁移的 SQLite 连接（必填）。
	DB *store.DB
	// Runtime 是 SSE 通知端口（必填；测试可用 fake）。
	Runtime Runtime
	// Logger 是结构化日志；为空时使用 slog.Default()。
	Logger *slog.Logger
	// Now 是时钟注入点；为空时使用 time.Now。
	Now func() time.Time
	// HeartbeatInterval / OfflineAfter 是心跳响应与在线阈值（默认 30s/90s）。
	HeartbeatInterval time.Duration
	OfflineAfter      time.Duration
	// HeartbeatMinInterval 是心跳最小间隔（默认 10s，超频 429）。
	HeartbeatMinInterval time.Duration
	// MaxHarnessesPerAccount / MaxAgentsPerAccount 是配额（默认 10/20）。
	MaxHarnessesPerAccount int
	MaxAgentsPerAccount    int
}

// Service 是 P5 接入域用例服务；并发安全（仅内存心跳节流表有互斥）。
type Service struct {
	db      *store.DB
	runtime Runtime
	log     *slog.Logger
	now     func() time.Time

	heartbeatInterval    time.Duration
	offlineAfter         time.Duration
	heartbeatMinInterval time.Duration
	maxHarnesses         int
	maxAgents            int

	heartbeatMu sync.Mutex
	heartbeatAt map[string]int64 // harnessID → 最近一次心跳毫秒
}

// New 构造接入域服务并补齐默认值；DB/Runtime 缺失时早失败（不静默降级）。
func New(opts Options) (*Service, error) {
	if opts.DB == nil {
		return nil, errors.New("access: New 需要 DB")
	}
	if opts.Runtime == nil {
		return nil, errors.New("access: New 需要 Runtime（SSE 通知端口）")
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.HeartbeatInterval <= 0 {
		opts.HeartbeatInterval = DefaultHarnessHeartbeatInterval
	}
	if opts.OfflineAfter <= 0 {
		opts.OfflineAfter = DefaultHarnessOfflineAfter
	}
	if opts.HeartbeatMinInterval <= 0 {
		opts.HeartbeatMinInterval = DefaultHeartbeatMinInterval
	}
	if opts.MaxHarnessesPerAccount <= 0 {
		opts.MaxHarnessesPerAccount = DefaultMaxHarnessesPerAccount
	}
	if opts.MaxAgentsPerAccount <= 0 {
		opts.MaxAgentsPerAccount = DefaultMaxAgentsPerAccount
	}
	return &Service{
		db:                   opts.DB,
		runtime:              opts.Runtime,
		log:                  opts.Logger,
		now:                  opts.Now,
		heartbeatInterval:    opts.HeartbeatInterval,
		offlineAfter:         opts.OfflineAfter,
		heartbeatMinInterval: opts.HeartbeatMinInterval,
		maxHarnesses:         opts.MaxHarnessesPerAccount,
		maxAgents:            opts.MaxAgentsPerAccount,
		heartbeatAt:          make(map[string]int64),
	}, nil
}

// nowMillis 返回当前 UTC 毫秒（所有写入时间来自这里，S1 §3.8）。
func (s *Service) nowMillis() int64 { return s.now().UnixMilli() }

// harnessOnline 判定 harness 在线：存在活 SSE 且 lastSeenAt 在离线阈值内（05 §2.4）。
// lastSeenAt 为空视为新鲜（有活连接即说明进程在线；seed/新建行不因此误判）。
func (s *Service) harnessOnline(harness *store.Harness) bool {
	if harness == nil || harness.RevokedAt != nil {
		return false
	}
	if !s.runtime.HarnessOnline(harness.ID) {
		return false
	}
	if harness.LastSeenAt == nil {
		return true
	}
	return s.nowMillis()-*harness.LastSeenAt <= s.offlineAfter.Milliseconds()
}

// harnessView 读取 harness 并映射 DTO（含在线判定）。
func (s *Service) harnessView(harness store.Harness) HarnessDTO {
	return harnessDTO(harness, s.harnessOnline(&harness))
}

// loadHarness 按主键读取未删除 harness；不存在/已删统一 404 harness_not_found。
func (s *Service) loadHarness(ctx context.Context, harnessID string) (*store.Harness, error) {
	harness, err := store.GetHarness(ctx, s.db, harnessID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, domain.ErrHarnessNotFound()
		}
		return nil, domain.ErrInternal(err)
	}
	if harness.RevokedAt != nil {
		return nil, domain.ErrHarnessNotFound()
	}
	return harness, nil
}

// ownHarnessID 解析 harness token 对应的自身 harness（设备维度唯一）。
func (s *Service) ownHarnessID(ctx context.Context, principal Principal) (string, error) {
	harness, err := store.FindHarnessByDevice(ctx, s.db, principal.AccountID, principal.DeviceID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return "", domain.ErrHarnessNotRegistered()
		}
		return "", domain.ErrInternal(err)
	}
	return harness.ID, nil
}

// touchHarness 刷新 harness 最近活跃时间（任意 harnessToken 请求；失败只告警）。
func (s *Service) touchHarness(harnessID string) {
	if harnessID == "" {
		return
	}
	if err := store.TouchHarnessLastSeen(context.WithoutCancel(context.Background()), s.db, harnessID, s.nowMillis()); err != nil {
		s.log.Debug("access.touch_harness_fail", "harness_id", harnessID, "err", err)
	}
}

// RegisterHarness 实现 POST /harnesses（仅 harnessToken；按 deviceId 幂等，05 §2.2）。
// 校验顺序（fixtures 冻结）：先校验 type/name/version/capabilities（非法 → 对应 400），
// 再走幂等查询/新建（幂等命中不修改字段、不校验业务字段之外的内容）。
func (s *Service) RegisterHarness(ctx context.Context, principal Principal, in RegisterHarnessInput) (bool, HarnessDTO, error) {
	if !principal.IsHarness() {
		return false, HarnessDTO{}, domain.ErrForbiddenRole()
	}
	if err := ValidateHarnessType(in.Type); err != nil {
		return false, HarnessDTO{}, err
	}
	name, err := NormalizeHarnessName(in.Name)
	if err != nil {
		return false, HarnessDTO{}, err
	}
	version, err := NormalizeHarnessVersion(in.Version)
	if err != nil {
		return false, HarnessDTO{}, err
	}
	capabilities, err := NormalizeCapabilities(in.Capabilities)
	if err != nil {
		return false, HarnessDTO{}, err
	}

	now := s.nowMillis()
	created := store.Harness{
		AccountID:    principal.AccountID,
		DeviceID:     principal.DeviceID,
		Type:         in.Type,
		Name:         name,
		Version:      version,
		Capabilities: string(capabilities),
		CreatedAt:    now,
	}
	var (
		existing *store.Harness
		rev      int64
	)
	txErr := s.db.WithinTx(ctx, func(tx *store.Tx) error {
		// 幂等复查必须在事务内（BEGIN IMMEDIATE 已持写锁）：两个并发注册都可能先读到
		// 「不存在」；先到者提交后，后到者在此看到已提交行并按幂等返回同一 harness（SERVER-07）。
		found, findErr := store.FindHarnessByDevice(ctx, tx, principal.AccountID, principal.DeviceID)
		if findErr == nil {
			existing = found
			return nil
		}
		if !errors.Is(findErr, store.ErrNotFound) {
			return findErr
		}
		count, err := store.CountHarnesses(ctx, tx, principal.AccountID)
		if err != nil {
			return err
		}
		if count >= s.maxHarnesses {
			return domain.ErrTooManyHarnesses()
		}
		harnessID, err := store.NextID(ctx, tx, store.SeqHarness, now)
		if err != nil {
			return err
		}
		rev, err = store.BumpRev(ctx, tx, now)
		if err != nil {
			return err
		}
		created.ID = harnessID
		return store.CreateHarness(ctx, tx, &created)
	})
	if txErr != nil {
		return false, HarnessDTO{}, mapAccessError(txErr)
	}
	if existing != nil {
		s.touchHarness(existing.ID)
		return false, s.harnessView(*existing), nil
	}
	s.runtime.StateChanged([]string{principal.AccountID}, rev)
	s.log.Info("access.harness.register", "account_id", principal.AccountID, "harness_id", created.ID)
	return true, s.harnessView(created), nil
}

// ListHarnesses 实现 GET /harnesses（仅 app；只列本账号未删除 harness）。
func (s *Service) ListHarnesses(ctx context.Context, principal Principal) ([]HarnessDTO, error) {
	if !principal.IsApp() {
		return nil, domain.ErrForbiddenRole()
	}
	harnesses, err := store.ListHarnessesByAccount(ctx, s.db, principal.AccountID)
	if err != nil {
		return nil, domain.ErrInternal(err)
	}
	result := make([]HarnessDTO, 0, len(harnesses))
	for _, harness := range harnesses {
		result = append(result, s.harnessView(harness))
	}
	return result, nil
}

// GetHarness 实现 GET /harnesses/{id}（app owner 或 harness 自身；详情含 agents[]）。
func (s *Service) GetHarness(ctx context.Context, principal Principal, harnessID string) (HarnessDTO, error) {
	harness, err := s.requireHarnessAccess(ctx, principal, harnessID)
	if err != nil {
		return HarnessDTO{}, err
	}
	view := s.harnessView(*harness)
	agentIDs, err := store.ListHarnessAgents(ctx, s.db, harness.ID)
	if err != nil {
		return HarnessDTO{}, domain.ErrInternal(err)
	}
	view.Agents = make([]HarnessAgentRef, 0, len(agentIDs))
	for _, agentID := range agentIDs {
		view.Agents = append(view.Agents, HarnessAgentRef{AgentID: agentID, Status: AttachmentStatusAttached})
	}
	return view, nil
}

// PatchHarness 实现 PATCH /harnesses/{id}（仅 harness 自身；name/version/capabilities 可改）。
func (s *Service) PatchHarness(ctx context.Context, principal Principal, harnessID string, in PatchHarnessInput) (HarnessDTO, error) {
	if !principal.IsHarness() {
		return HarnessDTO{}, domain.ErrForbiddenRole()
	}
	harness, err := s.loadHarness(ctx, harnessID)
	if err != nil {
		return HarnessDTO{}, err
	}
	ownID, err := s.ownHarnessID(ctx, principal)
	if err != nil {
		return HarnessDTO{}, err
	}
	if ownID != harness.ID {
		return HarnessDTO{}, domain.ErrForbiddenOwner()
	}

	name := harness.Name
	if in.Name != nil {
		name, err = NormalizeHarnessName(*in.Name)
		if err != nil {
			return HarnessDTO{}, err
		}
	}
	version := harness.Version
	if in.Version != nil {
		version, err = NormalizeHarnessVersion(*in.Version)
		if err != nil {
			return HarnessDTO{}, err
		}
	}
	capabilities := harness.Capabilities
	if len(in.Capabilities) > 0 {
		normalized, capErr := NormalizeCapabilities(in.Capabilities)
		if capErr != nil {
			return HarnessDTO{}, capErr
		}
		capabilities = string(normalized)
	}

	now := s.nowMillis()
	var rev int64
	txErr := s.db.WithinTx(ctx, func(tx *store.Tx) error {
		if err := store.UpdateHarness(ctx, tx, harness.ID, name, version, capabilities); err != nil {
			return err
		}
		var bumpErr error
		rev, bumpErr = store.BumpRev(ctx, tx, now)
		return bumpErr
	})
	if txErr != nil {
		return HarnessDTO{}, mapAccessError(txErr)
	}
	harness.Name, harness.Version, harness.Capabilities = name, version, capabilities
	s.runtime.StateChanged([]string{harness.AccountID}, rev)
	return s.harnessView(*harness), nil
}

// DeleteHarness 实现 DELETE /harnesses/{id}（owner app 或 harness 自身）：
// 软删 harness + 级联把承载 agent 置 detached；提交后断该 harness SSE（closed harness_deleted）。
func (s *Service) DeleteHarness(ctx context.Context, principal Principal, harnessID string) ([]HarnessAgentRef, error) {
	harness, err := s.requireHarnessAccess(ctx, principal, harnessID)
	if err != nil {
		return nil, err
	}
	now := s.nowMillis()
	var detachedAgentIDs []string
	var rev int64
	txErr := s.db.WithinTx(ctx, func(tx *store.Tx) error {
		agentIDs, err := store.DetachAgentsByHarness(ctx, tx, harness.ID, now)
		if err != nil {
			return err
		}
		detachedAgentIDs = agentIDs
		if err := store.RevokeHarness(ctx, tx, harness.ID, now); err != nil {
			return err
		}
		rev, err = store.BumpRev(ctx, tx, now)
		return err
	})
	if txErr != nil {
		return nil, mapAccessError(txErr)
	}
	s.runtime.HarnessDeleted(harness.ID)
	s.runtime.StateChanged([]string{harness.AccountID}, rev)
	s.log.Info("access.harness.delete", "account_id", harness.AccountID, "harness_id", harness.ID,
		"detached_agents", len(detachedAgentIDs))
	result := make([]HarnessAgentRef, 0, len(detachedAgentIDs))
	for _, agentID := range detachedAgentIDs {
		result = append(result, HarnessAgentRef{AgentID: agentID})
	}
	return result, nil
}

// Heartbeat 实现 POST /harnesses/{id}/heartbeat（仅 harness 自身）：
// 按设备限流（最小间隔 10s），刷新 lastSeenAt 后返回 online 与心跳参数（05 §2.4）。
func (s *Service) Heartbeat(ctx context.Context, principal Principal, harnessID string) (HeartbeatResult, error) {
	if !principal.IsHarness() {
		return HeartbeatResult{}, domain.ErrForbiddenRole()
	}
	harness, err := s.loadHarness(ctx, harnessID)
	if err != nil {
		return HeartbeatResult{}, err
	}
	ownID, err := s.ownHarnessID(ctx, principal)
	if err != nil {
		return HeartbeatResult{}, err
	}
	if ownID != harness.ID {
		return HeartbeatResult{}, domain.ErrForbiddenOwner()
	}

	now := s.nowMillis()
	if retryAfter, limited := s.checkHeartbeatInterval(harness.ID, now); limited {
		return HeartbeatResult{}, domain.ErrTooManyRequests(retryAfter)
	}
	if err := store.TouchHarnessLastSeen(ctx, s.db, harness.ID, now); err != nil {
		return HeartbeatResult{}, domain.ErrInternal(err)
	}
	harness.LastSeenAt = &now
	return HeartbeatResult{
		Online:               s.harnessOnline(harness),
		ServerAt:             now,
		HeartbeatIntervalSec: int(s.heartbeatInterval / time.Second),
		OfflineAfterSec:      int(s.offlineAfter / time.Second),
	}, nil
}

// checkHeartbeatInterval 按 harness 判定心跳最小间隔；超频返回剩余毫秒（最小 1）。
func (s *Service) checkHeartbeatInterval(harnessID string, now int64) (int64, bool) {
	minInterval := s.heartbeatMinInterval.Milliseconds()
	s.heartbeatMu.Lock()
	defer s.heartbeatMu.Unlock()
	last, ok := s.heartbeatAt[harnessID]
	if ok && minInterval > 0 {
		if elapsed := now - last; elapsed < minInterval {
			retryAfter := minInterval - elapsed
			if retryAfter < 1 {
				retryAfter = 1
			}
			return retryAfter, true
		}
	}
	s.heartbeatAt[harnessID] = now
	return 0, false
}

// ListHarnessAcks 实现 GET /harnesses/{id}/acks（app owner 或 harness 自身；R1 可空）。
func (s *Service) ListHarnessAcks(ctx context.Context, principal Principal, harnessID, conversationID string) ([]HarnessAckDTO, error) {
	harness, err := s.requireHarnessAccess(ctx, principal, harnessID)
	if err != nil {
		return nil, err
	}
	acks, err := store.ListHarnessAcks(ctx, s.db, harness.ID, conversationID)
	if err != nil {
		return nil, domain.ErrInternal(err)
	}
	result := make([]HarnessAckDTO, 0, len(acks))
	for _, ack := range acks {
		result = append(result, HarnessAckDTO{
			ConversationID: ack.ConversationID,
			Seq:            ack.AckedSeq,
			AckedAt:        ack.AckedAt,
		})
	}
	return result, nil
}

// requireHarnessAccess 校验 harness 读取权限：app 必须 owner，harness 必须是自身。
func (s *Service) requireHarnessAccess(ctx context.Context, principal Principal, harnessID string) (*store.Harness, error) {
	harness, err := s.loadHarness(ctx, harnessID)
	if err != nil {
		return nil, err
	}
	switch {
	case principal.IsApp():
		if harness.AccountID != principal.AccountID {
			return nil, domain.ErrForbiddenOwner()
		}
	case principal.IsHarness():
		ownID, ownErr := s.ownHarnessID(ctx, principal)
		if ownErr != nil {
			return nil, ownErr
		}
		if ownID != harness.ID {
			return nil, domain.ErrForbiddenOwner()
		}
	default:
		return nil, domain.ErrForbiddenRole()
	}
	return harness, nil
}

// mapAccessError 把 store 注入错误统一映射为 500 internal；domain.*Error 原样透传。
func mapAccessError(err error) error {
	if err == nil {
		return nil
	}
	var domainErr *domain.Error
	if errors.As(err, &domainErr) {
		return domainErr
	}
	return domain.ErrInternal(err)
}
