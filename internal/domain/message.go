package domain

import (
	"context"
	"errors"
	"sync"
	"time"
)

// 本文件是消息用例（草案 §4.3–§4.7）：
//   - Send：限流 → 会话可见性/发送权 → 参数 → 幂等查询（先权限后查重）→ 附件归属 → mentions/replyTo
//     → store 单事务分配 seq/落库/绑定附件/写幂等键 → 事件回调（提交后）。
//   - List：历史分页（seq 锚/不透明 cursor；beforeSeq/afterSeq 互斥）。
//   - Read：每设备已读游标（单调不回退、越界夹取），游标前进才回调 read 事件。
//   - Typing：内存短状态（5s TTL，不落库、不 bump rev），限流 ≥2s/设备/会话，只回调事件。
//
// 错误码（草案 §1.5/B13）：会话不存在/不可见/非成员 → 404 conversation_not_found；
// 403 not_member 仅 harness asAgentId 指定未 attach 或非成员的 agent；幂等冲突 → 409
// idempotency_conflict；发送超频 → 429 rate_limited（带 retryAfterMs）。

// 幂等窗口与 typing TTL（草案 §4.3：≥10 分钟；§4.7：默认 5s，可配）。
const (
	defaultIdempotencyWindow = 10 * time.Minute
	typingTTLMillis          = int64(5 * 1000)
)

// MessageService 是消息用例服务。
type MessageService struct {
	conversations     ConversationRepo
	messages          MessageRepo
	reads             ReadRepo
	agents            AgentRepo
	limiter           *RateLimiter
	emit              EventHandler
	now               Clock
	idempotencyWindow time.Duration
	// publishLocks 按 conversationId 分片，串行化「AppendMessage 提交 → emitMessage（SSE 入队）」
	// 临界区，保证同一会话的 message 帧按 seq 升序发布（SERVER-03）。锁序：发布锁 → SQLite 写锁；
	// 持锁期间不得反向拿其它业务锁。
	publishLocks [messagePublishLockShards]sync.Mutex
}

// messagePublishLockShards 是会话发布锁的分片数（固定小数组，无需清理/不泄漏 map 键）。
const messagePublishLockShards = 256

// lockConversationPublish 锁定某会话的「提交 → 发布」临界区，返回解锁函数。
func (s *MessageService) lockConversationPublish(conversationID string) func() {
	// FNV-1a 32 位内联 hash，避免每次发送分配 fnv 对象。
	var hash uint32 = 2166136261
	for i := 0; i < len(conversationID); i++ {
		hash ^= uint32(conversationID[i])
		hash *= 16777619
	}
	mu := &s.publishLocks[hash%messagePublishLockShards]
	mu.Lock()
	return mu.Unlock
}

// MessageOption 是 MessageService 的可选注入项。
type MessageOption func(*MessageService)

// WithMessageClock 注入时钟（测试固定时间用）。
func WithMessageClock(now Clock) MessageOption {
	return func(s *MessageService) { s.now = now }
}

// WithMessageEvents 注入事件回调（SSE 集成任务接）。
func WithMessageEvents(emit EventHandler) MessageOption {
	return func(s *MessageService) { s.emit = emit }
}

// WithRateLimiter 替换限流器（测试可用更小阈值验证 429）。
func WithRateLimiter(limiter *RateLimiter) MessageOption {
	return func(s *MessageService) { s.limiter = limiter }
}

// WithIdempotencyWindow 替换幂等窗口（默认 10 分钟）。
func WithIdempotencyWindow(window time.Duration) MessageOption {
	return func(s *MessageService) { s.idempotencyWindow = window }
}

// NewMessageService 构造消息服务。
func NewMessageService(conversations ConversationRepo, messages MessageRepo, reads ReadRepo, agents AgentRepo, opts ...MessageOption) *MessageService {
	service := &MessageService{
		conversations: conversations,
		messages:      messages,
		reads:         reads,
		agents:        agents,
	}
	for _, opt := range opts {
		opt(service)
	}
	if service.limiter == nil {
		service.limiter = NewRateLimiter(service.now, DefaultRateLimits())
	}
	if service.idempotencyWindow <= 0 {
		service.idempotencyWindow = defaultIdempotencyWindow
	}
	return service
}

// Send 发送消息（app 或 harness 以 agent 身份）。
func (s *MessageService) Send(ctx context.Context, identity Identity, conversationID string, in SendMessageInput) (SendMessageResult, error) {
	// 限流先于参数/权限（S3 §12.3；不写库、不分配 seq）。两人维度先超限者拒（草案 §4.7）。
	if retry, allowed := s.limiter.AllowSend(identity.AccountID, identity.DeviceID); !allowed {
		return SendMessageResult{}, ErrRateLimited(retry.Milliseconds())
	}

	conv, err := s.loadConversation(ctx, identity, conversationID)
	if err != nil {
		return SendMessageResult{}, err
	}
	bindings, err := s.agents.ListAgentBindings(ctx, conversationID)
	if err != nil {
		return SendMessageResult{}, ErrInternal(err)
	}
	// harness 的会话可见性 = 其承载 agent 是会话成员（03 §1.2/§13）；不可见一律 404（B13）。
	if identity.IsHarness() && !harnessVisible(bindings, identity.HarnessID) {
		return SendMessageResult{}, ErrConversationNotFound()
	}
	// dm_agent 的 agent 已 detach 时不可作为发送目标（05 §4.3：向 detached agent 发送 → 409）。
	if err := s.requireDMTargetAttached(ctx, identity, conv); err != nil {
		return SendMessageResult{}, err
	}
	sender, principalID, err := s.resolveSender(ctx, identity, conv, in)
	if err != nil {
		return SendMessageResult{}, err
	}
	readOnly, err := s.conversationReadOnly(ctx, conv)
	if err != nil {
		return SendMessageResult{}, ErrInternal(err)
	}
	if readOnly {
		return SendMessageResult{}, NewError(CodeConversationReadOnly, "会话已只读")
	}

	// 参数格式（草案 §4.3 校验顺序第 ④ 步；幂等查重在其后）。
	if err := validateSendBody(in); err != nil {
		return SendMessageResult{}, err
	}
	if err := validateMentions(conv, in.Mentions); err != nil {
		return SendMessageResult{}, err
	}
	if err := s.validateReply(ctx, conversationID, in.ReplyTo); err != nil {
		return SendMessageResult{}, err
	}

	now := s.now.NowMillis()
	// 幂等体摘要只依赖客户端提交的形状（不含服务端回填的 mention name 快照）。
	bodyHash := BodyHash(in.Text, in.Attachments, in.Mentions, in.ReplyTo)
	// ⑤ 幂等查询（先权限后查重）：命中直接返回首次写入的 message，不解析附件、不分配 seq、不推送。
	if stored, hit, lookupErr := s.messages.LookupIdempotency(
		ctx, principalKind(identity), principalID, in.ClientMsgID, conversationID, bodyHash, now,
	); lookupErr != nil {
		if errors.Is(lookupErr, ErrIdempotencyConflict) {
			return SendMessageResult{}, NewError(CodeIdempotencyConflict, "同一 clientMsgId 的请求体或会话不一致").WithField("clientMsgId")
		}
		return SendMessageResult{}, ErrInternal(lookupErr)
	} else if hit {
		return SendMessageResult{Message: stored.Message, Duplicate: stored.Duplicate}, nil
	}

	// ⑥ 附件归属与元信息回填（草案 §9.2）。
	attachments, err := s.resolveAttachments(ctx, identity, in.Attachments)
	if err != nil {
		return SendMessageResult{}, err
	}
	// mention 的 name 是发送时昵称快照（账号系统 v0.3 §5）：历史 @ 显示发送时昵称。
	mentions := snapshotMentionNames(conv, in.Mentions)
	// 同一会话的提交顺序即 seq 顺序；发布也必须按同一把会话锁串行，否则两个并发 Send 会
	// 出现「提交 seq=1 后被调度走，seq=2 已 emit，seq=1 才 emit」导致 SSE message 帧乱序。
	unlockPublish := s.lockConversationPublish(conversationID)
	defer unlockPublish()

	result, err := s.messages.AppendMessage(ctx, AppendMessageCommand{
		ConversationID: conversationID,
		ClientMsgID:    in.ClientMsgID,
		PrincipalKind:  principalKind(identity),
		PrincipalID:    principalID,
		AccountID:      identity.AccountID,
		SenderKind:     sender.Kind,
		SenderID:       senderID(sender),
		SenderName:     senderName(sender),
		Text:           in.Text,
		Attachments:    attachments,
		Mentions:       mentions,
		ReplyTo:        in.ReplyTo,
		BodyHash:       bodyHash,
		Now:            now,
		ExpiresAt:      now + s.idempotencyWindow.Milliseconds(),
	})
	if err != nil {
		switch {
		case errors.Is(err, ErrIdempotencyConflict):
			return SendMessageResult{}, NewError(CodeIdempotencyConflict, "同一 clientMsgId 的请求体或会话不一致").WithField("clientMsgId")
		case errors.Is(err, ErrAttachmentConflict):
			return SendMessageResult{}, NewError(CodeConflict, "附件已被使用").WithReason("attachment_already_used").WithField("attachments")
		case errors.Is(err, ErrNotFound):
			return SendMessageResult{}, ErrConversationNotFound()
		default:
			return SendMessageResult{}, ErrInternal(err)
		}
	}
	if !result.Duplicate {
		s.emitMessage(conv, result.Message, identity, bindings, now)
	}
	return SendMessageResult{Message: result.Message, Duplicate: result.Duplicate}, nil
}

// List 返回历史消息分页（草案 §4.5）。
func (s *MessageService) List(ctx context.Context, identity Identity, conversationID string, query ListMessagesQuery) (MessagePage, error) {
	conv, err := s.loadConversation(ctx, identity, conversationID)
	if err != nil {
		return MessagePage{}, err
	}
	if err := s.requireReadable(ctx, identity, conv); err != nil {
		return MessagePage{}, err
	}
	limit, ok := normalizeLimit(query.Limit)
	if !ok {
		return MessagePage{}, ErrInvalidLimit()
	}
	beforeSeq, afterSeq := query.BeforeSeq, query.AfterSeq
	if query.Cursor != "" {
		// cursor 与 seq 锚二选一（草案 §4.5）。
		if beforeSeq != nil || afterSeq != nil {
			return MessagePage{}, ErrInvalidCursor()
		}
		cursor, decodeErr := DecodeMessageCursor(query.Cursor)
		if decodeErr != nil {
			return MessagePage{}, ErrInvalidCursor()
		}
		switch cursor.Direction {
		case CursorDirectionBefore:
			seq := cursor.Seq
			beforeSeq = &seq
		case CursorDirectionAfter:
			seq := cursor.Seq
			afterSeq = &seq
		case CursorDirectionLatest:
			// 无锚 = 最新一页。
		}
	}
	if beforeSeq != nil && afterSeq != nil {
		return MessagePage{}, ErrInvalidSeq()
	}
	page, err := s.messages.ListMessages(ctx, conversationID, beforeSeq, afterSeq, limit)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return MessagePage{}, ErrConversationNotFound()
		}
		return MessagePage{}, ErrInternal(err)
	}
	if page.Messages == nil {
		page.Messages = []Message{}
	}
	return page, nil
}

// Read 上报每设备已读游标并返回（夹取后的）readSeq/lastSeq/unread（草案 §4.6）。
func (s *MessageService) Read(ctx context.Context, identity Identity, conversationID string, in ReadInput) (ReadState, error) {
	if !identity.IsApp() {
		return ReadState{}, ErrForbiddenRole()
	}
	if !ValidConversationID(conversationID) {
		return ReadState{}, ErrInvalidConversationID()
	}
	if in.Seq < 0 {
		return ReadState{}, ErrInvalidSeq()
	}
	conv, err := s.loadConversation(ctx, identity, conversationID)
	if err != nil {
		return ReadState{}, err
	}
	if !containsMember(conv.Members, KindAccount, identity.AccountID) {
		return ReadState{}, ErrConversationNotFound()
	}
	now := s.now.NowMillis()
	state, advanced, err := s.reads.SetReadCursor(ctx, SetReadCursorCommand{
		AccountID:      identity.AccountID,
		DeviceID:       identity.DeviceID,
		ConversationID: conversationID,
		Seq:            in.Seq,
		Now:            now,
	})
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return ReadState{}, ErrConversationNotFound()
		}
		return ReadState{}, ErrInternal(err)
	}
	if advanced {
		// read 帧只投同账号其它 app 连接（排除发起设备、不下发 harness，A7）；由 SSE 侧过滤。
		s.emit.emit(Event{
			Kind:           EventReadReceipt,
			ConversationID: conversationID,
			Read: &ReadReceipt{
				AccountID: identity.AccountID,
				DeviceID:  identity.DeviceID,
				ReadSeq:   state.ReadSeq,
				At:        now,
			},
			At:      now,
			Targets: EventTargets{AccountIDs: []string{identity.AccountID}, OriginDeviceID: identity.DeviceID},
		})
	}
	return state, nil
}

// Typing 记录输入状态并回调 typing 事件（服务端不持久化，草案 §4.7）。
func (s *MessageService) Typing(ctx context.Context, identity Identity, conversationID string, in TypingInput) (TypingResult, error) {
	if !ValidConversationID(conversationID) {
		return TypingResult{}, ErrInvalidConversationID()
	}
	if in.State != TypingStart && in.State != TypingStop {
		return TypingResult{}, NewError(CodeInvalidRequest, "state 只能是 start 或 stop").WithField("state")
	}
	conv, err := s.loadConversation(ctx, identity, conversationID)
	if err != nil {
		return TypingResult{}, err
	}
	member, err := s.typingMember(ctx, identity, conv)
	if err != nil {
		return TypingResult{}, err
	}
	if retry, allowed := s.limiter.AllowTyping(identity.DeviceID, conversationID); !allowed {
		return TypingResult{}, ErrRateLimited(retry.Milliseconds())
	}
	now := s.now.NowMillis()
	expiresAt := now
	if in.State == TypingStart {
		expiresAt = now + typingTTLMillis
	}
	s.emit.emit(Event{
		Kind:           EventTyping,
		ConversationID: conversationID,
		Typing: &TypingState{
			Member:    member,
			State:     in.State,
			ExpiresAt: expiresAt,
		},
		At: now,
		Targets: EventTargets{
			AccountIDs:     accountTargets(conv.Members),
			OriginDeviceID: identity.DeviceID,
		},
	})
	return TypingResult{ExpiresAt: expiresAt}, nil
}

// loadConversation 读取会话并归一化错误（不存在/已删除 → 404 conversation_not_found）。
func (s *MessageService) loadConversation(ctx context.Context, identity Identity, conversationID string) (Conversation, error) {
	if !ValidConversationID(conversationID) {
		return Conversation{}, ErrInvalidConversationID()
	}
	conv, err := s.conversations.GetConversation(ctx, conversationID, identity.AccountID, identity.DeviceID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return Conversation{}, ErrConversationNotFound()
		}
		return Conversation{}, ErrInternal(err)
	}
	return conv, nil
}

// requireReadable 校验读权限：app 必须是 account 成员；harness 必须有承载 agent 在会话内。
func (s *MessageService) requireReadable(ctx context.Context, identity Identity, conv Conversation) error {
	if identity.IsApp() {
		if !containsMember(conv.Members, KindAccount, identity.AccountID) {
			return ErrConversationNotFound()
		}
		return nil
	}
	if identity.IsHarness() && identity.HarnessID != "" {
		bindings, err := s.agents.ListAgentBindings(ctx, conv.ConversationID)
		if err != nil {
			return ErrInternal(err)
		}
		for _, binding := range bindings {
			if binding.HarnessID == identity.HarnessID {
				return nil
			}
		}
		return ErrConversationNotFound()
	}
	return ErrForbiddenRole()
}

// typingMember 解析 typing 的成员身份（app=账号；harness=其在会话内的承载 agent 之一）。
func (s *MessageService) typingMember(ctx context.Context, identity Identity, conv Conversation) (MemberRef, error) {
	switch {
	case identity.IsApp():
		if !containsMember(conv.Members, KindAccount, identity.AccountID) {
			return MemberRef{}, ErrConversationNotFound()
		}
		return MemberRef{Kind: KindAccount, ID: identity.AccountID}, nil
	case identity.IsHarness():
		bindings, err := s.agents.ListAgentBindings(ctx, conv.ConversationID)
		if err != nil {
			return MemberRef{}, ErrInternal(err)
		}
		for _, binding := range bindings {
			if binding.HarnessID == identity.HarnessID {
				return MemberRef{Kind: KindAgent, ID: binding.AgentID}, nil
			}
		}
		return MemberRef{}, ErrConversationNotFound()
	default:
		return MemberRef{}, ErrForbiddenRole()
	}
}

// resolveSender 推导发送者身份与幂等 principal（草案 §4.3：不采信请求体 sender）。
// 返回的 principalID 是幂等域 (principal_kind, principal_id) 的 id：app=accountId、harness=harnessId。
func (s *MessageService) resolveSender(ctx context.Context, identity Identity, conv Conversation, in SendMessageInput) (Sender, string, error) {
	switch {
	case identity.IsApp():
		// B13 顺序：会话可见性（成员）先于发送权；非成员一律 404，不因 asAgentId 泄漏存在性。
		member, ok := findMember(conv.Members, KindAccount, identity.AccountID)
		if !ok {
			return Sender{}, "", ErrConversationNotFound()
		}
		if in.AsAgentID != "" {
			return Sender{}, "", ErrForbiddenRole()
		}
		accountID := identity.AccountID
		name := member.DisplayName
		return Sender{Kind: KindAccount, ID: &accountID, Name: &name}, identity.AccountID, nil

	case identity.IsHarness():
		if identity.HarnessID == "" {
			return Sender{}, "", ErrForbiddenRole()
		}
		if in.AsAgentID == "" {
			return Sender{}, "", NewError(CodeMissingAgent, "harness 发送必须指定 asAgentId").WithField("asAgentId")
		}
		if !ValidAgentID(in.AsAgentID) {
			return Sender{}, "", NewError(CodeInvalidRequest, "asAgentId 非法").WithField("asAgentId")
		}
		if !containsMember(conv.Members, KindAgent, in.AsAgentID) {
			return Sender{}, "", ErrNotMember()
		}
		attachment, err := s.agents.GetAgentAttachment(ctx, in.AsAgentID)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				return Sender{}, "", NewError(CodeAgentNotAttached, "agent 未 attach，不能发送")
			}
			return Sender{}, "", ErrInternal(err)
		}
		if attachment.Status != AttachmentStatusAttached {
			return Sender{}, "", NewError(CodeAgentNotAttached, "agent 未 attach，不能发送")
		}
		if attachment.HarnessID != identity.HarnessID {
			return Sender{}, "", ErrNotMember()
		}
		agent, err := s.agents.GetAgent(ctx, in.AsAgentID)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				return Sender{}, "", NewError(CodeConversationReadOnly, "会话已只读")
			}
			return Sender{}, "", ErrInternal(err)
		}
		agentID := in.AsAgentID
		name := agent.Name
		return Sender{Kind: KindAgent, ID: &agentID, Name: &name}, identity.HarnessID, nil

	default:
		return Sender{}, "", ErrForbiddenRole()
	}
}

// requireDMTargetAttached 校验 dm_agent 的 agent 当前仍 attach：detach 后该会话不可发消息
// （409 agent_not_attached；attached 但 offline 仍可发，05 §4.3）。
// 只约束 app 发送方；harness 以 asAgentId 发送时的归属/attach 校验在 resolveSender。
func (s *MessageService) requireDMTargetAttached(ctx context.Context, identity Identity, conv Conversation) error {
	if !identity.IsApp() || conv.Type != ConversationDMAgent {
		return nil
	}
	for _, member := range conv.Members {
		if member.Kind != KindAgent {
			continue
		}
		attachment, err := s.agents.GetAgentAttachment(ctx, member.ID)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				return NewError(CodeAgentNotAttached, "agent 未 attach，不能发送")
			}
			return ErrInternal(err)
		}
		if attachment.Status != AttachmentStatusAttached {
			return NewError(CodeAgentNotAttached, "agent 未 attach，不能发送")
		}
	}
	return nil
}

// conversationReadOnly 判断会话是否只读（草案 §1.5/A1）：
//   - store 侧已判定的 ReadOnly（dm_user 好友关系删除/拉黑、对方退出）直接生效；
//   - dm_agent 的 agent 已删除 → 只读。
//
// TODO(R2)：好友申请/拉黑由 02 分册写入 friendships，store 在读取会话时同步计算只读标记。
func (s *MessageService) conversationReadOnly(ctx context.Context, conv Conversation) (bool, error) {
	if conv.ReadOnly {
		return true, nil
	}
	if conv.Type != ConversationDMAgent {
		return false, nil
	}
	for _, member := range conv.Members {
		if member.Kind != KindAgent {
			continue
		}
		if _, err := s.agents.GetAgent(ctx, member.ID); err != nil {
			if errors.Is(err, ErrNotFound) {
				return true, nil
			}
			return false, err
		}
	}
	return false, nil
}

// validateSendBody 校验消息体参数（草案 §4.2/A3/A4/§9.4）。
func validateSendBody(in SendMessageInput) error {
	if in.ClientMsgID == "" {
		return NewError(CodeMissingClientMsgID, "缺少 clientMsgId").WithField("clientMsgId")
	}
	if !ValidClientMsgID(in.ClientMsgID) {
		return NewError(CodeInvalidClientMsgID, "clientMsgId 只能包含 1–64 个 [A-Za-z0-9_-]").WithField("clientMsgId")
	}
	if TextRuneCount(in.Text) > MaxTextRunes {
		return NewError(CodeTextTooLong, "正文超过 4000 个字符").WithField("text")
	}
	if !ValidAttachments(in.Attachments) {
		return NewError(CodeInvalidAttachments, "附件引用非法").WithField("attachments")
	}
	if in.Text == "" && len(in.Attachments) == 0 {
		return NewError(CodeEmptyMessage, "消息不能为空")
	}
	return nil
}

// validateMentions 校验 mentions 结构与成员范围（草案 A3/§7.5）。
// TODO(R2)：agent 成员的 allowMention grant 判定依赖 grants 仓储（04/05）。
func validateMentions(conv Conversation, mentions []MemberRef) error {
	if len(mentions) == 0 {
		return nil
	}
	if len(mentions) > MaxMentions {
		return NewError(CodeTooManyMentions, "mentions 超过 32 个").WithField("mentions")
	}
	if conv.Type == ConversationDMUser {
		return NewError(CodeInvalidMentions, "dm_user 会话不允许 mentions").WithField("mentions")
	}
	for _, ref := range mentions {
		if ref.Kind != KindAccount && ref.Kind != KindAgent {
			return NewError(CodeInvalidMentions, "mention 结构非法").WithField("mentions")
		}
		if !containsMember(conv.Members, ref.Kind, ref.ID) {
			return NewError(CodeInvalidMentions, "mention 目标不是会话成员").WithField("mentions")
		}
	}
	return nil
}

// snapshotMentionNames 在发送时给 mentions[] 写入 name 快照（账号系统 v0.3 §5）：
// 账号取当前 nickname、agent 取当前 name（均来自会话成员的读取时 displayName）；
// 成员列表的 displayName 仍是读取时当前昵称，与历史 @ 快照可以不同（有意接受的口径）。
// 客户端提交的 name 字段一律被服务端快照覆盖。
func snapshotMentionNames(conv Conversation, mentions []MemberRef) []MemberRef {
	if len(mentions) == 0 {
		return []MemberRef{}
	}
	displayNames := make(map[string]string, len(conv.Members))
	for _, member := range conv.Members {
		displayNames[member.Kind+"\x00"+member.ID] = member.DisplayName
	}
	snapshots := make([]MemberRef, len(mentions))
	for index, ref := range mentions {
		snapshot := MemberRef{Kind: ref.Kind, ID: ref.ID, Name: nil}
		if name := displayNames[ref.Kind+"\x00"+ref.ID]; name != "" {
			value := name
			snapshot.Name = &value
		}
		snapshots[index] = snapshot
	}
	return snapshots
}

// validateReply 校验 replyTo 指针：同会话且 messageId↔seq 一致（不存在与非同会话不区分）。
func (s *MessageService) validateReply(ctx context.Context, conversationID string, reply *ReplyTo) error {
	if reply == nil {
		return nil
	}
	if !ValidMessageID(reply.MessageID) || reply.Seq < 1 {
		return NewError(CodeInvalidReply, "replyTo 指针非法").WithField("replyTo")
	}
	exists, err := s.messages.MessageExists(ctx, conversationID, reply.MessageID, reply.Seq)
	if err != nil {
		return ErrInternal(err)
	}
	if !exists {
		return NewError(CodeInvalidReply, "被引用消息不存在或不在本会话").WithField("replyTo")
	}
	return nil
}

// resolveAttachments 校验附件归属并回填元信息快照（草案 §9.2；06 §4.7 校验顺序）：
//   - kind 合法（validateSendBody）→ 存在且属主为发送者（否则 404 not_found + resource=attachment）
//     → 聊天附件必须为 pending（attached → 409 conflict，reason=attachment_already_used）
//     → 同一条消息内重复 id（400 invalid_request，reason=duplicate_attachment）
//     → 数量 ≤ 10（400 invalid_request，reason=too_many_attachments）；
//   - drive：必须是当前账号的网盘文件（只引用，不复制字节、不改生命周期）。
func (s *MessageService) resolveAttachments(ctx context.Context, identity Identity, refs []AttachmentRef) ([]MessageAttachment, error) {
	snapshots := make([]MessageAttachment, 0, len(refs))
	now := s.now.NowMillis()
	for _, ref := range refs {
		switch ref.Kind {
		case AttachmentKindChat:
			file, err := s.messages.GetChatAttachment(ctx, ref.ID)
			if err != nil {
				if errors.Is(err, ErrNotFound) {
					return nil, ErrAttachmentNotFound("missing")
				}
				return nil, ErrInternal(err)
			}
			if file.DeletedAt != nil {
				return nil, ErrAttachmentNotFound("deleted")
			}
			if file.OwnerAccountID != identity.AccountID {
				// 非属主与不存在同口径（不泄露附件存在性）。
				return nil, ErrAttachmentNotFound("missing")
			}
			if file.ExpiresAt != nil && *file.ExpiresAt <= now {
				return nil, ErrAttachmentNotFound("expired")
			}
			if file.StorageArea != StorageAreaBuffer {
				return nil, NewError(CodeConflict, "附件已被使用").WithReason("attachment_already_used").WithField("attachments")
			}
			duration := ref.DurationMs
			if duration == nil {
				duration = file.DurationMs
			}
			snapshots = append(snapshots, MessageAttachment{
				Kind:       AttachmentKindChat,
				ID:         file.ID,
				Name:       file.Name,
				Size:       file.Size,
				Mime:       file.Mime,
				DurationMs: duration,
			})
		case AttachmentKindDrive:
			file, err := s.messages.GetDriveAttachment(ctx, ref.ID)
			if err != nil {
				if errors.Is(err, ErrNotFound) {
					return nil, ErrDriveFileNotFound("missing")
				}
				return nil, ErrInternal(err)
			}
			if file.DeletedAt != nil {
				return nil, ErrDriveFileNotFound("deleted")
			}
			if file.OwnerAccountID != identity.AccountID {
				return nil, ErrDriveFileNotFound("missing")
			}
			snapshots = append(snapshots, MessageAttachment{
				Kind: AttachmentKindDrive,
				ID:   file.ID,
				Name: file.Name,
				Size: file.Size,
				Mime: file.Mime,
			})
		default:
			return nil, NewError(CodeInvalidAttachments, "附件 kind 非法").WithField("attachments")
		}
	}
	// 06 §4.7：存在/属主/pending 校验之后才判重复与数量（失败时附件保持 pending，事务未开始）。
	if duplicateID := DuplicateAttachmentID(refs); duplicateID != "" {
		return nil, NewError(CodeInvalidRequest, "同一消息重复引用附件").
			WithReason("duplicate_attachment").WithField("attachments")
	}
	if len(refs) > MaxAttachmentsPerMessage {
		return nil, NewError(CodeInvalidRequest, "单条消息最多 10 个附件").
			WithReason("too_many_attachments").WithField("attachments")
	}
	return snapshots, nil
}

// emitMessage 在消息提交后回调事件：目标账号 = 会话 account 成员（含发送者账号多设备），
// agent→harness 映射由 Targets.Agents 给出；app 发送时带 OriginDeviceID（SSE 跳过发起连接）。
func (s *MessageService) emitMessage(conv Conversation, message Message, identity Identity, bindings []AgentBinding, at int64) {
	if s.emit == nil {
		return
	}
	targets := EventTargets{
		AccountIDs:      accountTargets(conv.Members),
		Agents:          bindings,
		SenderAccountID: identity.AccountID,
	}
	if identity.IsHarness() {
		targets.SenderHarnessID = identity.HarnessID
	} else {
		targets.OriginDeviceID = identity.DeviceID
	}
	s.emit.emit(Event{
		Kind:           EventMessageCommitted,
		ConversationID: conv.ConversationID,
		Message:        &message,
		At:             at,
		Targets:        targets,
	})
}

// principalKind 返回幂等 principal 类别（app=account，harness=harness）。
func principalKind(identity Identity) string {
	if identity.IsHarness() {
		return RoleHarness
	}
	return KindAccount
}

// findMember 查找成员并返回其快照。
func findMember(members []ConversationMember, kind, id string) (ConversationMember, bool) {
	for _, member := range members {
		if member.Kind == kind && member.ID == id {
			return member, true
		}
	}
	return ConversationMember{}, false
}

// harnessVisible 判断 harness 是否可见该会话：存在其承载且为会话成员的 agent。
func harnessVisible(bindings []AgentBinding, harnessID string) bool {
	if harnessID == "" {
		return false
	}
	for _, binding := range bindings {
		if binding.HarnessID == harnessID {
			return true
		}
	}
	return false
}

// senderID 返回发送者 DTO id（system 为 null）。
func senderID(sender Sender) string {
	if sender.ID == nil {
		return ""
	}
	return *sender.ID
}

// senderName 返回发送者快照名（system 为空）。
func senderName(sender Sender) string {
	if sender.Name == nil {
		return ""
	}
	return *sender.Name
}
