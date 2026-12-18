package domain

import (
	"context"
	"time"
)

// 本文件定义领域层依赖的持久化端口（repository 接口）与用例输入/结果载体。
// 实现位于 internal/store（store → domain 是允许的依赖方向，S1 §6.1）；domain 不 import
// database/sql、不拼 SQL。方法返回的哨兵错误见 errors.go（ErrNotFound / ErrIdempotencyConflict /
// ErrAttachmentConflict）。

// Clock 是时间注入点：返回 UTC 毫秒（S1 §3.8）。nil 表示 time.Now（见 withClock）。
type Clock func() time.Time

// CreateConversationCommand 是 CreateConversation 的入参：会话行 + 成员两行在同一事务内落库。
// 已存在同 dm_key 的会话时返回 created=false（并发由 BEGIN IMMEDIATE + 唯一索引收敛）。
type CreateConversationCommand struct {
	Type      string
	Title     string
	Avatar    string
	DMKey     string // dm_user='acc0000000001:acc0000000002'（账号升序）、dm_agent='acc0000000001:a2'；group 为空
	CreatedBy string
	Members   []ConversationMember
	Now       int64
	// ViewerAccountID/ViewerDeviceID 是返回会话时用于填充 unread/readSeq 的观察者（当前设备）；
	// 创建成功与命中已有会话都返回同一形状（草案 §4.1/N2 #3）。
	ViewerAccountID string
	ViewerDeviceID  string
}

// AppendMessageCommand 是 AppendMessage 的入参。调用方（MessageService）已完成认证、会话可见性、
// 发送权、参数、附件归属与 mentions/replyTo 校验，并算好 body_hash；本命令在同一写事务内完成
// 幂等复查、seq 分配、消息插入、附件引用绑定、幂等键写入（S2 §6.1）。
type AppendMessageCommand struct {
	ConversationID string
	ClientMsgID    string
	// PrincipalKind/PrincipalID 是幂等域：app=accountId、harness=harnessId（B9）。
	PrincipalKind string
	PrincipalID   string
	// AccountID 是幂等键的 account_id（app=本人账号；harness=harness 所属账号），受库 CHECK 约束。
	AccountID   string
	SenderKind  string
	SenderID    string // system 传空串（库内存 ''，DTO id=null）
	SenderName  string
	Text        string
	Attachments []MessageAttachment
	Mentions    []MemberRef
	ReplyTo     *ReplyTo
	BodyHash    string // sha256 canonical(text,attachments,mentions,replyTo) 小写 hex
	Now         int64
	ExpiresAt   int64 // 幂等窗口过期时间（默认 now+10min）
}

// AppendMessageResult 是发送结果：Duplicate=true 表示幂等命中（不分配新 seq、不重复推送）。
type AppendMessageResult struct {
	Message   Message
	Duplicate bool
}

// SetReadCursorCommand 是已读回执的入参：readSeq = max(存储值, min(Seq, lastSeq))，单调不回退。
type SetReadCursorCommand struct {
	AccountID      string
	DeviceID       string
	ConversationID string
	Seq            int64
	Now            int64
}

// StoredFile 是附件引用校验时读取的文件元信息（files / drive_files 的公共子集）。
type StoredFile struct {
	ID             string
	OwnerAccountID string
	Name           string
	Size           int64
	Mime           string
	DurationMs     *int64
	StorageArea    string // files：buffer|permanent；drive_files 为空
	ExpiresAt      *int64
	DeletedAt      *int64
}

// Agent 是 agent 的读取载体（dm_agent 创建与发送身份校验用）。
type Agent struct {
	ID             string
	OwnerAccountID string
	Name           string
	Avatar         string
	Visibility     string
}

// AgentAttachment 是 agent 当前承载关系的读取载体（最近一条，含 detached 历史）。
type AgentAttachment struct {
	AgentID    string
	HarnessID  string
	Status     string
	AttachedAt int64
}

// AgentBinding 是「会话内 agent 成员 → 承载 harness」映射，用于事件扇出目标（S3 §4.1）。
type AgentBinding struct {
	AgentID   string
	HarnessID string
	AccountID string // agent 的 owner accountId
}

// ConversationRepo 是会话读写端口。
type ConversationRepo interface {
	// CreateConversation 在单写事务内创建会话与成员并 bump rev；dm_key 已存在返回已有会话 ID
	// 且 created=false（rev=0，不重复 bump）。
	CreateConversation(ctx context.Context, cmd CreateConversationCommand) (conversation Conversation, created bool, rev int64, err error)
	// GetConversation 读取会话详情（成员/最新消息/当前设备 unread+readSeq）；不存在或已删除返回
	// ErrNotFound。不在此做成员校验（由领域服务按身份判定，B13 统一 404）。
	GetConversation(ctx context.Context, conversationID, accountID, deviceID string) (Conversation, error)
	// ListConversations 按 updatedAt DESC、conversationId ASC 做游标分页，返回当前账号的会话摘要；
	// hasMore 表示本方向还有更多。
	ListConversations(ctx context.Context, accountID, deviceID string, after *ConversationCursor, limit int) (conversations []Conversation, hasMore bool, err error)
}

// MessageRepo 是消息读写与附件引用端口。
type MessageRepo interface {
	// AppendMessage 在单写事务内完成幂等复查 → seq 分配 → 消息插入 → 附件引用绑定 → 幂等键写入
	// （S2 §6.1）。同幂等域不同体/会话返回 ErrIdempotencyConflict；聊天附件已被绑定返回
	// ErrAttachmentConflict。
	AppendMessage(ctx context.Context, cmd AppendMessageCommand) (AppendMessageResult, error)
	// LookupIdempotency 在事务前做幂等查询（先权限后查重，S3 §6）；命中返回已写入消息 + duplicate=true，
	// 冲突返回 ErrIdempotencyConflict，未命中 hit=false。窗口外旧键按未命中处理。
	LookupIdempotency(ctx context.Context, principalKind, principalID, clientMsgID, conversationID, bodyHash string, now int64) (result AppendMessageResult, hit bool, err error)
	// ListMessages 返回按 seq 升序的一页消息与分页元信息（hasMore/headSeq/tailSeq/lastSeq，草案 §4.5）；
	// beforeSeq/afterSeq 为排他边界且互斥（由调用方保证），都为 nil 表示最新一页。
	ListMessages(ctx context.Context, conversationID string, beforeSeq, afterSeq *int64, limit int) (MessagePage, error)
	// MessageExists 校验 replyTo 指针（同会话且 messageId↔seq 一致）。
	MessageExists(ctx context.Context, conversationID, messageID string, seq int64) (bool, error)
	// GetChatAttachment 读取聊天附件元信息；不存在返回 ErrNotFound。
	GetChatAttachment(ctx context.Context, fileID string) (StoredFile, error)
	// GetDriveAttachment 读取网盘文件元信息；不存在返回 ErrNotFound。
	GetDriveAttachment(ctx context.Context, fileID string) (StoredFile, error)
}

// ReadRepo 是每设备已读游标端口。
type ReadRepo interface {
	// SetReadCursor 在单写事务内夹取并 UPSERT 游标（MAX 语义，单调不回退），返回回执响应与
	// advanced（游标是否前进；只有前进才广播 read 帧）。
	SetReadCursor(ctx context.Context, cmd SetReadCursorCommand) (state ReadState, advanced bool, err error)
}

// AgentRepo 是 agent/承载关系只读端口（R1 单账号 + 自有 agent）。
type AgentRepo interface {
	// GetAgent 读取未删除 agent；不存在/已删返回 ErrNotFound。
	GetAgent(ctx context.Context, agentID string) (Agent, error)
	// GetAgentAttachment 读取 agent 最近一条承载关系（含 detached 历史）；无记录返回 ErrNotFound。
	GetAgentAttachment(ctx context.Context, agentID string) (AgentAttachment, error)
	// ListAgentBindings 返回会话内当前 agent 成员中处于 attached 的承载关系（事件扇出目标）。
	ListAgentBindings(ctx context.Context, conversationID string) ([]AgentBinding, error)
}

// nowOr 归一化 Clock：nil → time.Now。
func (c Clock) nowOr() time.Time {
	if c == nil {
		return time.Now()
	}
	return c()
}

// NowMillis 返回当前 UTC 毫秒（由注入 Clock 决定）。
func (c Clock) NowMillis() int64 { return c.nowOr().UnixMilli() }
