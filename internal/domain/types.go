package domain

// 本文件是领域层与协议 DTO 的类型定义：字段名/JSON tag 以 protocol-v4-草案.md §4.1/§4.2/
// §4.5/§4.7 为准（camelCase）。api 层直接把这些类型编码为成功信封，避免再手抄一份 DTO。

// 成员/发送者类别（草案 §4.1/§4.2）。
const (
	// KindAccount 表示人类账号成员/发送者（u{n}）。
	KindAccount = "account"
	// KindAgent 表示 agent 成员/发送者（a{n}）。
	KindAgent = "agent"
	// KindSystem 表示系统消息发送者（仅 harness 内部产生；D TO 的 id 为 null）。
	KindSystem = "system"
)

// 会话成员角色（草案 §4.1；dm 恒 member，owner/admin 仅群有意义）。
const (
	RoleOwner  = "owner"
	RoleAdmin  = "admin"
	RoleMember = "member"
)

// token/连接角色（草案 §5.1；与 auth 的 token role 一致）。
const (
	RoleApp     = "app"
	RoleHarness = "harness"
)

// 会话类型（草案 §4.1）。
const (
	ConversationDMUser  = "dm_user"
	ConversationDMAgent = "dm_agent"
	ConversationGroup   = "group"
)

// 消息附件种类（草案 §9.2）。
const (
	AttachmentKindChat  = "chat"
	AttachmentKindDrive = "drive"
)

// files.storage_area 取值（S2 §4.4：buffer=pending，permanent=attached）。
const (
	StorageAreaBuffer    = "buffer"
	StorageAreaPermanent = "permanent"
)

// agent 可见性（草案 §7.3；R1 只做 owner 本人）。
const (
	VisibilityPrivate = "private"
	VisibilityFriends = "friends"
	VisibilityGroup   = "group"
)

// agent 承载状态（S2 §4.5）。
const (
	AttachmentStatusAttached = "attached"
	AttachmentStatusDetached = "detached"
)

// typing 输入状态（草案 §4.7）。
const (
	TypingStart = "start"
	TypingStop  = "stop"
)

// 群设置默认值口径（group-chat-contract v1）：
//   - userInvitePolicy 仅存储，一期无账号邀请 API；
//   - maxMembers 是 account+agent 合计上限，一期固定默认 50；服务端另有可配置硬上限（默认 200）。
const (
	UserInvitePolicyOwnerOnly  = "owner_only"
	UserInvitePolicyAllMembers = "all_members"
	DefaultGroupMaxMembers     = 50
	DefaultGroupHardMaxMembers = 200

	// 旧协议常量保留供历史引用；一期 group-chat v1 不读取 join_policy。
	JoinPolicyInviteOnly = "invite_only"
	JoinPolicyRequest    = "request"
	JoinPolicyClosed     = "closed"
)

// Identity 是已认证请求者身份：由 auth 中间件从 token 推导后注入（不采信请求体）。
// app token：AccountID + DeviceID + Role=app；harness token：AccountID + DeviceID + HarnessID + Role=harness。
type Identity struct {
	AccountID string
	DeviceID  string
	HarnessID string
	Role      string
}

// IsApp 判断是否为 app（设备/人类账号）身份。
func (i Identity) IsApp() bool { return i.Role == RoleApp }

// IsHarness 判断是否为 harness（桥接）身份。
func (i Identity) IsHarness() bool { return i.Role == RoleHarness }

// Sender 是消息发送者 DTO（草案 §4.2）：system 的 ID/Name 为 null。
type Sender struct {
	Kind string  `json:"kind"`
	ID   *string `json:"id"`
	Name *string `json:"name,omitempty"`
}

// MemberRef 是结构化成员引用（mentions，草案 §4.2 A3；账号系统 v0.3 §5）。
// Name 是**发送时昵称快照**（可选）：历史 @ 显示发送时昵称，成员列表的 displayName 才是读取时当前昵称。
type MemberRef struct {
	Kind string  `json:"kind"`
	ID   string  `json:"id"`
	Name *string `json:"name,omitempty"`
}

// MessageAttachment 是消息附件快照（草案 §9.2；元信息由服务端回填）。
type MessageAttachment struct {
	Kind       string `json:"kind"`
	ID         string `json:"id"`
	Name       string `json:"name"`
	Size       int64  `json:"size"`
	Mime       string `json:"mime"`
	DurationMs *int64 `json:"durationMs,omitempty"`
}

// AttachmentRef 是发送请求里的附件引用（客户端只提交 kind+id，草案 §9.2）。
type AttachmentRef struct {
	Kind       string `json:"kind"`
	ID         string `json:"id"`
	DurationMs *int64 `json:"durationMs,omitempty"`
}

// ReplyTo 是被引用消息指针（草案 §4.2；只存 messageId+seq，不存引文快照）。
type ReplyTo struct {
	MessageID string `json:"messageId"`
	Seq       int64  `json:"seq"`
}

// Message 是消息 DTO（草案 §4.2）。
type Message struct {
	MessageID      string              `json:"messageId"`
	ConversationID string              `json:"conversationId"`
	Seq            int64               `json:"seq"`
	Sender         Sender              `json:"sender"`
	Text           string              `json:"text"`
	At             int64               `json:"at"`
	Attachments    []MessageAttachment `json:"attachments"`
	Mentions       []MemberRef         `json:"mentions"`
	ReplyTo        *ReplyTo            `json:"replyTo,omitempty"`
}

// ConversationMember 是会话成员 DTO（草案 §4.1）；displayName/avatar 为读取时快照。
type ConversationMember struct {
	Kind        string `json:"kind"`
	ID          string `json:"id"`
	Role        string `json:"role"`
	DisplayName string `json:"displayName"`
	Avatar      string `json:"avatar"`
	JoinedAt    int64  `json:"joinedAt"`
}

// LastMessagePreview 是会话列表/详情里的最新消息摘要（草案 §4.7）。
type LastMessagePreview struct {
	MessageID       string `json:"messageId"`
	Seq             int64  `json:"seq"`
	Sender          Sender `json:"sender"`
	At              int64  `json:"at"`
	Preview         string `json:"preview"`
	AttachmentCount int    `json:"attachmentCount"`
}

// GroupSettings 是群会话唯一设置 DTO（group-chat-contract v1 §3）。
// 只有这三个字段才是协议形状；成员/owner 角色由 Conversation.members 推导，
// 不另加 memberCount/ownerAccountId 等平行字段。
type GroupSettings struct {
	UserInvitePolicy   string `json:"userInvitePolicy"`
	AgentInviteEnabled bool   `json:"agentInviteEnabled"`
	MaxMembers         int    `json:"maxMembers"`
}

// Conversation 是会话摘要/详情共用 DTO（草案 §4.1/§4.7；unread/readSeq 为「当前设备」口径）。
type Conversation struct {
	ConversationID string               `json:"conversationId"`
	Type           string               `json:"type"`
	Title          string               `json:"title"`
	Avatar         string               `json:"avatar"`
	Members        []ConversationMember `json:"members"`
	CreatedAt      int64                `json:"createdAt"`
	UpdatedAt      int64                `json:"updatedAt"`
	LastSeq        int64                `json:"lastSeq"`
	LastMessage    *LastMessagePreview  `json:"lastMessage"`
	Unread         int64                `json:"unread"`
	ReadSeq        int64                `json:"readSeq"`
	Settings       *GroupSettings       `json:"settings,omitempty"`
	// ReadOnly 是内部只读标记（不进协议 DTO）：dm_user 好友关系已删除/拉黑，或 dm_agent 的
	// agent 已软删时为 true，发送消息返回 403 conversation_read_only（草案 §1.5、A1）。
	ReadOnly bool `json:"-"`
}

// ConversationPage 是 GET /conversations 的分页结果；NextCursor 为 nil 时输出 null。
type ConversationPage struct {
	Conversations []Conversation `json:"conversations"`
	NextCursor    *string        `json:"nextCursor"`
}

// MessagePage 是 GET /conversations/{id}/messages 的响应（草案 §4.5）。
type MessagePage struct {
	ConversationID string    `json:"conversationId"`
	Messages       []Message `json:"messages"`
	HasMore        bool      `json:"hasMore"`
	HeadSeq        *int64    `json:"headSeq"`
	TailSeq        *int64    `json:"tailSeq"`
	LastSeq        int64     `json:"lastSeq"`
	// RetainedFromSeq 是服务端当前仍可提供的最小 seq（= messages_floor_seq+1；无清理时 1）。
	RetainedFromSeq int64 `json:"retainedFromSeq"`
}

// SendMessageResult 是发送响应（草案 §4.3）。
type SendMessageResult struct {
	Message   Message `json:"message"`
	Duplicate bool    `json:"duplicate"`
}

// ReadState 是已读回执响应（草案 §4.6）。
type ReadState struct {
	ConversationID string `json:"conversationId"`
	ReadSeq        int64  `json:"readSeq"`
	LastSeq        int64  `json:"lastSeq"`
	Unread         int64  `json:"unread"`
}

// TypingResult 是 typing 响应（草案 §4.7）。
type TypingResult struct {
	ExpiresAt int64 `json:"expiresAt"`
}

// CreateConversationInput 是 POST /conversations 的入参（body 由 api 解码）。
type CreateConversationInput struct {
	Type          string
	PeerAccountID string
	AgentID       string
}

// ListConversationsQuery 是 GET /conversations 的查询参数（limit 已由 api 解析并校验）。
type ListConversationsQuery struct {
	Cursor string
	Limit  int
}

// ListMessagesQuery 是 GET /conversations/{id}/messages 的查询参数；
// Cursor 与 BeforeSeq/AfterSeq 互斥（由本包校验，草案 §4.5/N2 #5）。
type ListMessagesQuery struct {
	Cursor    string
	BeforeSeq *int64
	AfterSeq  *int64
	Limit     int
}

// SendMessageInput 是 POST /conversations/{id}/messages 的入参（body 由 api 解码）。
// 正文/附件/提及/引用的上限与归属校验在 MessageService.Send 内完成。
type SendMessageInput struct {
	ClientMsgID string
	Text        string
	Attachments []AttachmentRef
	Mentions    []MemberRef
	ReplyTo     *ReplyTo
	AsAgentID   string
}

// ReadInput 是 POST /conversations/{id}/read 的入参。
type ReadInput struct {
	Seq int64
}

// TypingInput 是 POST /conversations/{id}/typing 的入参。
type TypingInput struct {
	State string
}
