package domain

// 本文件定义领域事件契约（P1-B2 占位）：用例在**事务提交之后**同步调用 EventHandler，
// SSE 集成任务（P1-B2G4）据此构造帧并扇出（S3 §2.1/§4.3/§14.3）。
//
// 约定：
//   - 事件只描述「已提交的事实」，订阅方不得回写数据库；同一会话内 message 事件的顺序即
//     seq 提交顺序（调用方按 publishMu 串行化后调用即可保证）。
//   - 扇出目标由 domain 计算后放在 Targets 里（Hub 不判 ACL、不查 SQL）：账号成员 → app 连接；
//     agent 成员 → 承载 harness 连接；发送方 harness 由 SenderHarnessID 标出，SSE 侧负责去自身回显（A7）。
//   - read/typing 不下发 harness，SSE 侧按 Kind 过滤；本包只给「相关账号」集合。

// EventKind 是领域事件类型（与 SSE 帧 kind 对齐，草案 §5.2）。
type EventKind string

// 事件类型。
const (
	// EventMessageCommitted 表示新消息已提交（对应 message 帧；补发由 SSE 自行查库）。
	EventMessageCommitted EventKind = "message"
	// EventReadReceipt 表示某设备已读游标前进（对应 read 帧；仅同账号其它 app 连接）。
	EventReadReceipt EventKind = "read"
	// EventTyping 表示输入状态变化（对应 typing 帧；同会话其它 app 连接）。
	EventTyping EventKind = "typing"
	// EventStateChanged 表示结构变化（对应 state{rev_changed}；受影响账号 app+harness 连接）。
	EventStateChanged EventKind = "state"
)

// EventHandler 是事件回调占位；nil 表示不订阅（用例内部 nil 安全）。
type EventHandler func(Event)

// EventTargets 是事件扇出目标集合（由 domain 计算；Hub 不查库）。
type EventTargets struct {
	// AccountIDs 是应接收该事件的账号集合（app 连接按账号路由；含发送者账号的多设备）。
	AccountIDs []string
	// Agents 是会话内 agent 成员 → 承载 harness 映射（message 事件用；去自身回显由 SSE 负责）。
	Agents []AgentBinding
	// SenderAccountID 是消息发送者账号（app=本人；harness=harness 所属账号）。
	SenderAccountID string
	// SenderHarnessID 是 harness 发送方的 harnessId（A7：不向发送方 harness 的任何连接回显）。
	SenderHarnessID string
	// OriginDeviceID 是发起请求的设备（app 发送时 SSE 可跳过同设备/发起连接）。
	OriginDeviceID string
}

// ReadReceipt 是已读回执事件负载（草案 §4.6/§5.2 read 帧）。
type ReadReceipt struct {
	AccountID string
	DeviceID  string
	ReadSeq   int64
	At        int64
}

// TypingState 是输入状态事件负载（草案 §4.7/§5.2 typing 帧）。
type TypingState struct {
	Member    MemberRef
	State     string
	ExpiresAt int64
}

// Event 是统一事件载体：Kind 决定哪些字段有效，避免 Event 接口/类型断言的分裂。
type Event struct {
	Kind           EventKind
	ConversationID string
	Message        *Message     // EventMessageCommitted
	Read           *ReadReceipt // EventReadReceipt
	Typing         *TypingState // EventTyping
	Rev            int64        // EventStateChanged（全局 rev）
	Reason         string       // EventStateChanged：rev_changed
	At             int64
	Targets        EventTargets
}

// emit 安全调用事件回调。
func (h EventHandler) emit(event Event) {
	if h == nil {
		return
	}
	h(event)
}
