// 本文件是 SSE 帧编码的唯一实现（草案 §5.1/§5.2/§5.3）：
// 7 类帧（hello/message/read/typing/state/closed/friend）的 JSON 形状与 data-only 线格式。
//
// 线格式（草案 §5.1 冻结）：只有 `data: <单行 JSON>\n\n`；禁止 `event:`/`id:`/`retry:` 行，
// 不依赖 Last-Event-ID；帧类型只在 JSON 的 kind 字段。心跳是注释行 `: keep-alive\n\n`（约定 §1）。
package sse

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
)

const (
	// ProtocolVersion 是 hello.protocol 的唯一取值，必须与 /info.protocol 一致（草案 §5.2）。
	ProtocolVersion = 4
	// MaxFrameBytes 是单帧字节上限（S3 §4.4）；正常帧远小于此，超限拒绝投递（消息可补拉）。
	MaxFrameBytes = 256 << 10
	// KeepAliveLine 是 SSE 心跳注释行（约定 §1：每 15s 一行）。
	KeepAliveLine = ": keep-alive\n\n"
	// replayMaxWire 是 hello.replayMax 的协议冻结值（草案 §5.6），与 replay.go 的 ReplayMax 同源。
	replayMaxWire = 500
)

// Kind 是帧类型判别字段（JSON 的 kind）。
type Kind string

// 帧类型全集（草案 §5.2，7 类）。
const (
	KindHello         Kind = "hello"
	KindMessage       Kind = "message"
	KindRead          Kind = "read"
	KindTyping        Kind = "typing"
	KindState         Kind = "state"
	KindClosed        Kind = "closed"
	KindFriend        Kind = "friend"
	KindDeviceRequest Kind = "device_request"
)

// FrameClass 是帧的可丢级别（S3 §3.3）：typing 可丢（E 类），其余不可丢（L 类）。
type FrameClass int

const (
	// ClassReliable 是不可丢帧（L 类）：message/read/state/closed/friend（hello 走握手直写）。
	ClassReliable FrameClass = iota
	// ClassEphemeral 是可丢帧（E 类）：仅 typing；水位超限时优先丢弃。
	ClassEphemeral
)

// frameClass 返回帧类型的可丢级别。
func frameClass(kind Kind) FrameClass {
	if kind == KindTyping {
		return ClassEphemeral
	}
	return ClassReliable
}

// Frame 是所有下行帧的最小接口：FrameKind 决定 JSON 的 kind 字段与投递级别。
type Frame interface {
	FrameKind() Kind
}

// AgentRef 是 hello.agents[] 的元素（草案 §5.2）。
type AgentRef struct {
	AgentID string `json:"agentId"`
}

// MemberRef 是 typing.member（协议 §4.2 的成员引用子集）。
type MemberRef struct {
	Kind string `json:"kind"`
	ID   string `json:"id"`
}

// SenderRef 是路由用的发送者投影（消息 DTO 的 sender 由 domain 序列化，sse 只看 kind/id 做过滤）。
type SenderRef struct {
	Kind string
	ID   string
}

// HelloFrame 是建连首帧（草案 §5.2）：app 连接不含 harness 扩展字段；harness 连接必须带
// harnessId/agents/heartbeatIntervalSec/offlineAfterSec。Agents 用指针区分「app 不输出」与
// 「harness 输出空数组」。
type HelloFrame struct {
	Kind                 string      `json:"kind"`
	Protocol             int         `json:"protocol"`
	Role                 string      `json:"role"`
	AccountID            string      `json:"accountId"`
	DeviceID             string      `json:"deviceId"`
	Rev                  int64       `json:"rev"`
	ServerTime           int64       `json:"serverTime"`
	Replaying            bool        `json:"replaying"`
	ReplayMax            int         `json:"replayMax"`
	HarnessID            string      `json:"harnessId,omitempty"`
	Agents               *[]AgentRef `json:"agents,omitempty"`
	HeartbeatIntervalSec int         `json:"heartbeatIntervalSec,omitempty"`
	OfflineAfterSec      int         `json:"offlineAfterSec,omitempty"`
}

// FrameKind 实现 Frame。
func (HelloFrame) FrameKind() Kind { return KindHello }

// NewAppHello 构造 app 连接的 hello 首帧（不含 harness 扩展字段）。
func NewAppHello(principal Principal, rev, serverTime int64, replaying bool) HelloFrame {
	return HelloFrame{
		Kind:       string(KindHello),
		Protocol:   ProtocolVersion,
		Role:       string(RoleApp),
		AccountID:  principal.AccountID,
		DeviceID:   principal.DeviceID,
		Rev:        rev,
		ServerTime: serverTime,
		Replaying:  replaying,
		ReplayMax:  replayMaxWire,
	}
}

// NewHarnessHello 构造 harness 连接的 hello 首帧（草案 §5.2 harness 扩展字段）。
// agents 只列当前 attached 的 agent；顺序不保证（客户端按集合处理）。
func NewHarnessHello(principal Principal, rev, serverTime int64, replaying bool,
	heartbeatIntervalSec, offlineAfterSec int) HelloFrame {
	agents := make([]AgentRef, 0, len(principal.Agents))
	for _, agentID := range principal.Agents {
		if agentID == "" {
			continue
		}
		agents = append(agents, AgentRef{AgentID: agentID})
	}
	return HelloFrame{
		Kind:                 string(KindHello),
		Protocol:             ProtocolVersion,
		Role:                 string(RoleHarness),
		AccountID:            principal.AccountID,
		DeviceID:             principal.DeviceID,
		Rev:                  rev,
		ServerTime:           serverTime,
		Replaying:            replaying,
		ReplayMax:            replayMaxWire,
		HarnessID:            principal.HarnessID,
		Agents:               &agents,
		HeartbeatIntervalSec: heartbeatIntervalSec,
		OfflineAfterSec:      offlineAfterSec,
	}
}

// Validate 拒绝零值/手写错误的 hello 帧（构造函数已保证合法）。
func (f HelloFrame) Validate() error {
	if f.Kind != string(KindHello) {
		return fmt.Errorf("sse: hello 帧 kind 非法: %q", f.Kind)
	}
	if f.Protocol != ProtocolVersion {
		return fmt.Errorf("sse: hello.protocol=%d，必须为 %d", f.Protocol, ProtocolVersion)
	}
	if Role(f.Role) != RoleApp && Role(f.Role) != RoleHarness {
		return fmt.Errorf("sse: hello.role 非法: %q", f.Role)
	}
	if f.AccountID == "" || f.DeviceID == "" {
		return fmt.Errorf("sse: hello 缺少 accountId/deviceId")
	}
	if f.ReplayMax <= 0 {
		return fmt.Errorf("sse: hello.replayMax 必须为正整数")
	}
	if Role(f.Role) == RoleHarness {
		if f.HarnessID == "" || f.Agents == nil || f.HeartbeatIntervalSec <= 0 || f.OfflineAfterSec <= 0 {
			return fmt.Errorf("sse: harness hello 缺少 harnessId/agents/heartbeatIntervalSec/offlineAfterSec")
		}
	} else if f.HarnessID != "" || f.Agents != nil || f.HeartbeatIntervalSec != 0 || f.OfflineAfterSec != 0 {
		return fmt.Errorf("sse: app hello 不得包含 harness 扩展字段")
	}
	return nil
}

// MessageFrame 是新消息/补发消息帧（草案 §5.2）：负载是完整 Message DTO，由 domain 序列化后
// 以 json.RawMessage 传入，sse 不在本包重复定义消息结构（避免与 domain DTO 漂移）。
type MessageFrame struct {
	Kind           string          `json:"kind"`
	ConversationID string          `json:"conversationId"`
	Message        json.RawMessage `json:"message"`
}

// FrameKind 实现 Frame。
func (MessageFrame) FrameKind() Kind { return KindMessage }

// NewMessageFrame 校验并压缩消息负载；message 必须是 JSON 对象（Message DTO）。
func NewMessageFrame(conversationID string, message json.RawMessage) (MessageFrame, error) {
	if conversationID == "" {
		return MessageFrame{}, fmt.Errorf("sse: message 帧缺少 conversationId")
	}
	if len(message) == 0 {
		return MessageFrame{}, fmt.Errorf("sse: message 帧负载为空（%s）", conversationID)
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, message); err != nil {
		return MessageFrame{}, fmt.Errorf("sse: message 帧负载不是合法 JSON: %w", err)
	}
	payload := compact.Bytes()
	if len(payload) == 0 || payload[0] != '{' {
		return MessageFrame{}, fmt.Errorf("sse: message 帧负载必须是 JSON 对象")
	}
	return MessageFrame{Kind: string(KindMessage), ConversationID: conversationID,
		Message: json.RawMessage(payload)}, nil
}

// Validate 拒绝零值/手写错误的 message 帧。
func (f MessageFrame) Validate() error {
	if f.Kind != string(KindMessage) || f.ConversationID == "" || len(f.Message) == 0 {
		return fmt.Errorf("sse: message 帧字段不完整")
	}
	return nil
}

// ReadFrame 是同账号其它设备已读广播帧（草案 §5.2）。
type ReadFrame struct {
	Kind           string `json:"kind"`
	ConversationID string `json:"conversationId"`
	ReadSeq        int64  `json:"readSeq"`
	DeviceID       string `json:"deviceId"`
	At             int64  `json:"at"`
}

// FrameKind 实现 Frame。
func (ReadFrame) FrameKind() Kind { return KindRead }

// NewReadFrame 构造 read 帧。
func NewReadFrame(conversationID string, readSeq int64, deviceID string, at int64) ReadFrame {
	return ReadFrame{Kind: string(KindRead), ConversationID: conversationID,
		ReadSeq: readSeq, DeviceID: deviceID, At: at}
}

// Validate 校验 read 帧。
func (f ReadFrame) Validate() error {
	if f.Kind != string(KindRead) || f.ConversationID == "" || f.DeviceID == "" || f.ReadSeq < 0 {
		return fmt.Errorf("sse: read 帧字段非法")
	}
	return nil
}

// TypingState 是 typing 帧的 state 取值（草案 §4.7）。
type TypingState string

// typing 状态枚举。
const (
	TypingStart TypingState = "start"
	TypingStop  TypingState = "stop"
)

// TypingFrame 是输入中提示帧（草案 §5.2）：只投同会话其它 app 连接，不下发 harness。
type TypingFrame struct {
	Kind           string    `json:"kind"`
	ConversationID string    `json:"conversationId"`
	Member         MemberRef `json:"member"`
	State          string    `json:"state"`
	ExpiresAt      int64     `json:"expiresAt"`
}

// FrameKind 实现 Frame。
func (TypingFrame) FrameKind() Kind { return KindTyping }

// NewTypingFrame 构造 typing 帧。
func NewTypingFrame(conversationID string, member MemberRef, state TypingState, expiresAt int64) (TypingFrame, error) {
	if conversationID == "" {
		return TypingFrame{}, fmt.Errorf("sse: typing 帧缺少 conversationId")
	}
	if state != TypingStart && state != TypingStop {
		return TypingFrame{}, fmt.Errorf("sse: typing.state 非法: %q", string(state))
	}
	if (member.Kind != "account" && member.Kind != "agent") || member.ID == "" {
		return TypingFrame{}, fmt.Errorf("sse: typing.member 非法")
	}
	return TypingFrame{Kind: string(KindTyping), ConversationID: conversationID,
		Member: member, State: string(state), ExpiresAt: expiresAt}, nil
}

// Validate 校验 typing 帧。
func (f TypingFrame) Validate() error {
	if f.Kind != string(KindTyping) || f.ConversationID == "" ||
		(f.State != string(TypingStart) && f.State != string(TypingStop)) ||
		(f.Member.Kind != "account" && f.Member.Kind != "agent") || f.Member.ID == "" {
		return fmt.Errorf("sse: typing 帧字段非法")
	}
	return nil
}

// StateReason 是 state 帧的 reason 取值（草案 §5.2/§6）。
type StateReason string

// state.reason 枚举（§5.2 冻结两项）。
const (
	StateRevChanged     StateReason = "rev_changed"
	StateReplayComplete StateReason = "replay_complete"
)

// StateFrame 是结构变化通知/补发结束边界帧（草案 §5.2）。
type StateFrame struct {
	Kind   string      `json:"kind"`
	Rev    int64       `json:"rev"`
	Reason StateReason `json:"reason"`
}

// FrameKind 实现 Frame。
func (StateFrame) FrameKind() Kind { return KindState }

// NewStateFrame 构造 state 帧。
func NewStateFrame(rev int64, reason StateReason) (StateFrame, error) {
	if reason != StateRevChanged && reason != StateReplayComplete {
		return StateFrame{}, fmt.Errorf("sse: state.reason 非法: %q", string(reason))
	}
	return StateFrame{Kind: string(KindState), Rev: rev, Reason: reason}, nil
}

// Validate 校验 state 帧。
func (f StateFrame) Validate() error {
	if f.Kind != string(KindState) || (f.Reason != StateRevChanged && f.Reason != StateReplayComplete) {
		return fmt.Errorf("sse: state 帧字段非法")
	}
	return nil
}

// ClosedReason 是 closed.reason 的统一枚举（草案 §5.5，13 项，不得输出枚举外值）。
type ClosedReason string

// closed.reason 全量枚举（草案 §5.5/A9 冻结，13 项）。
const (
	ClosedBanned           ClosedReason = "banned"
	ClosedAccountDeleted   ClosedReason = "account_deleted"
	ClosedDeviceRevoked    ClosedReason = "device_revoked"
	ClosedTokenRevoked     ClosedReason = "token_revoked"
	ClosedTokenRotated     ClosedReason = "token_rotated"
	ClosedTokenReplaced    ClosedReason = "token_replaced"
	ClosedPasswordChanged  ClosedReason = "password_changed"
	ClosedAccountRecovered ClosedReason = "account_recovered"
	ClosedLogout           ClosedReason = "logout"
	ClosedSlowConsumer     ClosedReason = "slow_consumer"
	ClosedConnectionLimit  ClosedReason = "connection_limit"
	ClosedServerShutdown   ClosedReason = "server_shutdown"
	ClosedHarnessDeleted   ClosedReason = "harness_deleted"
)

// closedReasons 是 §5.5 枚举集合，用于 Valid 判定。
var closedReasons = map[ClosedReason]struct{}{
	ClosedBanned: {}, ClosedAccountDeleted: {}, ClosedDeviceRevoked: {}, ClosedTokenRevoked: {},
	ClosedTokenRotated: {}, ClosedTokenReplaced: {}, ClosedPasswordChanged: {}, ClosedAccountRecovered: {},
	ClosedLogout: {}, ClosedSlowConsumer: {}, ClosedConnectionLimit: {}, ClosedServerShutdown: {},
	ClosedHarnessDeleted: {},
}

// Valid 判断 reason 是否属于 §5.5 的 13 项枚举。
func (r ClosedReason) Valid() bool {
	_, ok := closedReasons[r]
	return ok
}

// ClosedFrame 是服务端主动断开帧（草案 §5.5）：推完即 end()，流终止。
type ClosedFrame struct {
	Kind         string       `json:"kind"`
	Reason       ClosedReason `json:"reason"`
	RetryAfterMs *int64       `json:"retryAfterMs,omitempty"`
}

// FrameKind 实现 Frame。
func (ClosedFrame) FrameKind() Kind { return KindClosed }

// NewClosedFrame 校验并构造 closed 帧；retryAfterMs 只允许出现在 details 之外的本帧可选字段。
func NewClosedFrame(reason ClosedReason, retryAfterMs *int64) (ClosedFrame, error) {
	if !reason.Valid() {
		return ClosedFrame{}, fmt.Errorf("sse: closed.reason 不在 §5.5 枚举内: %q", string(reason))
	}
	return ClosedFrame{Kind: string(KindClosed), Reason: reason, RetryAfterMs: retryAfterMs}, nil
}

// Validate 校验 closed 帧。
func (f ClosedFrame) Validate() error {
	if f.Kind != string(KindClosed) || !f.Reason.Valid() {
		return fmt.Errorf("sse: closed 帧字段非法")
	}
	return nil
}

// friendSubs 是 friend.sub 的 8 项枚举（草案 §5.3）。
var friendSubs = map[string]struct{}{
	"request": {}, "accepted": {}, "rejected": {}, "cancelled": {},
	"removed": {}, "blocked": {}, "unblocked": {}, "privacy": {},
}

// FriendFrame 是社交事件帧（草案 §5.3，R2 预留）：固定 kind/sub/at，其余负载字段由调用方给出
// （request/friend/privacy/accountId 等），因此用 Fields 承载并自定义 MarshalJSON 平铺。
type FriendFrame struct {
	Sub    string
	At     int64
	Fields map[string]json.RawMessage
}

// FrameKind 实现 Frame。
func (FriendFrame) FrameKind() Kind { return KindFriend }

// NewFriendFrame 校验 sub 枚举并预编码附加字段；附加字段不得覆盖 kind/sub/at。
func NewFriendFrame(sub string, at int64, fields map[string]any) (FriendFrame, error) {
	if _, ok := friendSubs[sub]; !ok {
		return FriendFrame{}, fmt.Errorf("sse: friend.sub 非法: %q", sub)
	}
	rawFields := make(map[string]json.RawMessage, len(fields))
	for name, value := range fields {
		switch name {
		case "kind", "sub", "at":
			return FriendFrame{}, fmt.Errorf("sse: friend 帧附加字段不得覆盖 %q", name)
		}
		encoded, err := json.Marshal(value)
		if err != nil {
			return FriendFrame{}, fmt.Errorf("sse: friend.%s 字段编码失败: %w", name, err)
		}
		rawFields[name] = json.RawMessage(encoded)
	}
	return FriendFrame{Sub: sub, At: at, Fields: rawFields}, nil
}

// Validate 校验 friend 帧。
func (f FriendFrame) Validate() error {
	if _, ok := friendSubs[f.Sub]; !ok {
		return fmt.Errorf("sse: friend.sub 非法: %q", f.Sub)
	}
	if f.At < 0 {
		return fmt.Errorf("sse: friend.at 不能为负")
	}
	for name := range f.Fields {
		switch name {
		case "kind", "sub", "at":
			return fmt.Errorf("sse: friend 帧附加字段不得覆盖 %q", name)
		}
	}
	return nil
}

// MarshalJSON 把 kind/sub/at 与附加字段平铺为单个 JSON 对象。
func (f FriendFrame) MarshalJSON() ([]byte, error) {
	object := make(map[string]json.RawMessage, len(f.Fields)+3)
	for name, value := range f.Fields {
		object[name] = value
	}
	sub, err := json.Marshal(f.Sub)
	if err != nil {
		return nil, err
	}
	object["kind"] = json.RawMessage(`"friend"`)
	object["sub"] = json.RawMessage(sub)
	object["at"] = json.RawMessage(strconv.FormatInt(f.At, 10))
	return json.Marshal(object)
}

// DeviceRequestFrame 是新设备 pending 的 SSE 通知（kind=device_request）。
// event 取 created/resolved；app 连接据此刷新 pending 列表或更新弹窗。
type DeviceRequestFrame struct {
	Kind            string   `json:"kind"`
	Event           string   `json:"event"`
	RequestID       string   `json:"requestId"`
	State           string   `json:"state"`
	DeviceID        string   `json:"deviceId"`
	NewDevicePubkey string   `json:"newDevicePubkey"`
	Fingerprint     string   `json:"fingerprint"`
	Roles           []string `json:"roles"`
	ExpiresAt       int64    `json:"expiresAt"`
	ServerTime      int64    `json:"serverTime"`
}

// FrameKind 实现 Frame。
func (DeviceRequestFrame) FrameKind() Kind { return KindDeviceRequest }

// NewDeviceRequestFrame 构造 pending SSE 帧。
func NewDeviceRequestFrame(event, requestID, state, deviceID, pubkey, fingerprint string,
	roles []string, expiresAt, serverTime int64) (DeviceRequestFrame, error) {
	if event != "created" && event != "resolved" {
		return DeviceRequestFrame{}, fmt.Errorf("sse: device_request.event 非法: %q", event)
	}
	if requestID == "" || state == "" || deviceID == "" || pubkey == "" || fingerprint == "" {
		return DeviceRequestFrame{}, fmt.Errorf("sse: device_request 缺少必填字段")
	}
	return DeviceRequestFrame{
		Kind: string(KindDeviceRequest), Event: event, RequestID: requestID,
		State: state, DeviceID: deviceID, NewDevicePubkey: pubkey,
		Fingerprint: fingerprint, Roles: roles,
		ExpiresAt: expiresAt, ServerTime: serverTime,
	}, nil
}

// validatable 是构造校验的可选接口：EncodeFrame 会对实现者再校验一次，避免手写零值直接编码。
type validatable interface {
	Validate() error
}

// MarshalFrame 返回帧的单行 JSON（不含 data: 前缀）；保证输出无换行（JSON 字符串内的转义除外）。
func MarshalFrame(frame Frame) ([]byte, error) {
	if frame == nil {
		return nil, fmt.Errorf("sse: frame 不能为 nil")
	}
	if validator, ok := frame.(validatable); ok {
		if err := validator.Validate(); err != nil {
			return nil, err
		}
	}
	payload, err := json.Marshal(frame)
	if err != nil {
		return nil, fmt.Errorf("sse: 编码 %s 帧: %w", frame.FrameKind(), err)
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, payload); err != nil {
		return nil, fmt.Errorf("sse: 压缩 %s 帧: %w", frame.FrameKind(), err)
	}
	return compact.Bytes(), nil
}

// EncodeFrame 把帧编码为线上字节：仅 `data: <单行 JSON>\n\n`（草案 §5.1；禁止 event/id/retry 行）。
func EncodeFrame(frame Frame) ([]byte, error) {
	payload, err := MarshalFrame(frame)
	if err != nil {
		return nil, err
	}
	encoded := make([]byte, 0, len(payload)+len("data: ")+2)
	encoded = append(encoded, "data: "...)
	encoded = append(encoded, payload...)
	encoded = append(encoded, '\n', '\n')
	return encoded, nil
}
