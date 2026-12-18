// 本文件定义认证层向 SSE 层发出的吊销/轮换事件（S4 §2.5「先落库失效、再断连接」）。
//
// 边界约定：
//   - 认证层只判定「事实」并落库，然后发出 (维度, reason) 事件；真正的连接断开由 sse Hub 执行
//     （S4 §2.5、S3 §3.5）。本包不 import sse，避免依赖倒置；
//   - closed.reason 以草案 §5.5 的枚举为唯一取值，本文件的 EventKind 与之一一对应；
//   - 事件必须在数据库写事务提交之后发出，保证「先落库、再断链」的顺序（01 §13.2）。
package auth

// EventKind 是认证事件类型；取值与草案 §5.5 的 closed.reason 对齐。
type EventKind string

// 认证层会产生的事件类型（其余 reason 归 S3/05 域）。
const (
	// EventTokenReplaced 表示同 (deviceId, role) 再登录导致旧 token 被替换（closed.token_replaced）。
	EventTokenReplaced EventKind = "token_replaced"
	// EventTokenRotated 表示 /auth/token/rotate 导致旧 token 被替换（closed.token_rotated）。
	EventTokenRotated EventKind = "token_rotated"
	// EventTokenRevoked 是单 token 吊销的兜底事件（closed.token_revoked）。
	EventTokenRevoked EventKind = "token_revoked"
	// EventLogout 表示主动登出（closed.logout）。
	EventLogout EventKind = "logout"
	// EventDeviceRevoked 表示设备吊销：该设备全部连接应断开（closed.device_revoked）。
	EventDeviceRevoked EventKind = "device_revoked"
	// EventAccountDeleted 表示账号注销：该账号全部连接断开（closed.account_deleted）。
	EventAccountDeleted EventKind = "account_deleted"
	// EventAccountRecovered 表示找回成功、旧设备全部吊销（closed.account_recovered）。
	EventAccountRecovered EventKind = "account_recovered"
	// EventDeviceRequestCreated 表示有新设备 pending，app 设备应刷新列表（非 closed.reason）。
	EventDeviceRequestCreated EventKind = "device_request_created"
	// EventDeviceRequestResolved 表示 pending 进入终态，app 设备应刷新列表（非 closed.reason）。
	EventDeviceRequestResolved EventKind = "device_request_resolved"
	// EventStateChanged 表示账号结构 rev 变化，app+harness 连接应重拉 /sync（非 closed.reason）。
	// 用于设备吊销级联 detach 与删除已吊销设备后的刷新（不含断连语义）。
	EventStateChanged EventKind = "state_changed"
)

// Event 是一条认证事件：SSE Hub 按 DeviceID+Role 或 TokenID 关闭受影响连接。
type Event struct {
	// Kind 是事件类型（对应 closed.reason）。
	Kind EventKind
	// AccountID 是账号维度。
	AccountID string
	// DeviceID 是设备维度（token 类事件与设备吊销都带）。
	DeviceID string
	// Role 是 token 角色（token 类事件带；设备吊销时为空，表示该设备全部角色）。
	Role Role
	// TokenID 对 logout 是**被吊销**的当前 token；对 token_replaced/token_rotated 是**新签发**的 token
	// （Hub 应按 DeviceID+Role 关闭该角色下除新 token 外的连接）；0 表示按设备断连。
	TokenID int64
	// DeviceRequest 是 pending 创建/终态的 SSE 负载（仅 device_request_* 事件使用）。
	DeviceRequest *DeviceRequestStatusResult
	// Rev 是结构 rev 新值（仅 EventStateChanged 使用），由 SSE 层广播 state{rev_changed}。
	Rev int64
}

// EmitFunc 是事件回调：由集成层（main/sse）注入；nil 表示不接 SSE（P1 单测/纯认证场景）。
type EmitFunc func(Event)

// emitEvent 在事务提交后发出事件；未注入回调时为空操作。
func (s *Service) emitEvent(event Event) {
	if s.emit == nil {
		return
	}
	s.emit(event)
}
