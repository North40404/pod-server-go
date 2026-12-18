// 本文件是「事件 → SSE 帧」的唯一装配点：auth 的吊销/轮换事件与 domain 的领域事件在这里转成
// sse.Hub 的广播/断连调用（auth、domain 都不 import sse，保持依赖方向 S1 §6.1）。
//
// 顺序契约：事件都表示「已提交的事实」——auth 在事务提交后发事件、domain 在 Repo 返回后回调，
// 因此这里只做扇出，不回查数据库、不改状态。
package main

import (
	"encoding/json"
	"log/slog"
	"strconv"

	"pod-server-go/internal/access"
	"pod-server-go/internal/auth"
	"pod-server-go/internal/domain"
	"pod-server-go/internal/sse"
)

// newAuthEventEmitter 把认证事件映射为 Hub 断连（closed.reason 取草案 §5.5 枚举）。
//
// token_replaced / token_rotated：按 (deviceId, role) 关旧连接。事件携带的 TokenID 是**新签发**
// token，此时该 token 尚未用于建连（客户端还没拿到响应），因此关闭 device+role 全部连接即可。
func newAuthEventEmitter(hub *sse.Hub, logger *slog.Logger) auth.EmitFunc {
	return func(event auth.Event) {
		switch event.Kind {
		case auth.EventTokenReplaced, auth.EventTokenRotated:
			reason := sse.ClosedTokenReplaced
			if event.Kind == auth.EventTokenRotated {
				reason = sse.ClosedTokenRotated
			}
			hub.CloseBy(sse.ConnFilter{
				AccountID: event.AccountID,
				DeviceID:  event.DeviceID,
				Role:      sse.Role(event.Role),
			}, reason)
		case auth.EventTokenRevoked:
			hub.CloseBy(sse.ConnFilter{TokenID: strconv.FormatInt(event.TokenID, 10)}, sse.ClosedTokenRevoked)
		case auth.EventLogout:
			hub.CloseBy(sse.ConnFilter{TokenID: strconv.FormatInt(event.TokenID, 10)}, sse.ClosedLogout)
		case auth.EventDeviceRevoked:
			hub.CloseBy(sse.ConnFilter{AccountID: event.AccountID, DeviceID: event.DeviceID}, sse.ClosedDeviceRevoked)
		case auth.EventStateChanged:
			if event.Rev <= 0 {
				return
			}
			if _, err := hub.PublishState([]string{event.AccountID}, event.Rev, sse.StateRevChanged); err != nil {
				logger.Warn("SSE state 广播失败", "frame", "state", "err", err)
			}
		case auth.EventAccountDeleted:
			hub.CloseBy(sse.ConnFilter{AccountID: event.AccountID}, sse.ClosedAccountDeleted)
		case auth.EventAccountRecovered:
			hub.CloseBy(sse.ConnFilter{AccountID: event.AccountID}, sse.ClosedAccountRecovered)
		case auth.EventDeviceRequestCreated, auth.EventDeviceRequestResolved:
			if event.DeviceRequest == nil {
				logger.Warn("device_request 事件缺少负载，忽略", "kind", string(event.Kind))
				return
			}
			eventName := "created"
			if event.Kind == auth.EventDeviceRequestResolved {
				eventName = "resolved"
			}
			payload := event.DeviceRequest
			frame, err := sse.NewDeviceRequestFrame(eventName, payload.RequestID, string(payload.State),
				payload.DeviceID, payload.NewDevicePubkey, payload.Fingerprint,
				payload.Roles, payload.ExpiresAt, 0)
			if err != nil {
				logger.Warn("device_request SSE 帧构造失败", "err", err)
				return
			}
			if _, err := hub.PublishDeviceRequest([]string{event.AccountID}, frame); err != nil {
				logger.Warn("device_request SSE 广播失败", "err", err)
			}
		default:
			logger.Warn("未知认证事件，忽略", "kind", string(event.Kind))
		}
	}
}

// newAccessRuntime 把接入域（harness/agent）的通知端口适配为 sse.Hub 调用
// （internal/access 不 import sse，保持依赖方向 S1 §6.1）。
func newAccessRuntime(hub *sse.Hub, logger *slog.Logger) access.Runtime {
	return &accessRuntime{hub: hub, logger: logger}
}

// accessRuntime 是 access.Runtime 的 SSE 实现。
type accessRuntime struct {
	hub    *sse.Hub
	logger *slog.Logger
}

// HarnessOnline 实现 access.Runtime：是否存在活 harness SSE。
func (r *accessRuntime) HarnessOnline(harnessID string) bool {
	return r.hub.HasLiveHarnessConn(harnessID)
}

// HarnessAgentsChanged 实现 access.Runtime：attach/detach 后重建 harness 订阅集。
func (r *accessRuntime) HarnessAgentsChanged(harnessID string, agentIDs []string, _ []string) {
	updated := r.hub.UpdateHarnessAgents(harnessID, agentIDs)
	r.logger.Debug("sse.harness_agents_updated", "harness_id", harnessID,
		"agents", len(agentIDs), "conns", updated)
}

// HarnessDeleted 实现 access.Runtime：删除 harness 后向其连接推 closed{harness_deleted}。
func (r *accessRuntime) HarnessDeleted(harnessID string) {
	r.hub.CloseBy(sse.ConnFilter{HarnessID: harnessID, Role: sse.RoleHarness}, sse.ClosedHarnessDeleted)
}

// StateChanged 实现 access.Runtime：结构变化推 state{rev_changed}（app+harness 连接）。
func (r *accessRuntime) StateChanged(accountIDs []string, rev int64) {
	if _, err := r.hub.PublishState(accountIDs, rev, sse.StateRevChanged); err != nil {
		r.logger.Warn("SSE state 广播失败", "frame", "state", "err", err)
	}
}

// AppStateChanged 实现 access.Runtime：只向 app 连接推 state{rev_changed}（删除 agent 用，
// 不通知 harness：不调用 UpdateHarnessAgents、不下发 state）。
func (r *accessRuntime) AppStateChanged(accountIDs []string, rev int64) {
	if _, err := r.hub.PublishAppState(accountIDs, rev, sse.StateRevChanged); err != nil {
		r.logger.Warn("SSE state(app) 广播失败", "frame", "state", "err", err)
	}
}

// newDomainEmitter 把会话/消息领域事件映射为 SSE 广播（目标集合由 domain 计算，Hub 不查 ACL）。
func newDomainEmitter(hub *sse.Hub, logger *slog.Logger) domain.EventHandler {
	return func(event domain.Event) {
		switch event.Kind {
		case domain.EventMessageCommitted:
			publishDomainMessage(hub, logger, event)
		case domain.EventReadReceipt:
			if event.Read == nil {
				return
			}
			_, err := hub.PublishRead(sse.ReadRouting{
				AccountID:      event.Read.AccountID,
				ConversationID: event.ConversationID,
				ReadSeq:        event.Read.ReadSeq,
				DeviceID:       event.Read.DeviceID,
				At:             event.Read.At,
			})
			logPublishError(logger, "read", err)
		case domain.EventTyping:
			if event.Typing == nil {
				return
			}
			_, err := hub.PublishTyping(sse.TypingRouting{
				ConversationID:  event.ConversationID,
				Member:          sse.MemberRef{Kind: event.Typing.Member.Kind, ID: event.Typing.Member.ID},
				State:           sse.TypingState(event.Typing.State),
				ExpiresAt:       event.Typing.ExpiresAt,
				AccountIDs:      event.Targets.AccountIDs,
				ExcludeDeviceID: event.Targets.OriginDeviceID,
			})
			logPublishError(logger, "typing", err)
		case domain.EventStateChanged:
			_, err := hub.PublishState(event.Targets.AccountIDs, event.Rev, sse.StateRevChanged)
			logPublishError(logger, "state", err)
		default:
			logger.Debug("未知领域事件，忽略", "kind", string(event.Kind))
		}
	}
}

// publishDomainMessage 把已提交消息序列化为 message 帧并广播。
func publishDomainMessage(hub *sse.Hub, logger *slog.Logger, event domain.Event) {
	if event.Message == nil {
		return
	}
	payload, err := json.Marshal(event.Message)
	if err != nil {
		logger.Error("序列化消息帧失败", "conversation_id", event.ConversationID, "err", err)
		return
	}
	agentIDs := make([]string, 0, len(event.Targets.Agents))
	for _, binding := range event.Targets.Agents {
		if binding.AgentID != "" {
			agentIDs = append(agentIDs, binding.AgentID)
		}
	}
	senderID := ""
	if event.Message.Sender.ID != nil {
		senderID = *event.Message.Sender.ID
	}
	_, publishErr := hub.PublishMessage(sse.MessageRouting{
		ConversationID:   event.ConversationID,
		Seq:              event.Message.Seq,
		Sender:           sse.SenderRef{Kind: event.Message.Sender.Kind, ID: senderID},
		AccountIDs:       event.Targets.AccountIDs,
		AgentIDs:         agentIDs,
		ExcludeDeviceID:  event.Targets.OriginDeviceID,
		ExcludeHarnessID: event.Targets.SenderHarnessID,
	}, payload)
	logPublishError(logger, "message", publishErr)
}

// logPublishError 只对真实错误记日志（无目标连接不是错误）。
func logPublishError(logger *slog.Logger, kind string, err error) {
	if err != nil {
		logger.Warn("SSE 广播失败", "frame", kind, "err", err)
	}
}
