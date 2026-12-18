// 本文件是 sse.ReplaySource 的生产实现（GET /stream?since= 的补发读取）。
//
// 边界（S3 §10.1/§10.2）：sse 不查库，补发语义在这里用 domain 端口/store 只读查询完成：
//   - 可见性：app 必须是会话 account 成员；harness 必须存在「其承载且为会话成员」的 agent；
//     不可见/不存在统一返回 sse.ErrReplayIgnored（整项静默忽略，不泄漏存在性）；
//   - 返回 seq > AfterSeq 的最近 Limit 条（≤ReplayMax=500），按 seq 严格升序；
//   - 不做「本 harness 承载 agent 发出」的去自回声过滤（由 sse.Replay 统一执行，保证补发与实时同规则）。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"

	"pod-server-go/internal/domain"
	"pod-server-go/internal/sse"
	"pod-server-go/internal/store"
)

// replaySource 实现 sse.ReplaySource。
type replaySource struct {
	repo   *store.Repo
	logger *slog.Logger
}

// newReplaySource 构造补发数据源（repo 必须是已迁移库上的 domain 仓储实现）。
func newReplaySource(repo *store.Repo, logger *slog.Logger) sse.ReplaySource {
	return &replaySource{repo: repo, logger: logger}
}

// Replay 实现 sse.ReplaySource。
func (r *replaySource) Replay(ctx context.Context, request sse.ReplayRequest) ([]sse.ReplayMessage, error) {
	conversation, err := r.repo.GetConversation(ctx, request.ConversationID, request.AccountID, request.DeviceID)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return nil, sse.ErrReplayIgnored
		}
		return nil, err
	}
	visible, err := r.visible(ctx, request, conversation)
	if err != nil {
		return nil, err
	}
	if !visible {
		return nil, sse.ErrReplayIgnored
	}

	limit := request.Limit
	if limit <= 0 || limit > sse.ReplayMax {
		limit = sse.ReplayMax
	}
	// 只补最近 limit 条：窗口下界取 max(AfterSeq, lastSeq-limit)，保证返回的是最新一段。
	after := request.AfterSeq
	if window := conversation.LastSeq - int64(limit); window > after {
		after = window
	}
	page, err := r.repo.ListMessages(ctx, request.ConversationID, nil, &after, limit)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return nil, sse.ErrReplayIgnored
		}
		return nil, err
	}

	messages := make([]sse.ReplayMessage, 0, len(page.Messages))
	for _, message := range page.Messages {
		if message.Seq <= request.AfterSeq {
			continue
		}
		payload, marshalErr := json.Marshal(message)
		if marshalErr != nil {
			r.logger.Error("补发消息序列化失败", "conversation_id", request.ConversationID, "seq", message.Seq, "err", marshalErr)
			return nil, marshalErr
		}
		senderID := ""
		if message.Sender.ID != nil {
			senderID = *message.Sender.ID
		}
		messages = append(messages, sse.ReplayMessage{
			ConversationID: message.ConversationID,
			Seq:            message.Seq,
			SenderKind:     message.Sender.Kind,
			SenderID:       senderID,
			Payload:        payload,
		})
	}
	return messages, nil
}

// visible 判断连接身份是否可见该会话（app=account 成员；harness=其承载 agent 是会话成员）。
func (r *replaySource) visible(ctx context.Context, request sse.ReplayRequest, conversation domain.Conversation) (bool, error) {
	if request.Role != sse.RoleHarness {
		for _, member := range conversation.Members {
			if member.Kind == domain.KindAccount && member.ID == request.AccountID {
				return true, nil
			}
		}
		return false, nil
	}
	bindings, err := r.repo.ListAgentBindings(ctx, request.ConversationID)
	if err != nil {
		return false, err
	}
	for _, binding := range bindings {
		if binding.HarnessID == request.HarnessID {
			return true, nil
		}
	}
	return false, nil
}
