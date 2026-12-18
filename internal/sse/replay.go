// 本文件实现重连补发（草案 §5.6、S3 §10）：since 解析、每会话补发上限、先补发后实时的
// 水位去重，以及补发与实时一致的 harness 去自回声过滤。
//
// 边界（S3 §2.1/§10.2）：补发消息的读取由注入的 ReplaySource 完成（store/domain 实现），
// sse 不查库、不判 ACL；本包只负责顺序、上限、去重与写流。
package sse

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

const (
	// MaxSinceItems 是 since 列表的最大项数（草案 §5.6：最多 100 项，超出整请求 400 invalid_since）。
	MaxSinceItems = 100
	// ReplayMax 是每会话补发上限（草案 §5.6/hello.replayMax=500）：只补最近 500 条，早期缺口
	// 由客户端用 GET .../messages?afterSeq= 续补。
	ReplayMax = 500
)

var (
	// ErrInvalidSince 表示 since 格式非法（缺冒号/空项/尾逗号/seq 非非负整数/超过 100 项）；
	// api 映射 400 invalid_since，整请求拒绝、不做部分补发（草案 §5.6）。
	ErrInvalidSince = errors.New("sse: since 参数非法")
	// ErrReplayIgnored 由 ReplaySource 返回，表示该会话不存在或请求者非成员：静默忽略该项，
	// 不泄漏存在性（草案 §5.6），也不计入错误。
	ErrReplayIgnored = errors.New("sse: 补发项不可见或不存在（静默忽略）")
)

// SinceItem 是 since 中的一项：会话 + 客户端本地 syncedSeq（已收最大 seq，不是 readSeq）。
type SinceItem struct {
	ConversationID string
	Seq            int64
}

// ParseSince 解析 `since=conversationId:seq,conversationId:seq,...`（草案 §5.6）。
//
// 规则：
//   - 缺省/空白串 = 不补发（返回 nil, nil）；
//   - 每项必须形如 `conversationId:非负整数`；空项、尾逗号、缺冒号、多冒号、非数字、负数 → ErrInvalidSince；
//   - 原始项数 >100 → ErrInvalidSince（先判项数，再做格式解析）；
//   - 同一会话重复出现时取较大水位（不改变首现顺序），不视为格式错误。
func ParseSince(raw string) ([]SinceItem, error) {
	text := strings.TrimSpace(raw)
	if text == "" {
		return nil, nil
	}
	parts := strings.Split(text, ",")
	if len(parts) > MaxSinceItems {
		return nil, fmt.Errorf("%w：最多 %d 项（实际 %d 项）", ErrInvalidSince, MaxSinceItems, len(parts))
	}
	items := make([]SinceItem, 0, len(parts))
	positions := make(map[string]int, len(parts))
	for _, part := range parts {
		entry := strings.TrimSpace(part)
		if entry == "" {
			return nil, fmt.Errorf("%w：存在空项（含尾逗号）", ErrInvalidSince)
		}
		conversationID, seqText, found := strings.Cut(entry, ":")
		if !found {
			return nil, fmt.Errorf("%w：%q 缺少冒号", ErrInvalidSince, entry)
		}
		conversationID = strings.TrimSpace(conversationID)
		seqText = strings.TrimSpace(seqText)
		if conversationID == "" || seqText == "" ||
			strings.Contains(conversationID, ":") || strings.Contains(seqText, ":") ||
			strings.ContainsAny(conversationID, " \t\r\n") {
			return nil, fmt.Errorf("%w：%q 不是 conversationId:seq", ErrInvalidSince, entry)
		}
		seq, err := parseSinceSeq(seqText)
		if err != nil {
			return nil, fmt.Errorf("%w：%q 的 seq 非法", ErrInvalidSince, entry)
		}
		if position, exists := positions[conversationID]; exists {
			if seq > items[position].Seq {
				items[position].Seq = seq
			}
			continue
		}
		positions[conversationID] = len(items)
		items = append(items, SinceItem{ConversationID: conversationID, Seq: seq})
	}
	return items, nil
}

// parseSinceSeq 只接受十进制非负整数（不接受 +2 / -1 / 0x10）。
func parseSinceSeq(text string) (int64, error) {
	if text == "" {
		return 0, errors.New("空 seq")
	}
	for _, char := range text {
		if char < '0' || char > '9' {
			return 0, errors.New("含非数字字符")
		}
	}
	seq, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return 0, err
	}
	return seq, nil
}

// ReplayMessage 是补发所需的消息投影：完整 Message JSON + 排序/过滤所需的 seq 与 sender。
// 由 ReplaySource 实现（store/domain）填充；Payload 必须是协议 §4.2 的完整 Message 对象。
type ReplayMessage struct {
	ConversationID string
	Seq            int64
	SenderKind     string          // account | agent | system
	SenderID       string          // accountId / agentId；system 为空串
	Payload        json.RawMessage // 完整 Message DTO（单行/多行均可，编码时压缩）
}

// ReplayRequest 是一次单会话补发查询。
type ReplayRequest struct {
	// AccountID 是连接所属账号（harness 连接也取其归属账号）。
	AccountID string
	// DeviceID 是连接绑定的设备；app 与 harness 都由 token 绑定设备。
	DeviceID string
	// Role 是连接类别（app/harness）：harness 连接的可见范围是其承载 agent 所在会话。
	Role Role
	// HarnessID 仅 harness 连接非空。
	HarnessID string
	// ConversationID 是待补发会话。
	ConversationID string
	// AfterSeq 只返回 seq > AfterSeq 的消息（客户端本地 syncedSeq）。
	AfterSeq int64
	// Limit 是每会话补发上限（≤ReplayMax=500）；实现应返回「最近 Limit 条」并按 seq 升序。
	Limit int
}

// ReplaySource 是补发消息的只读数据源，由集成任务用 store/domain 实现（sse 不查库）。
//
// 实现要求（S3 §10.1/§10.2、草案 §5.4 N2 #12）：
//   - 只返回请求者可见会话的消息；会话不存在/非成员返回 ErrReplayIgnored（整项静默忽略）；
//   - 返回 seq > AfterSeq 的最近 Limit 条，按 seq 严格升序；
//   - 不应用「本 harness 承载 agent 发出」的去自回声过滤——该过滤由 sse 统一执行，
//     保证补发与实时投递同规则（草案 §5.4/§5.6）。
type ReplaySource interface {
	Replay(ctx context.Context, request ReplayRequest) ([]ReplayMessage, error)
}

// Replay 执行一次补发：按 since 顺序逐会话读取并直写（handler 仍持有写权，Handoff 之前调用）。
//
// 顺序与上限（S3 §10.2/§10.4）：
//   - 每会话内按 seq 升序发送，只发 seq > since 的消息；每会话最多 ReplayMax 条；
//   - 发送后推进该连接的会话水位，Handoff 后队列里的实时帧按水位去重；
//   - harness 连接跳过「由本 harness 承载 agent 发出」的消息（水位仍推进）；
//   - 命中全局护栏（总帧 3000 / 总字节 4 MiB）时停止后续会话，补发到此为止（不算错误，
//     handler 仍会发 replay_complete，客户端按 syncedSeq 缺口用 afterSeq 续补）。
func Replay(ctx context.Context, conn *Conn, source ReplaySource, items []SinceItem) error {
	if conn == nil {
		return errors.New("sse: 补发连接不能为 nil")
	}
	if source == nil {
		return errors.New("sse: ReplaySource 不能为 nil")
	}
	if len(items) == 0 {
		return nil
	}
	limits := conn.hub.cfg.Replay
	var (
		frames int
		bytes  int64
	)
	for _, item := range items {
		if err := ctx.Err(); err != nil {
			return err
		}
		principal := conn.Principal()
		request := ReplayRequest{
			AccountID:      principal.AccountID,
			DeviceID:       principal.DeviceID,
			Role:           principal.Role,
			HarnessID:      principal.HarnessID,
			ConversationID: item.ConversationID,
			AfterSeq:       item.Seq,
			Limit:          ReplayMax,
		}
		messages, err := source.Replay(ctx, request)
		if err != nil {
			if errors.Is(err, ErrReplayIgnored) {
				conn.hub.log.Debug("sse 补发项静默忽略", "conversation_id", item.ConversationID,
					"account_id", principal.AccountID, "role", string(principal.Role))
				continue
			}
			return fmt.Errorf("sse: 补发会话 %q: %w", item.ConversationID, err)
		}
		if len(messages) > request.Limit {
			// 防御：实现返回超过上限时只保留最近的 Limit 条（升序序列的尾部）。
			messages = messages[len(messages)-request.Limit:]
		}
		lastSeq := item.Seq
		for _, message := range messages {
			if message.ConversationID != item.ConversationID {
				return fmt.Errorf("sse: 补发结果会话不匹配（期望 %q，实际 %q）",
					item.ConversationID, message.ConversationID)
			}
			if message.Seq <= lastSeq {
				return fmt.Errorf("sse: 补发结果未按 seq 严格升序（%q：%d <= %d）",
					item.ConversationID, message.Seq, lastSeq)
			}
			lastSeq = message.Seq
			// 先推进水位：即使该帧因去自回声被过滤，队列里同 seq 的实时帧也应被丢弃。
			conn.advanceWatermark(item.ConversationID, message.Seq)
			if principal.Role == RoleHarness && message.SenderKind == "agent" && conn.ownsAgent(message.SenderID) {
				continue
			}
			frame, err := NewMessageFrame(message.ConversationID, message.Payload)
			if err != nil {
				return fmt.Errorf("sse: 补发帧构造失败（%q seq=%d）: %w",
					item.ConversationID, message.Seq, err)
			}
			encoded, err := EncodeFrame(frame)
			if err != nil {
				return fmt.Errorf("sse: 补发帧编码失败（%q seq=%d）: %w",
					item.ConversationID, message.Seq, err)
			}
			if limits.MaxFramesTotal > 0 && frames >= limits.MaxFramesTotal {
				conn.hub.metrics.replayTruncated.Add(1)
				return nil
			}
			if limits.MaxBytesTotal > 0 && bytes+int64(len(encoded)) > limits.MaxBytesTotal {
				conn.hub.metrics.replayTruncated.Add(1)
				return nil
			}
			if int64(len(encoded)) > MaxFrameBytes {
				// 超单帧上限：消息已落库，拒绝投递，由客户端分页补拉。
				conn.hub.metrics.droppedReliable.Add(1)
				continue
			}
			if err := conn.WriteHandshake(encoded); err != nil {
				return err
			}
			frames++
			bytes += int64(len(encoded))
		}
	}
	return nil
}
