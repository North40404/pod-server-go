// Package access 是 P5 接入域（harness / agent / attach）的用例服务，并提供 `GET /sync`
// 结构文档的聚合实现（草案 §8、§6；协议细则见 protocol/05-harness-agent-api.md）。
//
// 职责与边界（S1 §5.2/§7）：
//   - harness 注册/更新/删除/列表/详情/心跳/ack 观测；agent 创建/更新/软删/查询；
//     attach/detach 独占语义（409 agent_already_attached 带 currentHarnessId）；
//   - 全部持久化经 internal/store 的查询函数（本包不拼 SQL）；一个写用例 = 一次 WithinTx；
//   - 结构变化在事务内 bump rev，提交后经 Runtime 通知 SSE 层（本包不 import internal/sse）：
//     attach/detach 刷新 harness 订阅集（UpdateHarnessAgents）+ 推 state，删 harness 断其连接；
//   - 在线判定 = 「存在活 harness SSE」且「now-lastSeenAt ≤ offlineAfter」；本包只向 Runtime 询问
//     活连接，不持有连接状态；
//   - 错误用 domain.NewError（code 取草案 §1.5，本包不感知 HTTP；api 层统一映射信封）。
package access

import (
	"bytes"
	"encoding/json"
	"strings"
	"time"
	"unicode/utf8"

	"pod-server-go/internal/domain"
	"pod-server-go/internal/store"
)

// 协议常量（05 §8.3 / 草案 §8.2）。
const (
	// DefaultHarnessHeartbeatInterval 是 harness HTTP 心跳间隔（30s）。
	DefaultHarnessHeartbeatInterval = 30 * time.Second
	// DefaultHarnessOfflineAfter 是离线阈值（90s = 3× 心跳）。
	DefaultHarnessOfflineAfter = 90 * time.Second
	// DefaultHeartbeatMinInterval 是心跳最小间隔（10s，超频 429 too_many_requests）。
	DefaultHeartbeatMinInterval = 10 * time.Second
	// DefaultMaxHarnessesPerAccount 是每账号 harness 上限（与设备上限一致）。
	DefaultMaxHarnessesPerAccount = 10
	// DefaultMaxAgentsPerAccount 是每账号 agent 上限。
	DefaultMaxAgentsPerAccount = 20
	// MaxCapabilitiesBytes 是 capabilities JSON 上限（4 KiB，超出 400 invalid_capabilities）。
	MaxCapabilitiesBytes = 4096
	// MaxHarnessNameChars / MaxHarnessVersionChars / MaxAgentNameChars 是名称上限（Unicode 码点）。
	MaxHarnessNameChars    = 64
	MaxHarnessVersionChars = 64
	MaxAgentNameChars      = 32
	// MaxAvatarBytes 是头像字段上限（06 分册；R1 只做长度兜底）；与 domain 共享同一常量。
	MaxAvatarBytes = domain.MaxAvatarBytes
)

// 可见性/承载状态（与 domain 常量保持一致，避免调用方各写字符串）。
const (
	VisibilityPrivate = domain.VisibilityPrivate
	VisibilityFriends = domain.VisibilityFriends
	VisibilityGroup   = domain.VisibilityGroup

	AttachmentStatusAttached = domain.AttachmentStatusAttached
	AttachmentStatusDetached = domain.AttachmentStatusDetached
)

// Principal 是已鉴权请求身份（api 层从 auth.Principal 适配；不采信 body）。
type Principal struct {
	AccountID string
	DeviceID  string
	Role      string
}

// IsApp 判断 app token。
func (p Principal) IsApp() bool { return p.Role == domain.RoleApp }

// IsHarness 判断 harness token。
func (p Principal) IsHarness() bool { return p.Role == domain.RoleHarness }

// HarnessDTO 是 harness 的线上表示（05 §2.2/§2.5、草案 §8.2）。
type HarnessDTO struct {
	HarnessID      string          `json:"harnessId"`
	OwnerAccountID string          `json:"ownerAccountId"`
	Type           string          `json:"type"`
	Name           string          `json:"name"`
	Version        string          `json:"version"`
	Capabilities   json.RawMessage `json:"capabilities"`
	Online         bool            `json:"online"`
	LastSeenAt     *int64          `json:"lastSeenAt"`
	CreatedAt      int64           `json:"createdAt"`
	// Agents 仅详情返回（只列 attached 到本 harness 的 agent；列表省略）。
	Agents []HarnessAgentRef `json:"agents,omitempty"`
}

// HarnessAgentRef 是 harness 详情里的承载 agent 摘要（05 §2.2 示例 agents[]）。
type HarnessAgentRef struct {
	AgentID string `json:"agentId"`
	Status  string `json:"status,omitempty"`
}

// AgentDTO 是 agent 的线上表示（05 §3.5）；attachment 恒输出（无承载为 null）。
type AgentDTO struct {
	AgentID        string              `json:"agentId"`
	OwnerAccountID string              `json:"ownerAccountId"`
	Name           string              `json:"name"`
	Avatar         string              `json:"avatar"`
	Visibility     string              `json:"visibility"`
	CreatedAt      int64               `json:"createdAt"`
	DeletedAt      *int64              `json:"deletedAt"`
	Online         bool                `json:"online"`
	Attachment     *AgentAttachmentDTO `json:"attachment"`
}

// AgentAttachmentDTO 是承载关系摘要（05 §3.5）；slot R1 恒 null 且必须显式输出 null。
type AgentAttachmentDTO struct {
	HarnessID  string `json:"harnessId"`
	Status     string `json:"status"`
	AttachedAt int64  `json:"attachedAt"`
	DetachedAt *int64 `json:"detachedAt,omitempty"`
	// Slot 预留多实例（R1 恒 null；无 omitempty 以保证显式输出 null）。
	Slot *string `json:"slot"`
}

// HeartbeatResult 是 POST /harnesses/{id}/heartbeat 的响应（05 §2.4）。
type HeartbeatResult struct {
	Online               bool  `json:"online"`
	ServerAt             int64 `json:"serverAt"`
	HeartbeatIntervalSec int   `json:"heartbeatIntervalSec"`
	OfflineAfterSec      int   `json:"offlineAfterSec"`
}

// HarnessAckDTO 是 GET /harnesses/{id}/acks 的游标观测行（05 §5.4）。
type HarnessAckDTO struct {
	ConversationID string `json:"conversationId"`
	Seq            int64  `json:"seq"`
	AckedAt        int64  `json:"ackedAt"`
}

// RegisterHarnessInput 是 POST /harnesses 的已解码入参。
type RegisterHarnessInput struct {
	Type         string
	Name         string
	Version      string
	Capabilities json.RawMessage
}

// PatchHarnessInput 是 PATCH /harnesses/{id} 的部分更新（nil 表示不修改）。
type PatchHarnessInput struct {
	Name         *string
	Version      *string
	Capabilities json.RawMessage
}

// CreateAgentInput 是 POST /agents 的已解码入参。
type CreateAgentInput struct {
	Name       string
	Avatar     string
	Visibility string
}

// PatchAgentInput 是 PATCH /agents/{id} 的部分更新（nil 表示不修改）。
type PatchAgentInput struct {
	Name       *string
	Avatar     *string
	Visibility *string
}

// ValidateHarnessType 校验 type ∈ dsh|other（05 §2.2）。
func ValidateHarnessType(harnessType string) error {
	switch harnessType {
	case "dsh", "other":
		return nil
	default:
		return domain.ErrInvalidHarnessType()
	}
}

// NormalizeHarnessName 校验并返回 trim 后的 harness 名（1–64 码点）。
func NormalizeHarnessName(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	if utf8.RuneCountInString(name) < 1 || utf8.RuneCountInString(name) > MaxHarnessNameChars {
		return "", domain.ErrInvalidHarnessName()
	}
	return name, nil
}

// NormalizeHarnessVersion 校验 harness 版本串（0–64 码点；自由串仅展示，不参与协议判定）。
func NormalizeHarnessVersion(raw string) (string, error) {
	version := strings.TrimSpace(raw)
	if utf8.RuneCountInString(version) > MaxHarnessVersionChars {
		return "", domain.ErrInvalidHarnessName()
	}
	return version, nil
}

// NormalizeCapabilities 校验 capabilities 并返回落库/下发的规范化 JSON。
//
// 规则（05 §2.3）：必须是 JSON 对象、≤4 KiB；markdown/images/voice/files 若出现必须是布尔；
// maxConcurrentTurns 1–32、maxTextChars 100–4000；未知字段原样保存（前向兼容，不解释）。
func NormalizeCapabilities(raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return json.RawMessage(`{}`), nil
	}
	if len(trimmed) > MaxCapabilitiesBytes {
		return nil, domain.ErrInvalidCapabilities()
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &fields); err != nil || fields == nil {
		return nil, domain.ErrInvalidCapabilities()
	}
	for _, key := range []string{"markdown", "images", "voice", "files"} {
		value, ok := fields[key]
		if !ok {
			continue
		}
		var flag bool
		if err := json.Unmarshal(value, &flag); err != nil {
			return nil, domain.ErrInvalidCapabilities()
		}
	}
	if value, ok := fields["maxConcurrentTurns"]; ok {
		number, err := decodeInteger(value)
		if err != nil || number < 1 || number > 32 {
			return nil, domain.ErrInvalidCapabilities()
		}
	}
	if value, ok := fields["maxTextChars"]; ok {
		number, err := decodeInteger(value)
		if err != nil || number < 100 || number > 4000 {
			return nil, domain.ErrInvalidCapabilities()
		}
	}
	normalized, err := json.Marshal(fields)
	if err != nil {
		return nil, domain.ErrInvalidCapabilities()
	}
	if len(normalized) > MaxCapabilitiesBytes {
		return nil, domain.ErrInvalidCapabilities()
	}
	return normalized, nil
}

// decodeInteger 解析 JSON 整数（拒绝小数/字符串/bool）。
func decodeInteger(raw json.RawMessage) (int64, error) {
	var number json.Number
	if err := json.Unmarshal(raw, &number); err != nil {
		return 0, err
	}
	return number.Int64()
}

// NormalizeAgentName 校验并返回 trim 后的 agent 名（1–32 码点，05 §3.1）。
func NormalizeAgentName(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	if utf8.RuneCountInString(name) < 1 || utf8.RuneCountInString(name) > MaxAgentNameChars {
		return "", domain.ErrInvalidAgentName()
	}
	return name, nil
}

// NormalizeVisibility 校验 agent 可见性（private|friends|group，缺省 private；05 §3.1）。
func NormalizeVisibility(raw string) (string, error) {
	switch raw {
	case "":
		return VisibilityPrivate, nil
	case VisibilityPrivate, VisibilityFriends, VisibilityGroup:
		return raw, nil
	default:
		return "", domain.ErrInvalidVisibility()
	}
}

// NormalizeAvatar 校验头像字段（R1 只做长度兜底；格式细节归 06 分册）。
// 实现已抽到 domain.NormalizeAvatar 供账号资料与 agent 共享，行为/错误不变。
func NormalizeAvatar(raw string) (string, error) {
	value, err := domain.NormalizeAvatar(raw)
	if err != nil {
		return "", err
	}
	return value, nil
}

// capabilitiesOf 把落库 JSON 转成 DTO 字段；空值归一为 `{}`。
func capabilitiesOf(stored string) json.RawMessage {
	trimmed := bytes.TrimSpace([]byte(stored))
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return json.RawMessage(`{}`)
	}
	return json.RawMessage(trimmed)
}

// harnessDTO 把 store 行映射为线上 DTO（online 由调用方判定）。
func harnessDTO(harness store.Harness, online bool) HarnessDTO {
	return HarnessDTO{
		HarnessID:      harness.ID,
		OwnerAccountID: harness.AccountID,
		Type:           harness.Type,
		Name:           harness.Name,
		Version:        harness.Version,
		Capabilities:   capabilitiesOf(harness.Capabilities),
		Online:         online,
		LastSeenAt:     harness.LastSeenAt,
		CreatedAt:      harness.CreatedAt,
	}
}
