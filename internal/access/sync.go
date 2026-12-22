// 本文件实现 `GET /sync?sinceRev=` 的结构文档聚合（草案 §6；S3 §10）。
//
// 语义（P1）：
//   - rev 为服务端全局结构 rev（store.GetRev）；结构变化在写事务内 BumpRev，消息/已读/typing 不 bump；
//   - sinceRev 与当前 rev 相同（或大于当前 rev，说明客户端超前）→ unchanged:true 且不带 doc；
//   - 省略/0 → 全量；P1 不做增量差分，返回完整 doc；
//   - doc 是「请求设备视角」：cursors 只含本设备；conversations 含成员；friends/friendRequests
//     在 R1 恒为空数组（好友域 R2）；agents/harnesses 只含本账号 owner 数据；
//   - conversations 超过服务端阈值（truncatedThreshold）时截断并置 truncated:true，客户端不得
//     据此删除本地会话（草案 §6）。
package access

import (
	"context"
	"errors"

	"pod-server-go/internal/domain"
	"pod-server-go/internal/store"
)

// syncConversationLimit 是 /sync doc 的会话阈值（草案 §6：个人规模 ≤2000 会话）。
const syncConversationLimit = 2000

// SyncResult 是 /sync 的成功结果（api 层据此写成功信封）。
type SyncResult struct {
	// Rev 是当前结构 rev（unchanged 时也返回）。
	Rev int64
	// Unchanged 为 true 时 Doc 为 nil（响应不带 doc）。
	Unchanged bool
	// Truncated 为 true 表示 doc 被截断（conversations 超阈值）。
	Truncated bool
	// Doc 是请求设备视角的结构文档。
	Doc *SyncDoc
}

// SyncDoc 是 /sync 的结构文档（草案 §6 SyncDoc；字段顺序与文档一致）。
type SyncDoc struct {
	Rev            int64               `json:"rev"`
	Account        SyncAccount         `json:"account"`
	Devices        []SyncDevice        `json:"devices"`
	Conversations  []SyncConversation  `json:"conversations"`
	Cursors        []SyncCursor        `json:"cursors"`
	Friends        []SyncFriend        `json:"friends"`
	FriendRequests []SyncFriendRequest `json:"friendRequests"`
	Agents         []SyncAgent         `json:"agents"`
	Harnesses      []SyncHarness       `json:"harnesses"`
}

// SyncAccount 是账号资料快照（01 AccountProfile 子集，不含凭证；账号系统 v0.3 无 username）。
type SyncAccount struct {
	AccountID string `json:"accountId"`
	Nickname  string `json:"nickname"`
	Avatar    string `json:"avatar"`
	CreatedAt int64  `json:"createdAt"`
}

// SyncDevice 是设备快照（不含公钥/密钥）。
type SyncDevice struct {
	DeviceID   string  `json:"deviceId"`
	Name       string  `json:"name"`
	Platform   *string `json:"platform,omitempty"`
	CreatedAt  int64   `json:"createdAt"`
	LastSeenAt *int64  `json:"lastSeenAt,omitempty"`
	RevokedAt  *int64  `json:"revokedAt,omitempty"`
}

// SyncConversation 是会话结构快照（不含消息正文/lastMessage/unread/typing/在线）。
type SyncConversation struct {
	ConversationID string                      `json:"conversationId"`
	Type           string                      `json:"type"`
	Title          string                      `json:"title"`
	Avatar         string                      `json:"avatar"`
	CreatedAt      int64                       `json:"createdAt"`
	UpdatedAt      int64                       `json:"updatedAt"`
	LastSeq        int64                       `json:"lastSeq"`
	Members        []domain.ConversationMember `json:"members"`
	// Settings 在群会话出现（group-chat-contract v1：members/settings 是唯一结构事实源）。
	// rulesVersion 一期不使用（缺省/无意义），保留字段形状但恒 nil。
	Settings     *domain.GroupSettings `json:"settings,omitempty"`
	RulesVersion *int64                `json:"rulesVersion,omitempty"`
}

// SyncCursor 是每设备已读游标。
type SyncCursor struct {
	ConversationID string `json:"conversationId"`
	ReadSeq        int64  `json:"readSeq"`
}

// SyncFriend 是好友快照（R1 恒为空数组；字段形状与 02 FriendSync 对齐）。
type SyncFriend struct {
	AccountID string `json:"accountId"`
	Nickname  string `json:"nickname"`
	Avatar    string `json:"avatar"`
	CreatedAt int64  `json:"createdAt"`
}

// SyncFriendRequest 是好友申请快照（R1 恒为空数组）。
type SyncFriendRequest struct {
	RequestID   string `json:"requestId"`
	FromID      string `json:"fromAccountId"`
	ToID        string `json:"toAccountId"`
	State       string `json:"state"`
	CreatedAt   int64  `json:"createdAt"`
	Message     string `json:"message,omitempty"`
	RespondedAt *int64 `json:"respondedAt,omitempty"`
}

// SyncAgent 是 agent 结构快照（含 visibility 与 attach 摘要，草案 §6/§8.3）。
type SyncAgent struct {
	AgentID        string              `json:"agentId"`
	OwnerAccountID string              `json:"ownerAccountId"`
	Name           string              `json:"name"`
	Avatar         string              `json:"avatar"`
	Visibility     string              `json:"visibility"`
	Online         bool                `json:"online"`
	CreatedAt      int64               `json:"createdAt"`
	Attachment     *AgentAttachmentDTO `json:"attachment"`
}

// SyncHarness 是 harness 结构快照（草案 §6 HarnessSync）。
type SyncHarness struct {
	HarnessID    string `json:"harnessId"`
	Type         string `json:"type"`
	Name         string `json:"name"`
	Version      string `json:"version"`
	Online       bool   `json:"online"`
	LastSeenAt   *int64 `json:"lastSeenAt"`
	CreatedAt    int64  `json:"createdAt"`
	Capabilities any    `json:"capabilities"`
}

// Sync 实现 GET /sync（app/harness 均可；harness 不据此拉账号文档，仅返回同一视图）。
func (s *Service) Sync(ctx context.Context, principal Principal, sinceRev int64) (SyncResult, error) {
	var result SyncResult
	err := s.db.ReadSnapshot(ctx, func(q store.Querier) error {
		rev, err := store.GetRev(ctx, q)
		if err != nil {
			return domain.ErrInternal(err)
		}
		if sinceRev > 0 && sinceRev >= rev {
			result = SyncResult{Rev: rev, Unchanged: true}
			return nil
		}

		account, err := store.GetAccountByID(ctx, q, principal.AccountID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return domain.NewError(domain.CodeInvalidToken, "登录凭证无效，请重新登录")
			}
			return domain.ErrInternal(err)
		}
		devices, err := store.ListDevices(ctx, q, principal.AccountID)
		if err != nil {
			return domain.ErrInternal(err)
		}
		cursors, err := store.ListDeviceCursors(ctx, q, principal.AccountID, principal.DeviceID)
		if err != nil {
			return domain.ErrInternal(err)
		}
		// /sync 只要会话结构字段：用不查 cursors / 不 COUNT 未读 / 不取 lastMessage 的轻量查询，
		// 避免用 limit=2000 复用 GET /conversations 的整段未读+预览计算（SERVER-04）。
		conversations, hasMore, err := store.ListConversationsForSyncWith(ctx, q, principal.AccountID, syncConversationLimit)
		if err != nil {
			return domain.ErrInternal(err)
		}
		agents, err := s.listOwnAgentViews(ctx, q, principal.AccountID)
		if err != nil {
			return err
		}
		harnesses, err := store.ListHarnessesByAccount(ctx, q, principal.AccountID)
		if err != nil {
			return domain.ErrInternal(err)
		}

		doc := &SyncDoc{
			Rev: rev,
			Account: SyncAccount{
				AccountID: account.ID,
				Nickname:  account.Nickname,
				Avatar:    account.Avatar,
				CreatedAt: account.CreatedAt,
			},
			Devices:        make([]SyncDevice, 0, len(devices)),
			Conversations:  make([]SyncConversation, 0, len(conversations)),
			Cursors:        make([]SyncCursor, 0, len(cursors)),
			Friends:        make([]SyncFriend, 0),
			FriendRequests: make([]SyncFriendRequest, 0),
			Agents:         make([]SyncAgent, 0, len(agents)),
			Harnesses:      make([]SyncHarness, 0, len(harnesses)),
		}
		for _, device := range devices {
			doc.Devices = append(doc.Devices, SyncDevice{
				DeviceID:   device.ID,
				Name:       device.Name,
				Platform:   device.Platform,
				CreatedAt:  device.CreatedAt,
				LastSeenAt: device.LastSeenAt,
				RevokedAt:  device.RevokedAt,
			})
		}
		for _, conversation := range conversations {
			members := conversation.Members
			if members == nil {
				members = []domain.ConversationMember{}
			}
			doc.Conversations = append(doc.Conversations, SyncConversation{
				ConversationID: conversation.ConversationID,
				Type:           conversation.Type,
				Title:          conversation.Title,
				Avatar:         conversation.Avatar,
				CreatedAt:      conversation.CreatedAt,
				UpdatedAt:      conversation.UpdatedAt,
				LastSeq:        conversation.LastSeq,
				Members:        members,
				Settings:       conversation.Settings,
			})
		}
		for _, cursor := range cursors {
			doc.Cursors = append(doc.Cursors, SyncCursor{
				ConversationID: cursor.ConversationID,
				ReadSeq:        cursor.ReadSeq,
			})
		}
		for _, agent := range agents {
			doc.Agents = append(doc.Agents, SyncAgent{
				AgentID:        agent.AgentID,
				OwnerAccountID: agent.OwnerAccountID,
				Name:           agent.Name,
				Avatar:         agent.Avatar,
				Visibility:     agent.Visibility,
				Online:         agent.Online,
				CreatedAt:      agent.CreatedAt,
				Attachment:     agent.Attachment,
			})
		}
		for _, harness := range harnesses {
			view := s.harnessView(harness)
			doc.Harnesses = append(doc.Harnesses, SyncHarness{
				HarnessID:    view.HarnessID,
				Type:         view.Type,
				Name:         view.Name,
				Version:      view.Version,
				Online:       view.Online,
				LastSeenAt:   view.LastSeenAt,
				CreatedAt:    view.CreatedAt,
				Capabilities: view.Capabilities,
			})
		}
		result = SyncResult{Rev: rev, Truncated: hasMore, Doc: doc}
		return nil
	})
	if err != nil {
		return SyncResult{}, err
	}
	return result, nil
}

// listOwnAgentViews 读取账号自己 owner 的 agent 并映射 DTO（/sync 的 agents[]）。
func (s *Service) listOwnAgentViews(ctx context.Context, q store.Querier, accountID string) ([]AgentDTO, error) {
	agents, err := store.ListAgentsByOwner(ctx, q, accountID)
	if err != nil {
		return nil, domain.ErrInternal(err)
	}
	result := make([]AgentDTO, 0, len(agents))
	for _, agent := range agents {
		view, viewErr := s.agentViewWith(ctx, q, agent)
		if viewErr != nil {
			return nil, viewErr
		}
		result = append(result, view)
	}
	return result, nil
}
