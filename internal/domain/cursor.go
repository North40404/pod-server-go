package domain

import (
	"encoding/base64"
	"encoding/json"
	"errors"
)

// 本文件是不透明分页游标的编解码（草案 §4.5/§4.7：cursor 为 base64url，编码方向+锚点）。
// 游标只在响应成功后保存；服务端只把它当不透明键，解码失败一律 400 invalid_cursor。

// 错误：游标不可解码 / 结构不合法。
var errInvalidCursor = errors.New("domain: 分页游标非法")

// ConversationCursor 是会话列表游标：上一页最后一条的 (updatedAt, conversationId)。
type ConversationCursor struct {
	UpdatedAt int64  `json:"u"`
	ID        string `json:"i"`
}

// Encode 编码为 base64url（无 padding）。
func (c ConversationCursor) Encode() string {
	payload, err := json.Marshal(c)
	if err != nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(payload)
}

// DecodeConversationCursor 解码会话列表游标；空串返回 (nil, nil)。
func DecodeConversationCursor(raw string) (*ConversationCursor, error) {
	if raw == "" {
		return nil, nil
	}
	payload, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return nil, errInvalidCursor
	}
	var cursor ConversationCursor
	if err := json.Unmarshal(payload, &cursor); err != nil {
		return nil, errInvalidCursor
	}
	if cursor.ID == "" || cursor.UpdatedAt < 0 {
		return nil, errInvalidCursor
	}
	return &cursor, nil
}

// 消息分页游标方向（草案 §4.5：编码方向+seq 锚）。
const (
	// CursorDirectionBefore 表示向更旧方向翻页（seq < 锚）。
	CursorDirectionBefore = "before"
	// CursorDirectionAfter 表示向更新方向补拉（seq > 锚）。
	CursorDirectionAfter = "after"
	// CursorDirectionLatest 表示最新一页（无锚）。
	CursorDirectionLatest = "latest"
)

// MessageCursor 是消息分页游标：方向 + 排他 seq 锚。
type MessageCursor struct {
	Direction string `json:"d"`
	Seq       int64  `json:"s"`
}

// Encode 编码为 base64url（无 padding）。
func (c MessageCursor) Encode() string {
	payload, err := json.Marshal(c)
	if err != nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(payload)
}

// DecodeMessageCursor 解码消息分页游标；空串返回 (nil, nil)。
func DecodeMessageCursor(raw string) (*MessageCursor, error) {
	if raw == "" {
		return nil, nil
	}
	payload, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return nil, errInvalidCursor
	}
	var cursor MessageCursor
	if err := json.Unmarshal(payload, &cursor); err != nil {
		return nil, errInvalidCursor
	}
	if cursor.Seq < 0 {
		return nil, errInvalidCursor
	}
	switch cursor.Direction {
	case CursorDirectionBefore, CursorDirectionAfter, CursorDirectionLatest:
		return &cursor, nil
	default:
		return nil, errInvalidCursor
	}
}
