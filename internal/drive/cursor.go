// 本文件是网盘列表的不透明游标（草案 §9.3、P6 分册 §5.2）：
//
//	base64url(json{v,a,f,q,t,i})，绑定查询域：owner 账号 + 文件夹 + 搜索词 + 排序键（createdAt:id）。
//	跨查询复用（换 folder/q）、版本不符或不可解码 → 400 invalid_cursor；
//	客户端收到 invalid_cursor 必须丢弃游标从第一页重查。
package drive

import (
	"encoding/base64"
	"encoding/json"
	"strings"

	"pod-server-go/internal/files"
)

// cursorVersion 是游标结构版本；结构变更时必须递增（旧游标按 invalid_cursor 处理）。
const cursorVersion = 1

// Cursor 是解码后的排序锚点（不含查询域）。
type Cursor struct {
	// CreatedAt 是上一页最后一条的 created_at（毫秒）。
	CreatedAt int64
	// ID 是上一页最后一条的文件 id（同 created_at 时按 id DESC 续页）。
	ID string
}

// CursorScope 是游标绑定的查询域。
type CursorScope struct {
	// AccountID 是盘主账号。
	AccountID string
	// FolderID 是当前文件夹；nil = 根。
	FolderID *string
	// Query 是搜索词（已 trim 的查询值）。
	Query string
}

// cursorPayload 是游标的 JSON 载荷（字段名短，控制长度）。
type cursorPayload struct {
	// Version 是结构版本。
	Version int `json:"v"`
	// Account 是盘主账号。
	Account string `json:"a"`
	// Folder 是当前文件夹 id（""=根）。
	Folder string `json:"f,omitempty"`
	// Query 是搜索词。
	Query string `json:"q,omitempty"`
	// CreatedAt 是排序锚点 created_at。
	CreatedAt int64 `json:"t"`
	// ID 是排序锚点文件 id。
	ID string `json:"i"`
}

// scopeFolderKey 把 *string 文件夹转成游标里的字符串键（""=根；文件 id 不会为空串）。
func scopeFolderKey(folderID *string) string {
	if folderID == nil {
		return ""
	}
	return *folderID
}

// EncodeCursor 把一页最后一条文件编码为游标；file 为 nil 时返回空串（表示结束）。
func EncodeCursor(scope CursorScope, file *File) string {
	if file == nil {
		return ""
	}
	payload := cursorPayload{
		Version:   cursorVersion,
		Account:   scope.AccountID,
		Folder:    scopeFolderKey(scope.FolderID),
		Query:     strings.TrimSpace(scope.Query),
		CreatedAt: file.CreatedAt,
		ID:        file.ID,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		// 固定结构不会 marshal 失败；返回空串让调用方按「没有下一页」降级（不会发生）。
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(raw)
}

// DecodeCursor 解码并校验游标查询域；任何不合法都返回 400 invalid_cursor。
func DecodeCursor(raw string, scope CursorScope) (*Cursor, error) {
	text, err := base64.RawURLEncoding.DecodeString(strings.TrimSpace(raw))
	if err != nil {
		return nil, &InvalidCursorError{Reason: "invalid_encoding"}
	}
	var payload cursorPayload
	if err := json.Unmarshal(text, &payload); err != nil {
		return nil, &InvalidCursorError{Reason: "invalid_encoding"}
	}
	if payload.Version != cursorVersion {
		return nil, &InvalidCursorError{Reason: "unsupported_version"}
	}
	if payload.Account != scope.AccountID ||
		payload.Folder != scopeFolderKey(scope.FolderID) ||
		payload.Query != strings.TrimSpace(scope.Query) {
		return nil, &InvalidCursorError{Reason: ReasonCursorScopeMismatch}
	}
	if !files.ValidID(payload.ID) {
		return nil, &InvalidCursorError{Reason: "invalid_encoding"}
	}
	return &Cursor{CreatedAt: payload.CreatedAt, ID: payload.ID}, nil
}
