package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"strings"
	"unicode/utf8"
)

// 本文件集中参数校验与幂等体摘要（草案 §4.2/§4.3/§9.4 冻结上限）：
// 上限只在这里定义一次，api/domain 不各写一套；超限错误码取草案 §1.5。

// 协议冻结上限（草案 §4.2/§4.7/§9.4、A3/A4）。
const (
	// MaxTextRunes 是消息正文上限：4000 个 Unicode 码点（不是 UTF-16 单元）。
	MaxTextRunes = 4000
	// MaxAttachmentsPerMessage 是单条消息附件上限（A4）。
	MaxAttachmentsPerMessage = 10
	// MaxMentions 是单条消息 mentions 上限（A3）。
	MaxMentions = 32
	// MaxClientMsgIDBytes 是 clientMsgId 最大长度（1–64 个 [A-Za-z0-9_-]）。
	MaxClientMsgIDBytes = 64
	// MaxPreviewRunes 是会话列表 lastMessage.preview 上限（草案 §4.7）。
	MaxPreviewRunes = 120
	// DefaultPageLimit 是列表默认条数；MaxPageLimit 是上限（00-约定 §8-2）。
	DefaultPageLimit = 50
	MaxPageLimit     = 200
)

// ValidID 判断对外 ID 是否满足「单个字母前缀 + 十进制数字」：d/a/h/c/g/m 等（messageId 等冻结格式）。
func ValidID(id string, prefix byte) bool {
	if len(id) < 2 || len(id) > 32 || id[0] != prefix {
		return false
	}
	for _, char := range id[1:] {
		if char < '0' || char > '9' {
			return false
		}
	}
	return true
}

// ValidConversationID 校验会话 ID：dm 为 c{n}、group 为 g{n}（客户端不得用前缀判断类型，但路径参数必须合法）。
func ValidConversationID(id string) bool {
	return ValidID(id, 'c') || ValidID(id, 'g')
}

// accountIDPattern 是账号系统 v0.3 §2.1 冻结格式：13 字符 Crockford base32 小写（无前缀/无语义）。
var accountIDPattern = regexp.MustCompile(`^[0-9abcdefghjkmnpqrstvwxyz]{13}$`)

// ValidAccountID 校验 accountId（随机 13 字符，账号系统 v0.3 §2.1；不再有 u{n} 假设）。
func ValidAccountID(id string) bool { return accountIDPattern.MatchString(id) }

// ValidAgentID 校验 agent ID（a{n}）。
func ValidAgentID(id string) bool { return ValidID(id, 'a') }

// ValidMessageID 校验消息 ID（m{n}，草案冻结格式）。
func ValidMessageID(id string) bool { return ValidID(id, 'm') }

// ValidFileID 校验文件 ID：32 位小写 hex（聊天附件与网盘共用形状，草案 §9.1）。
func ValidFileID(id string) bool {
	if len(id) != 32 {
		return false
	}
	for _, char := range id {
		switch {
		case char >= '0' && char <= '9':
		case char >= 'a' && char <= 'f':
		default:
			return false
		}
	}
	return true
}

// ValidClientMsgID 校验幂等键：1–64 个 [A-Za-z0-9_-]，服务端只当不透明键（草案 §4.3）。
func ValidClientMsgID(id string) bool {
	if len(id) == 0 || len(id) > MaxClientMsgIDBytes {
		return false
	}
	for _, char := range id {
		switch {
		case char >= 'a' && char <= 'z':
		case char >= 'A' && char <= 'Z':
		case char >= '0' && char <= '9':
		case char == '-', char == '_':
		default:
			return false
		}
	}
	return true
}

// ValidAttachments 校验附件引用的结构：kind 只能是 chat|drive，id 必须是 32 位小写 hex。
// 重复引用与数量上限不在结构校验内（06 §4.7 顺序：kind → 存在/属主 → pending → 重复 → 数量）。
func ValidAttachments(refs []AttachmentRef) bool {
	for _, ref := range refs {
		if ref.Kind != AttachmentKindChat && ref.Kind != AttachmentKindDrive {
			return false
		}
		if !ValidFileID(ref.ID) {
			return false
		}
	}
	return true
}

// DuplicateAttachmentID 返回同一条消息内第一个重复引用的附件 id（无重复返回空串）。
// 06 §4.7：重复 id → 400 invalid_request + details.reason=duplicate_attachment。
func DuplicateAttachmentID(refs []AttachmentRef) string {
	seen := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		if _, exists := seen[ref.ID]; exists {
			return ref.ID
		}
		seen[ref.ID] = struct{}{}
	}
	return ""
}

// TextRuneCount 返回 Unicode 码点数（草案 §4.2：按码点而非 UTF-16 单元计）。
func TextRuneCount(text string) int { return utf8.RuneCountInString(text) }

// PreviewText 把消息正文截断为 lastMessage.preview：≤120 码点，控制字符替换为空格；
// 纯附件消息（text 为空）返回空串（草案 §4.7）。
func PreviewText(text string) string {
	text = strings.TrimSpace(text)
	if text == "" {
		return ""
	}
	var builder strings.Builder
	count := 0
	for _, char := range text {
		if count >= MaxPreviewRunes {
			break
		}
		if char == '\n' || char == '\r' || char == '\t' {
			builder.WriteByte(' ')
		} else if char < 0x20 {
			continue
		} else {
			builder.WriteRune(char)
		}
		count++
	}
	return builder.String()
}

// BodyHash 是幂等体摘要（草案 §4.3）：sha256(canonical(text,attachments,mentions,replyTo)) 小写 hex。
// 只依赖客户端提交的引用形状（不含服务端回填的元信息），因此可在幂等查询前先算好；
// nil 与空切片归一化，避免「省略字段」与「空数组」产生不同摘要。
func BodyHash(text string, attachments []AttachmentRef, mentions []MemberRef, replyTo *ReplyTo) string {
	if attachments == nil {
		attachments = []AttachmentRef{}
	}
	if mentions == nil {
		mentions = []MemberRef{}
	}
	canonical := struct {
		Text        string          `json:"text"`
		Attachments []AttachmentRef `json:"attachments"`
		Mentions    []MemberRef     `json:"mentions"`
		ReplyTo     *ReplyTo        `json:"replyTo"`
	}{
		Text:        text,
		Attachments: attachments,
		Mentions:    mentions,
		ReplyTo:     replyTo,
	}
	payload, err := json.Marshal(canonical)
	if err != nil {
		// 结构是纯值类型，Marshal 不会失败；兜底用空摘要，避免 panic 传播。
		payload = []byte("{}")
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

// normalizeLimit 把 limit 归一化到 [1, MaxPageLimit]：<=0 用默认值，>max 返回 false。
func normalizeLimit(limit int) (int, bool) {
	if limit <= 0 {
		return DefaultPageLimit, true
	}
	if limit > MaxPageLimit {
		return 0, false
	}
	return limit, true
}

// containsMember 判断成员列表中是否存在 (kind,id)。
func containsMember(members []ConversationMember, kind, id string) bool {
	for _, member := range members {
		if member.Kind == kind && member.ID == id {
			return true
		}
	}
	return false
}
