// 本文件实现文件名解码/清洗与 mime 推导（草案 §9.1、P6 分册 §3.2/§3.3、S5 §3.1 步 2）。
//
// 规则与 v3 基线（dsh-podchat-server/src/files.js:81-95）一致，并按 v4 补齐：
//   - X-File-Name 是 UTF-8 的 percent-encoding，服务端只解码一次；非法编码按原文处理；
//   - 按 / 与 \ 取最后一段（兼容各平台客户端上传的路径）；
//   - 控制字符与 <>:"/\|?* 替换为 _；trim；截断到 200 个 Unicode 字符且 UTF-8 ≤800 字节；
//   - 清洗结果为空则回退 'file'；清洗结果只用于显示与响应回显，永不参与磁盘路径。
package files

import (
	"net/url"
	"path"
	"strings"
)

// 文件名字符限制（草案 §9.4：≤200 字符；S5 §3.2：UTF-8 ≤800 字节）。
const (
	maxFileNameRunes = 200
	maxFileNameBytes = 800
)

// fallbackFileName 是清洗后为空时的回退名（草案 §9.1）。
const fallbackFileName = "file"

// invalidFileNameRunes 是必须替换为下划线的字符集合（Windows 保留字符 + 路径分隔符）。
const invalidFileNameRunes = `<>:"/\|?*`

// DecodeFileName 对 X-File-Name 做一次客户端无关的 percent-decoding。
// 解码失败（客户端直接发原文）按原文处理，不报错（兼容 v3 行为）。
func DecodeFileName(raw string) string {
	decoded, err := url.PathUnescape(raw)
	if err != nil {
		return raw
	}
	return decoded
}

// SanitizeFileName 清洗上传文件名（草案 §9.1）：
// 取最后一段 → 替换控制字符与保留字符 → trim → 截断 200 字符/800 字节 → 空则 'file'。
func SanitizeFileName(raw string) string {
	name := strings.TrimSpace(raw)
	// 先去掉尾部分隔符（"a/" → "a"），再取最后一段，避免 "a/" 被清成空名。
	name = strings.TrimRight(name, `/\`)
	if index := strings.LastIndexAny(name, `/\`); index >= 0 {
		name = name[index+1:]
	}

	var builder strings.Builder
	builder.Grow(len(name))
	for _, char := range name {
		switch {
		case char < 0x20, char == 0x7f, strings.ContainsRune(invalidFileNameRunes, char):
			builder.WriteRune('_')
		default:
			builder.WriteRune(char)
		}
	}

	cleaned := strings.TrimSpace(builder.String())
	if cleaned == "" {
		return fallbackFileName
	}
	return truncateFileName(cleaned)
}

// truncateFileName 把文件名截断到 ≤200 个 Unicode 字符且 UTF-8 ≤800 字节。
func truncateFileName(name string) string {
	if utf8Len(name) <= maxFileNameBytes && runeLen(name) <= maxFileNameRunes {
		return name
	}
	runes := []rune(name)
	if len(runes) > maxFileNameRunes {
		runes = runes[:maxFileNameRunes]
	}
	truncated := strings.TrimSpace(string(runes))
	for len(truncated) > maxFileNameBytes && len(runes) > 0 {
		runes = runes[:len(runes)-1]
		truncated = strings.TrimSpace(string(runes))
	}
	if truncated == "" {
		return fallbackFileName
	}
	return truncated
}

// runeLen 返回 Unicode 码点个数（避免引入 utf8.RuneCountInString 的额外 import 语义差异）。
func runeLen(value string) int {
	count := 0
	for range value {
		count++
	}
	return count
}

// utf8Len 返回 UTF-8 字节长度。
func utf8Len(value string) int {
	return len(value)
}

// mimeByExtension 是扩展名白名单（沿用 v3 files.js:32-68；未知扩展名给 octet-stream）。
// 不信任请求 Content-Type：上传方不能决定别人怎么解析这个文件（草案 §9.1/§3.3）。
var mimeByExtension = map[string]string{
	".txt":  "text/plain; charset=utf-8",
	".md":   "text/markdown; charset=utf-8",
	".csv":  "text/csv; charset=utf-8",
	".json": "application/json; charset=utf-8",
	".html": "text/html; charset=utf-8",
	".css":  "text/css; charset=utf-8",
	".js":   "text/javascript; charset=utf-8",
	".log":  "text/plain; charset=utf-8",
	".png":  "image/png",
	".jpg":  "image/jpeg",
	".jpeg": "image/jpeg",
	".gif":  "image/gif",
	".webp": "image/webp",
	".bmp":  "image/bmp",
	".svg":  "image/svg+xml",
	".ico":  "image/x-icon",
	".pdf":  "application/pdf",
	".zip":  "application/zip",
	".gz":   "application/gzip",
	".7z":   "application/x-7z-compressed",
	".apk":  "application/vnd.android.package-archive",
	".mp3":  "audio/mpeg",
	".m4a":  "audio/mp4",
	".ogg":  "audio/ogg",
	".wav":  "audio/wav",
	".flac": "audio/flac",
	".mp4":  "video/mp4",
	".webm": "video/webm",
	".mov":  "video/quicktime",
	".doc":  "application/msword",
	".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
	".xls":  "application/vnd.ms-excel",
	".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
	".ppt":  "application/vnd.ms-powerpoint",
	".pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
}

// MIMEOf 按扩展名白名单推导存储 mime；未知扩展名返回 application/octet-stream。
func MIMEOf(name string) string {
	extension := strings.ToLower(path.Ext(name))
	if mime, ok := mimeByExtension[extension]; ok {
		return mime
	}
	return "application/octet-stream"
}

// ValidateRefs 校验发送消息请求里的附件引用集合（草案 §9.2 绑定契约 1/2/4）：
// kind 合法、id 形状合法、同一消息内不重复、数量 ≤maxPerMessage、语音时长范围合法。
//
// 该函数由消息域在开写事务前调用；资源存在性/属主/状态校验由 BindChat 在事务内完成
// （需要读取 pending 状态，必须与消息落库同事务，见 S2 §6.1）。maxPerMessage ≤0 时用默认 10。
func ValidateRefs(refs []Ref, maxPerMessage int) error {
	if maxPerMessage <= 0 {
		maxPerMessage = DefaultMaxAttachmentsPerMessage
	}
	if len(refs) > maxPerMessage {
		return &InvalidRequestError{Field: "attachments", Reason: ReasonTooManyAttachments}
	}

	seen := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		switch ref.Kind {
		case KindChat, KindDrive:
		default:
			return &InvalidRequestError{Field: "attachments", Reason: ReasonInvalidAttachmentKind}
		}
		if !ValidID(ref.ID) {
			return &InvalidRequestError{Field: "attachments", Reason: ReasonInvalidAttachmentID}
		}
		// 聊天附件与网盘不共享命名空间（草案 §9.1），去重键必须带 kind。
		key := ref.Kind + ":" + ref.ID
		if _, duplicated := seen[key]; duplicated {
			return &InvalidRequestError{Field: "attachments", Reason: ReasonDuplicateAttachment}
		}
		seen[key] = struct{}{}

		if ref.DurationMS == nil {
			continue
		}
		if ref.Kind != KindChat {
			return &InvalidRequestError{Field: "attachments", Reason: ReasonInvalidDuration}
		}
		if *ref.DurationMS < 0 || *ref.DurationMS > MaxDurationMS {
			return &InvalidRequestError{Field: "attachments", Reason: ReasonInvalidDuration}
		}
	}
	return nil
}
