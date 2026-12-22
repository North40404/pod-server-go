package files

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
)

// 本文件是 POST /attachments 可选 X-Upload-Id 幂等（attachment-send-contract v0 §5.1/Q1）的纯函数：
//   - key 形状：1–64 个 [A-Za-z0-9_-]；
//   - 指纹：decoded filename + declared length + 全量 body 的 sha256（同 key 不同请求内容 → 409）；
//   - 过期/删除/已绑定重放的状态判定由 Service.Upload 用 uploadReplayState 映射。

// ValidUploadID 校验 X-Upload-Id：1–64 个 [A-Za-z0-9_-]。
func ValidUploadID(id string) bool {
	if len(id) < 1 || len(id) > 64 {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-', c == '_':
		default:
			return false
		}
	}
	return true
}

// uploadFingerprint 是幂等冲突的请求内容指纹：decoded raw filename、声明长度、全量 body sha256。
// 用长度前缀防止字段拼接歧义；客户端重试同一 logical upload（同字节同文件名）应得到同一指纹。
func uploadFingerprint(rawName string, declared int64, bodyDigest []byte) string {
	h := sha256.New()
	_, _ = io.WriteString(h, "pod-attachment-upload-v1\x00")
	_, _ = fmt.Fprintf(h, "%d:", len(rawName))
	_, _ = io.WriteString(h, rawName)
	_, _ = fmt.Fprintf(h, "\x00%d\x00", declared)
	_, _ = h.Write(bodyDigest)
	return hex.EncodeToString(h.Sum(nil))
}

// digestUploadBody 读取并校验 declared 个字节，返回全量 body 的 sha256（不落盘；仅幂等重放时使用）。
// 实收不足/超出声明 → 400 invalid_request content_length_mismatch（与 writePart 同口径）。
func digestUploadBody(body io.Reader, declared int64) ([]byte, error) {
	h := sha256.New()
	written, err := io.Copy(h, io.LimitReader(body, declared+1))
	if err != nil {
		return nil, fmt.Errorf("files: 接收上传字节: %w", err)
	}
	if written != declared {
		return nil, &InvalidRequestError{Field: "body", Reason: ReasonContentLengthMismatch}
	}
	return h.Sum(nil), nil
}

// uploadReplayState 判断命中的已有上传是否仍可作为 pending 重放返回：
//   - deleted_at 非空 → 404 not_found reason=deleted（旧 key 已不可用，客户端需新 key）；
//   - pending 已到 TTL（GC 前先按 expires_at 判）→ 404 not_found reason=expired；
//   - 已 attached（已绑定/已消耗）→ 409 conflict reason=upload_id_reuse（不再返回 pending 响应）；
//   - 其它返回 nil（可继续比对请求指纹）。
func uploadReplayState(existing *Attachment, nowMS int64) error {
	if existing == nil {
		return nil
	}
	if existing.DeletedAt != nil {
		return notFound(ReasonDeleted)
	}
	if existing.Status == StatusAttached {
		return &ConflictError{Reason: ReasonUploadIDReuse}
	}
	if existing.ExpiresAt == nil || nowMS >= *existing.ExpiresAt {
		return notFound(ReasonExpired)
	}
	return nil
}
