package api

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"pod-server-go/internal/files"
)

// TestAttachmentUploadXUploadIdConcurrentDedupe 验证同账号同 key 的并发上传只落一行 pending / 一个 quota /
// 一个 blob：多个请求都拿到同一个 file/usage；额外 blob 被补偿删除。
func TestAttachmentUploadXUploadIdConcurrentDedupe(t *testing.T) {
	limiter := newUploadLimiter(time.Now, 1000, 32, time.Minute) // 隔离测 service 幂等并发，不先被默认并发2挡住
	body := []byte("concurrent-same-key-body")
	// quota 恰好只容一份 body：交错请求的配额快路径不能把已由并发同 key 请求提交的文件误报 413。
	env := newUploadAPITestEnvWith(t, func(cfg *files.Config) { cfg.QuotaBytes = int64(len(body)) }, limiter)
	token := env.account.Token
	const n = 8
	recorders := make([]*httptest.ResponseRecorder, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			recorders[idx] = env.uploadTestAttachment(t, token, "same-key.txt", "upload-key-concurrent", body)
		}(i)
	}
	wg.Wait()

	ids := map[string]struct{}{}
	for i, rec := range recorders {
		if rec.Code != http.StatusOK {
			t.Fatalf("并发同 key 第 %d 个请求应 200，实际 %d: %s", i, rec.Code, rec.Body.String())
		}
		file, _ := uploadTestFile(t, rec)
		ids[file["id"].(string)] = struct{}{}
	}
	if len(ids) != 1 {
		t.Fatalf("并发同 key 应只生成一个 file，实际 %v", ids)
	}
	usage := env.uploadTestUsage(t)
	if usage["fileCount"].(float64) != 1 || usage["usedBytes"].(float64) != float64(len(body)) {
		t.Fatalf("并发同 key 只应计量一次: %v", usage)
	}
	files, err := os.ReadDir(filepath.Join(env.dataDir, "files"))
	if err != nil {
		t.Fatalf("ReadDir files: %v", err)
	}
	if len(files) != 1 {
		t.Fatalf("并发同 key 只应保留一个 blob，实际 %d", len(files))
	}
}

// TestAttachmentUploadXUploadIdIdempotency 覆盖 Q1：可选 X-Upload-Id 的正常重放/冲突/非法 key/
// 旧客户端兼容/跨账号独立/pending 删除与已 attached 重放语义。
func TestAttachmentUploadXUploadIdIdempotency(t *testing.T) {
	env := newUploadAPITestEnv(t)
	token := env.account.Token
	body := []byte("idempotent-upload-body")
	uploadID := "upload-key-1"

	rec1 := env.uploadTestAttachment(t, token, "note.txt", uploadID, body)
	file1, usage1 := uploadTestFile(t, rec1)
	fileID1, _ := file1["id"].(string)
	if fileID1 == "" || file1["status"] != files.StatusPending || file1["name"] != "note.txt" {
		t.Fatalf("首次上传响应不符: %s", rec1.Body.String())
	}
	if usage1["fileCount"].(float64) != 1 || usage1["usedBytes"].(float64) != float64(len(body)) {
		t.Fatalf("首次 usage 不符: %v", usage1)
	}
	if exp, ok := file1["expiresAt"].(float64); !ok || exp <= 0 {
		t.Fatalf("首次上传应带 expiresAt: %v", file1["expiresAt"])
	}

	// 同 key 同内容重试：同 file/usage，不新增 quota；响应内容一致。
	rec2 := env.uploadTestAttachment(t, token, "note.txt", uploadID, body)
	file2, usage2 := uploadTestFile(t, rec2)
	if !reflect.DeepEqual(file1, file2) || !reflect.DeepEqual(usage1, usage2) {
		t.Fatalf("同 key 重放应返回同一 file/usage\nfirst: %s\nretry: %s", rec1.Body.String(), rec2.Body.String())
	}
	if got := env.uploadTestUsage(t); got["fileCount"].(float64) != 1 || got["usedBytes"].(float64) != float64(len(body)) {
		t.Fatalf("重放后 usage 被重复计量: %v", got)
	}

	// 同 key 不同文件名 / 不同长度 / 同长度不同字节 → 409 conflict, upload_id_reuse。
	for name, c := range map[string]struct {
		file string
		body []byte
	}{
		"different-name": {file: "other.txt", body: body},
		"different-len":  {file: "note.txt", body: append(append([]byte{}, body...), 'x')},
		"different-body": {file: "note.txt", body: []byte("IDEMPOTENT-UPLOAD-BODY")},
	} {
		rec := env.uploadTestAttachment(t, token, c.file, uploadID, c.body)
		if rec.Code != http.StatusConflict {
			t.Fatalf("%s: 应 409，实际 %d: %s", name, rec.Code, rec.Body.String())
		}
		payload := decodeMap(t, rec)
		details, _ := payload["details"].(map[string]any)
		if payload["code"] != "conflict" || details["reason"] != files.ReasonUploadIDReuse {
			t.Fatalf("%s: 冲突码/details 不符: %s", name, rec.Body.String())
		}
	}
	if got := env.uploadTestUsage(t); got["fileCount"].(float64) != 1 {
		t.Fatalf("冲突请求不应新增文件: %v", got)
	}
	// 冲突后原请求仍可幂等返回同一文件。
	fileAgain, _ := uploadTestFile(t, env.uploadTestAttachment(t, token, "note.txt", uploadID, body))
	if fileAgain["id"] != fileID1 {
		t.Fatalf("冲突请求不应改坏既有映射: %v", fileAgain["id"])
	}

	// 非法 X-Upload-Id：空、超长、非法字符、重复头 → 400 invalid_request。
	for _, bad := range []string{"", strings.Repeat("x", 65), "has space", "a/b"} {
		h := make(http.Header)
		h.Set("X-File-Name", "bad.txt")
		h.Set("X-Upload-Id", bad)
		rec := env.doUploadRaw(t, http.MethodPost, "/attachments", token, []byte("x"), h)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("非法 X-Upload-Id %q 应 400，实际 %d: %s", bad, rec.Code, rec.Body.String())
		}
		payload := decodeMap(t, rec)
		details, _ := payload["details"].(map[string]any)
		if payload["code"] != "invalid_request" || details["field"] != "X-Upload-Id" || details["reason"] != files.ReasonInvalidUploadID {
			t.Fatalf("非法 X-Upload-Id details 不符: %s", rec.Body.String())
		}
	}
	dup := make(http.Header)
	dup.Set("X-File-Name", "dup.txt")
	dup.Add("X-Upload-Id", "dup-key")
	dup.Add("X-Upload-Id", "dup-key")
	recDup := env.doUploadRaw(t, http.MethodPost, "/attachments", token, []byte("x"), dup)
	if recDup.Code != http.StatusBadRequest {
		t.Fatalf("重复 X-Upload-Id 应 400，实际 %d: %s", recDup.Code, recDup.Body.String())
	}
	dupDetails, _ := decodeMap(t, recDup)["details"].(map[string]any)
	if dupDetails["reason"] != files.ReasonDuplicateUploadIDHeader || dupDetails["field"] != "X-Upload-Id" {
		t.Fatalf("重复 X-Upload-Id details 不符: %s", recDup.Body.String())
	}

	// 不带 X-Upload-Id 的旧客户端：行为完全不变，同内容两次得到各自独立的 file/usage。
	recLegacyA := env.uploadTestAttachment(t, token, "legacy.txt", "", body)
	legacyA, _ := uploadTestFile(t, recLegacyA)
	recLegacyB := env.uploadTestAttachment(t, token, "legacy.txt", "", body)
	legacyB, _ := uploadTestFile(t, recLegacyB)
	if legacyA["id"] == legacyB["id"] {
		t.Fatalf("无 X-Upload-Id 的两次上传应各自独立，不应去重: %v", legacyA["id"])
	}
	if got := env.uploadTestUsage(t); got["fileCount"].(float64) != 3 {
		t.Fatalf("旧客户端后 fileCount=3，实际 %v", got["fileCount"])
	}

	// 幂等域按账号隔离：另一账号可独立使用同一个 uploadId。
	other := env.registerAccount(t, "upload-id-other")
	recOther := env.uploadTestAttachment(t, other.Token, "note.txt", uploadID, body)
	otherFile, otherUsage := uploadTestFile(t, recOther)
	if otherFile["id"] == fileID1 {
		t.Fatalf("跨账号同 key 不应命中彼此附件: %v", otherFile["id"])
	}
	if otherUsage["fileCount"].(float64) != 1 {
		t.Fatalf("另一账号 usage 应为 1: %v", otherUsage)
	}

	// pending 被 DELETE 后同 key 重放 → 404 not_found details.reason=deleted（客户端应换新 key）。
	recDel := env.uploadTestAttachment(t, token, "will-delete.txt", "upload-key-del", body)
	delFile, _ := uploadTestFile(t, recDel)
	delID := delFile["id"].(string)
	if delRec := env.doJSON(t, http.MethodDelete, "/attachments/"+delID, nil, bearer(token)); delRec.Code != http.StatusOK {
		t.Fatalf("DELETE pending 应 200: %d %s", delRec.Code, delRec.Body.String())
	}
	recDelReplay := env.uploadTestAttachment(t, token, "will-delete.txt", "upload-key-del", body)
	if recDelReplay.Code != http.StatusNotFound {
		t.Fatalf("已删除 key 重放应 404，实际 %d: %s", recDelReplay.Code, recDelReplay.Body.String())
	}
	delPayload := decodeMap(t, recDelReplay)
	delDetails, _ := delPayload["details"].(map[string]any)
	if delPayload["code"] != "not_found" || delDetails["reason"] != files.ReasonDeleted || delDetails["resource"] != files.ResourceAttachment {
		t.Fatalf("已删除 key 重放 details 不符: %s", recDelReplay.Body.String())
	}

	// 空 text + 附件发送（绑定）后同 key 重放：不再返回 pending → 409 conflict upload_id_reuse。
	recBind := env.uploadTestAttachment(t, token, "bound.txt", "upload-key-bind", body)
	bindFile, _ := uploadTestFile(t, recBind)
	bindID := bindFile["id"].(string)
	convRec := env.doJSON(t, http.MethodPost, "/conversations", map[string]any{"type": "dm_agent", "agentId": env.a1}, bearer(token))
	if convRec.Code != http.StatusOK {
		t.Fatalf("建 dm_agent 失败: %d %s", convRec.Code, convRec.Body.String())
	}
	convID := decodeMap(t, convRec)["conversation"].(map[string]any)["conversationId"].(string)
	sendRec := env.doJSON(t, http.MethodPost, "/conversations/"+convID+"/messages", map[string]any{
		"clientMsgId": "upload-id-bind-1", "text": "",
		"attachments": []any{map[string]any{"kind": "chat", "id": bindID}},
	}, bearer(token))
	if sendRec.Code != http.StatusOK {
		t.Fatalf("空 text 带附件发送应 200: %d %s", sendRec.Code, sendRec.Body.String())
	}
	recBindReplay := env.uploadTestAttachment(t, token, "bound.txt", "upload-key-bind", body)
	if recBindReplay.Code != http.StatusConflict {
		t.Fatalf("attached 后 key 重放应 409，实际 %d: %s", recBindReplay.Code, recBindReplay.Body.String())
	}
	bindPayload := decodeMap(t, recBindReplay)
	bindDetails, _ := bindPayload["details"].(map[string]any)
	if bindPayload["code"] != "conflict" || bindDetails["reason"] != files.ReasonUploadIDReuse {
		t.Fatalf("attached 后重放 details 不符: %s", recBindReplay.Body.String())
	}
}

// TestAttachmentUploadXUploadIdExpiredReplay 覆盖 pending TTL 到期（GC 尚未标记 deleted）时同 key
// 重放 → 404 expired；换成新 uploadId 可重新上传。
func TestAttachmentUploadXUploadIdExpiredReplay(t *testing.T) {
	now := time.Now()
	var clockNow = now
	env := newUploadAPITestEnvWith(t, func(cfg *files.Config) {
		cfg.PendingTTL = time.Minute
		cfg.Now = func() time.Time { return clockNow }
	}, nil)
	token := env.account.Token
	body := []byte("expires-soon")
	rec := env.uploadTestAttachment(t, token, "expired.txt", "upload-key-exp", body)
	file, _ := uploadTestFile(t, rec)
	expiresAt := int64(file["expiresAt"].(float64))
	if expiresAt <= 0 {
		t.Fatal("expiresAt 应 >0")
	}
	clockNow = time.UnixMilli(expiresAt + 1)
	replay := env.uploadTestAttachment(t, token, "expired.txt", "upload-key-exp", body)
	if replay.Code != http.StatusNotFound {
		t.Fatalf("TTL 到期后同 key 重放应 404，实际 %d: %s", replay.Code, replay.Body.String())
	}
	payload := decodeMap(t, replay)
	details, _ := payload["details"].(map[string]any)
	if payload["code"] != "not_found" || details["reason"] != files.ReasonExpired || details["resource"] != files.ResourceAttachment {
		t.Fatalf("过期重放 details 不符: %s", replay.Body.String())
	}
	// 客户端换新 key 后可重新上传。
	freshRec := env.uploadTestAttachment(t, token, "expired.txt", "upload-key-exp-new", body)
	if freshRec.Code != http.StatusOK {
		t.Fatalf("换新 key 应可重新上传: %d %s", freshRec.Code, freshRec.Body.String())
	}
}
