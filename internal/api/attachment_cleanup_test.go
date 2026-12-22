package api

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"pod-server-go/internal/files"
)

func cleanupCheckUsage(t *testing.T, label string, usage map[string]any, wantUsed, wantQuota, wantCount int64) {
	t.Helper()
	if usage == nil {
		t.Fatalf("%s: usage 缺失", label)
	}
	gotUsed, _ := usage["usedBytes"].(float64)
	gotQuota, _ := usage["quotaBytes"].(float64)
	gotCount, _ := usage["fileCount"].(float64)
	if int64(gotUsed) != wantUsed || int64(gotQuota) != wantQuota || int64(gotCount) != wantCount {
		t.Fatalf("%s: usage=%v want used=%d quota=%d count=%d", label, usage, wantUsed, wantQuota, wantCount)
	}
}

func cleanupAssertNoAuthAndHarness403(t *testing.T, env *uploadAPITestEnv) {
	t.Helper()
	cases := []struct {
		name, method, path string
		body               any
	}{
		{"GET no token", http.MethodGet, "/attachments/cleanup-preview", nil},
		{"POST no token", http.MethodPost, "/attachments/cleanup", map[string]any{"scope": "all"}},
	}
	for _, c := range cases {
		rec := env.doJSON(t, c.method, c.path, c.body, nil)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s: 应 401，实际 %d: %s", c.name, rec.Code, rec.Body.String())
		}
	}
	for _, c := range cases {
		rec := env.doJSON(t, c.method, c.path, c.body, bearer(env.harnessToken))
		if rec.Code != http.StatusForbidden {
			t.Fatalf("%s harness: 应 403，实际 %d: %s", c.name, rec.Code, rec.Body.String())
		}
		if code, _ := decodeMap(t, rec)["code"].(string); code != "forbidden_role" {
			t.Fatalf("%s harness: code 应 forbidden_role: %s", c.name, rec.Body.String())
		}
	}
}

// TestAttachmentCleanupPreviewBucketsEligibilityAndValidation 覆盖 preview：
// cutoff 精确 = serverNow-7d；created_at=cutoff 归 within；三桶固定顺序与值；pending/deleted/其它账号
// 不计入 buckets，但 usage 含 pending；app-only 无 token 401 / harness 403；未知 scope 400 且零副作用。
func TestAttachmentCleanupPreviewBucketsEligibilityAndValidation(t *testing.T) {
	baseNow := time.Now()
	env := newUploadAPITestEnvWith(t, func(cfg *files.Config) {
		cfg.PendingTTL = time.Hour
		cfg.Now = func() time.Time { return baseNow }
	}, nil)
	token := env.account.Token
	raw := cleanupOpenRaw(t, env)
	convID := cleanupCreateConversation(t, env, token)
	cutoffAt := files.CleanupCutoffAt(baseNow.UnixMilli())
	quota := int64(env.fileCfg.QuotaBytes)

	// 空账号 preview：空集合必须 0，usage 也 0。
	other := env.registerAccount(t, "cleanup-preview-other")
	empty := cleanupPreviewHTTP(t, env, other.Token)
	if int64(empty["cutoffAt"].(float64)) != cutoffAt {
		t.Fatalf("空账号 preview cutoffAt=%v want %d", empty["cutoffAt"], cutoffAt)
	}
	for _, scope := range []string{files.CleanupScopeOlderThan7d, files.CleanupScopeWithin7d, files.CleanupScopeAll} {
		count, bytesValue := cleanupBucketValue(t, empty, scope)
		if count != 0 || bytesValue != 0 {
			t.Fatalf("空账号 %s bucket=%d/%d want 0/0", scope, count, bytesValue)
		}
	}
	cleanupCheckUsage(t, "empty preview", empty["usage"].(map[string]any), 0, quota, 0)

	// old: created_at = cutoff-1；boundary: created_at = cutoff（应归 within）；within: 上传默认 created_at=baseNow。
	oldID := cleanupUploadFile(t, env, token, "cleanup-old.txt", bytes.Repeat([]byte("o"), 101))
	cleanupSetCreatedAt(t, raw, oldID, cutoffAt-1)
	cleanupBindFile(t, env, token, convID, "cleanup-preview-old", oldID)

	boundaryID := cleanupUploadFile(t, env, token, "cleanup-boundary.txt", bytes.Repeat([]byte("b"), 203))
	cleanupSetCreatedAt(t, raw, boundaryID, cutoffAt)
	cleanupBindFile(t, env, token, convID, "cleanup-preview-boundary", boundaryID)

	withinID := cleanupUploadFile(t, env, token, "cleanup-within.txt", bytes.Repeat([]byte("w"), 307))
	cleanupBindFile(t, env, token, convID, "cleanup-preview-within", withinID)

	// pending：不进入任何 bucket，但计入 usage。
	pendingID := cleanupUploadFile(t, env, token, "cleanup-pending.txt", bytes.Repeat([]byte("p"), 409))
	_ = pendingID

	// 已 deleted 的 attached 行：不进入 buckets/usage（这里是为验证 eligibility 的测试夹具状态）。
	deletedID := cleanupUploadFile(t, env, token, "cleanup-deleted.txt", bytes.Repeat([]byte("d"), 503))
	cleanupBindFile(t, env, token, convID, "cleanup-preview-deleted", deletedID)
	cleanupExec(t, raw, `UPDATE files SET deleted_at = ? WHERE id = ?`, baseNow.UnixMilli(), deletedID)

	// 另一账号的存活附件不应泄漏进本账号 preview。
	otherFileID := cleanupUploadFile(t, env, other.Token, "cleanup-other.txt", bytes.Repeat([]byte("x"), 700))
	_ = otherFileID

	preview := cleanupPreviewHTTP(t, env, token)
	if got := int64(preview["cutoffAt"].(float64)); got != cutoffAt {
		t.Fatalf("preview cutoffAt=%d want %d（serverNow-7d）", got, cutoffAt)
	}
	if count, bytesValue := cleanupBucketValue(t, preview, files.CleanupScopeOlderThan7d); count != 1 || bytesValue != 101 {
		t.Fatalf("older_than_7d=%d/%d want 1/101", count, bytesValue)
	}
	if count, bytesValue := cleanupBucketValue(t, preview, files.CleanupScopeWithin7d); count != 2 || bytesValue != 510 {
		t.Fatalf("within_7d=%d/%d want 2/510（boundary=cutoff 应归 within）", count, bytesValue)
	}
	if count, bytesValue := cleanupBucketValue(t, preview, files.CleanupScopeAll); count != 3 || bytesValue != 611 {
		t.Fatalf("all=%d/%d want 3/611", count, bytesValue)
	}
	// usage = 全部 deleted_at IS NULL（含 pending 409、不含 deleted 503 / 另一账号699）
	cleanupCheckUsage(t, "preview usage", preview["usage"].(map[string]any), 1020, quota, 4)
	usageLive := env.uploadTestUsage(t)
	if !reflect.DeepEqual(preview["usage"], usageLive) {
		t.Fatalf("preview usage 应实时等于 GET /attachments/usage: preview=%v live=%v", preview["usage"], usageLive)
	}
	if preview["usage"].(map[string]any)["usedBytes"].(float64) == 611 {
		t.Fatal("preview usage 不能等于 all bucket（pending 存在时应含 pending）")
	}

	// app-only：无 token 401、harness 403；两个路由都测（路由层 appOnly + handler 兜底）。
	cleanupAssertNoAuthAndHarness403(t, env)

	// 未知/不精确 scope：400 invalid_request，details.field=scope/reason=invalid_scope，且不能改任何东西。
	for _, bad := range []string{"bogus", "older_than_7d ", "ALL", ""} {
		rec := env.doJSON(t, http.MethodPost, "/attachments/cleanup", map[string]any{"scope": bad}, bearer(token))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("未知 scope %q 应 400，实际 %d: %s", bad, rec.Code, rec.Body.String())
		}
		payload := decodeMap(t, rec)
		details, _ := payload["details"].(map[string]any)
		if payload["code"] != "invalid_request" || details["field"] != "scope" || details["reason"] != files.ReasonInvalidScope {
			t.Fatalf("未知 scope %q details 不符: %s", bad, rec.Body.String())
		}
	}
	missing := env.doJSON(t, http.MethodPost, "/attachments/cleanup", map[string]any{}, bearer(token))
	if missing.Code != http.StatusBadRequest {
		t.Fatalf("缺 scope 应 400: %d %s", missing.Code, missing.Body.String())
	}
	missingDetails, _ := decodeMap(t, missing)["details"].(map[string]any)
	if missingDetails["field"] != "scope" || missingDetails["reason"] != files.ReasonInvalidScope {
		t.Fatalf("缺 scope details 不符: %s", missing.Body.String())
	}

	// 以上 401/403/400 尝试都必须无副作用；fixed clock 下 cutoffAt 也应保持不变。
	after := cleanupPreviewHTTP(t, env, token)
	if !reflect.DeepEqual(preview, after) {
		t.Fatalf("app-only/未知 scope 后 preview 不应变化\nbefore=%v\nafter=%v", preview, after)
	}
	if cleanupScalarInt(t, raw, `SELECT COUNT(*) FROM files WHERE id IN (?, ?, ?) AND deleted_at IS NULL`, oldID, boundaryID, withinID) != 3 {
		t.Fatal("无效 cleanup 请求不应 soft-delete 任何文件")
	}

	// all 清理覆盖 old+boundary+within 的并集（3 个/611B），pending(409B) 与已 deleted 永远不清。
	allRec := env.doJSON(t, http.MethodPost, "/attachments/cleanup", map[string]any{"scope": files.CleanupScopeAll}, bearer(token))
	if allRec.Code != http.StatusOK {
		t.Fatalf("cleanup all 应 200: %d %s", allRec.Code, allRec.Body.String())
	}
	allPayload := decodeMap(t, allRec)
	if allPayload["scope"] != files.CleanupScopeAll || int64(allPayload["removedFiles"].(float64)) != 3 || int64(allPayload["removedBytes"].(float64)) != 611 {
		t.Fatalf("cleanup all 应清 old+within 共 3/611: %s", allRec.Body.String())
	}
	usageAfterAll := env.uploadTestUsage(t)
	cleanupCheckUsage(t, "after all mixed usage", usageAfterAll, 409, quota, 1)
	if !reflect.DeepEqual(allPayload["usage"], usageAfterAll) {
		t.Fatalf("cleanup all 响应 usage 应等于 live usage")
	}
	if cleanupDeletedAtSet(t, raw, pendingID) {
		t.Fatal("cleanup all 不应清 pending")
	}
	previewAfterAll := cleanupPreviewHTTP(t, env, token)
	for _, scope := range []string{files.CleanupScopeOlderThan7d, files.CleanupScopeWithin7d, files.CleanupScopeAll} {
		if count, bytesValue := cleanupBucketValue(t, previewAfterAll, scope); count != 0 || bytesValue != 0 {
			t.Fatalf("cleanup all 后 %s bucket 应0，实际 %d/%d", scope, count, bytesValue)
		}
	}
	cleanupCheckUsage(t, "preview after all mixed", previewAfterAll["usage"].(map[string]any), 409, quota, 1)
}

// TestAttachmentCleanupOlderWithinScopesAndImmutability 覆盖 cleanup 的核心不可变断言：
// older 只清 created_at<cutoff；状态前的 messages/message_attachments/ref_count 完全不变；
// 只改 files.deleted_at；blob 删除；下载 404；usage 精确下降；重复幂等；within 边界与 pending 保留。
func TestAttachmentCleanupOlderWithinScopesAndImmutability(t *testing.T) {
	baseNow := time.Now()
	env := newUploadAPITestEnvWith(t, func(cfg *files.Config) {
		cfg.PendingTTL = time.Hour
		cfg.Now = func() time.Time { return baseNow }
	}, nil)
	token := env.account.Token
	raw := cleanupOpenRaw(t, env)
	convID := cleanupCreateConversation(t, env, token)
	cutoffAt := files.CleanupCutoffAt(baseNow.UnixMilli())
	quota := int64(env.fileCfg.QuotaBytes)

	sizes := map[string]int{"oldA": 111, "oldB": 222, "boundary": 444, "within": 333, "pending": 555}
	oldA := cleanupUploadFile(t, env, token, "cleanup-old-a.bin", bytes.Repeat([]byte("a"), sizes["oldA"]))
	oldB := cleanupUploadFile(t, env, token, "cleanup-old-b.bin", bytes.Repeat([]byte("b"), sizes["oldB"]))
	boundary := cleanupUploadFile(t, env, token, "cleanup-boundary.bin", bytes.Repeat([]byte("c"), sizes["boundary"]))
	within := cleanupUploadFile(t, env, token, "cleanup-within.bin", bytes.Repeat([]byte("w"), sizes["within"]))
	pending := cleanupUploadFile(t, env, token, "cleanup-pending.bin", bytes.Repeat([]byte("p"), sizes["pending"]))
	cleanupSetCreatedAt(t, raw, oldA, cutoffAt-2)
	cleanupSetCreatedAt(t, raw, oldB, cutoffAt-1)
	cleanupSetCreatedAt(t, raw, boundary, cutoffAt)
	cleanupBindFile(t, env, token, convID, "cleanup-scope-old-a", oldA)
	cleanupBindFile(t, env, token, convID, "cleanup-scope-old-b", oldB)
	cleanupBindFile(t, env, token, convID, "cleanup-scope-boundary", boundary)
	cleanupBindFile(t, env, token, convID, "cleanup-scope-within", within)

	usageBefore := env.uploadTestUsage(t)
	cleanupCheckUsage(t, "before usage", usageBefore, 1665, quota, 5)
	messagesBefore := cleanupMessagesDump(t, raw)
	linksBefore := cleanupLinksDump(t, raw)
	if len(messagesBefore) != 4 || len(linksBefore) != 4 {
		t.Fatalf("setup 应有4条消息/4引用，messages=%d links=%d", len(messagesBefore), len(linksBefore))
	}
	allIDs := []string{oldA, oldB, boundary, within, pending}
	statesBefore := map[string]string{}
	for _, id := range allIDs {
		statesBefore[id] = cleanupFileState(t, raw, id)
	}
	for _, id := range []string{oldA, oldB, boundary, within} {
		if cleanupScalarInt(t, raw, `SELECT ref_count FROM files WHERE id = ?`, id) != 1 {
			t.Fatalf("绑定后 %s ref_count 应=1", id)
		}
		if _, err := os.Stat(filepath.Join(env.dataDir, "files", id)); err != nil {
			t.Fatalf("清理前 blob 应存在 %s: %v", id, err)
		}
	}

	// --- older_than_7d：只清 oldA+oldB (111+222)。 ---
	recOlder := env.doJSON(t, http.MethodPost, "/attachments/cleanup", map[string]any{"scope": files.CleanupScopeOlderThan7d}, bearer(token))
	if recOlder.Code != http.StatusOK {
		t.Fatalf("cleanup older 应 200，实际 %d: %s", recOlder.Code, recOlder.Body.String())
	}
	olderPayload := decodeMap(t, recOlder)
	if olderPayload["ok"] != true || olderPayload["scope"] != files.CleanupScopeOlderThan7d ||
		int64(olderPayload["removedFiles"].(float64)) != 2 || int64(olderPayload["removedBytes"].(float64)) != 333 {
		t.Fatalf("cleanup older 响应不符: %s", recOlder.Body.String())
	}
	usageAfterOlder := env.uploadTestUsage(t)
	cleanupCheckUsage(t, "after older live usage", usageAfterOlder, 1332, quota, 3)
	if !reflect.DeepEqual(olderPayload["usage"], usageAfterOlder) {
		t.Fatalf("cleanup older 响应 usage 应等于实时 GET usage: resp=%v live=%v", olderPayload["usage"], usageAfterOlder)
	}
	for _, id := range []string{oldA, oldB} {
		if !cleanupDeletedAtSet(t, raw, id) {
			t.Fatalf("older 目标 %s deleted_at 应非空", id)
		}
		if got := cleanupFileState(t, raw, id); got != statesBefore[id] {
			t.Fatalf("cleanup 只能改 deleted_at，%s 其它列被改: before=%s after=%s", id, statesBefore[id], got)
		}
		if _, err := os.Stat(filepath.Join(env.dataDir, "files", id)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("older 目标 %s blob 应已删除，stat err=%v", id, err)
		}
	}
	for _, id := range []string{boundary, within, pending} {
		if cleanupDeletedAtSet(t, raw, id) {
			t.Fatalf("非 older 目标 %s 不应被标删", id)
		}
		if got := cleanupFileState(t, raw, id); got != statesBefore[id] {
			t.Fatalf("非目标 %s 的 files 状态被改", id)
		}
	}
	if !reflect.DeepEqual(messagesBefore, cleanupMessagesDump(t, raw)) {
		t.Fatal("cleanup older 改动了 messages（必须完全不变）")
	}
	if !reflect.DeepEqual(linksBefore, cleanupLinksDump(t, raw)) {
		t.Fatal("cleanup older 改动了 message_attachments（必须完全不变）")
	}
	if got := cleanupScalarInt(t, raw, `SELECT COUNT(*) FROM message_attachments WHERE kind='chat' AND file_id IN (?, ?)`, oldA, oldB); got != 2 {
		t.Fatalf("cleanup 后 old 的 message_attachments 应仍为2，实际 %d", got)
	}
	if got := cleanupScalarInt(t, raw, `SELECT ref_count FROM files WHERE id = ?`, oldA); got != 1 {
		t.Fatalf("cleanup 后 oldA ref_count 应不变=1，实际 %d", got)
	}
	// 旧消息附件卡仍在（attachments_json 仍含 file id），但下载已 404 deleted。
	if got := cleanupScalarInt(t, raw, `SELECT COUNT(*) FROM messages WHERE conversation_id = ? AND attachments_json LIKE ?`, convID, "%"+oldA+"%"); got != 1 {
		t.Fatalf("旧消息的 attachments_json 应保留 oldA 引用，实际 %d", got)
	}
	dl := cleanupDownload(t, env, token, oldA)
	if dl.Code != http.StatusNotFound {
		t.Fatalf("清理后 download 应 404，实际 %d: %s", dl.Code, dl.Body.String())
	}
	dlPayload := decodeMap(t, dl)
	dlDetails, _ := dlPayload["details"].(map[string]any)
	if dlPayload["code"] != "not_found" || dlDetails["resource"] != files.ResourceAttachment || dlDetails["reason"] != files.ReasonDeleted {
		t.Fatalf("清理后 download 404 details 不符: %s", dl.Body.String())
	}

	previewAfterOlder := cleanupPreviewHTTP(t, env, token)
	if count, bytesValue := cleanupBucketValue(t, previewAfterOlder, files.CleanupScopeOlderThan7d); count != 0 || bytesValue != 0 {
		t.Fatalf("older 清理后 old bucket 应为0: %d/%d", count, bytesValue)
	}
	if count, bytesValue := cleanupBucketValue(t, previewAfterOlder, files.CleanupScopeWithin7d); count != 2 || bytesValue != 777 {
		t.Fatalf("older 清理后 within bucket 应2/777: %d/%d", count, bytesValue)
	}
	if count, bytesValue := cleanupBucketValue(t, previewAfterOlder, files.CleanupScopeAll); count != 2 || bytesValue != 777 {
		t.Fatalf("older 清理后 all bucket 应2/777: %d/%d", count, bytesValue)
	}
	if !reflect.DeepEqual(previewAfterOlder["usage"], usageAfterOlder) {
		t.Fatalf("preview usage 应与 live usage 一致")
	}

	// 重复 older → 0/0 且 usage 不变；preview 不变。
	beforeRepeat := cleanupPreviewHTTP(t, env, token)
	repeat := env.doJSON(t, http.MethodPost, "/attachments/cleanup", map[string]any{"scope": files.CleanupScopeOlderThan7d}, bearer(token))
	if repeat.Code != http.StatusOK {
		t.Fatalf("重复 older 应 200: %d %s", repeat.Code, repeat.Body.String())
	}
	repeatPayload := decodeMap(t, repeat)
	if int64(repeatPayload["removedFiles"].(float64)) != 0 || int64(repeatPayload["removedBytes"].(float64)) != 0 {
		t.Fatalf("重复 older 应 removed=0/0: %s", repeat.Body.String())
	}
	if !reflect.DeepEqual(repeatPayload["usage"], usageAfterOlder) {
		t.Fatalf("重复 older usage 不应变: %v", repeatPayload["usage"])
	}
	if !reflect.DeepEqual(beforeRepeat, cleanupPreviewHTTP(t, env, token)) {
		t.Fatal("重复 older 后 preview 不应变")
	}

	// --- within_7d：boundary(created_at=cutoff)+within，清理后只剩 pending（usage 555，但 buckets 全0）。 ---
	recWithin := env.doJSON(t, http.MethodPost, "/attachments/cleanup", map[string]any{"scope": files.CleanupScopeWithin7d}, bearer(token))
	if recWithin.Code != http.StatusOK {
		t.Fatalf("cleanup within 应 200: %d %s", recWithin.Code, recWithin.Body.String())
	}
	withinPayload := decodeMap(t, recWithin)
	if withinPayload["scope"] != files.CleanupScopeWithin7d ||
		int64(withinPayload["removedFiles"].(float64)) != 2 || int64(withinPayload["removedBytes"].(float64)) != 777 {
		t.Fatalf("cleanup within 响应不符: %s", recWithin.Body.String())
	}
	usageAfterWithin := env.uploadTestUsage(t)
	cleanupCheckUsage(t, "after within live usage", usageAfterWithin, 555, quota, 1)
	if !reflect.DeepEqual(withinPayload["usage"], usageAfterWithin) {
		t.Fatalf("cleanup within 响应 usage 应等于 live usage")
	}
	if cleanupDeletedAtSet(t, raw, pending) {
		t.Fatal("cleanup all/within 都不能清 pending")
	}
	if got := cleanupFileState(t, raw, pending); got != statesBefore[pending] {
		t.Fatal("pending files 状态不应被 cleanup 改动")
	}
	if !reflect.DeepEqual(messagesBefore, cleanupMessagesDump(t, raw)) || !reflect.DeepEqual(linksBefore, cleanupLinksDump(t, raw)) {
		t.Fatal("cleanup within 后 messages/message_attachments 必须仍完全不变")
	}
	if got := cleanupScalarInt(t, raw, `SELECT ref_count FROM files WHERE id = ?`, boundary); got != 1 {
		t.Fatalf("cleanup 后 boundary ref_count 应不变=1，实际 %d", got)
	}
	previewAfterWithin := cleanupPreviewHTTP(t, env, token)
	for _, scope := range []string{files.CleanupScopeOlderThan7d, files.CleanupScopeWithin7d, files.CleanupScopeAll} {
		if count, bytesValue := cleanupBucketValue(t, previewAfterWithin, scope); count != 0 || bytesValue != 0 {
			t.Fatalf("within 清理后 %s bucket 应0，实际 %d/%d", scope, count, bytesValue)
		}
	}
	// usage 仍含 pending 555：preview usage == live usage，且大于全 0 的 buckets 之和（契约 §7）。
	cleanupCheckUsage(t, "preview after within", previewAfterWithin["usage"].(map[string]any), 555, quota, 1)
	if !reflect.DeepEqual(previewAfterWithin["usage"], usageAfterWithin) {
		t.Fatalf("preview usage 应实时（含 pending）并与 live 一致")
	}
	pendingDl := cleanupDownload(t, env, token, pending)
	if pendingDl.Code != http.StatusOK || pendingDl.Body.Len() != sizes["pending"] {
		t.Fatalf("pending 应保留可下载 200/555B，实际 %d len=%d", pendingDl.Code, pendingDl.Body.Len())
	}
}

// TestAttachmentCleanupSharedFile100References 覆盖「100 条消息共享同一个 file_id」：
// 只标 1 个 files.deleted_at + 删 blob；100 条 messages（含 attachments_json）/100 条
// message_attachments/ref_count=100 完全不变；usage 下降 size、download 404、preview 归零、重复幂等。
func TestAttachmentCleanupSharedFile100References(t *testing.T) {
	env := newUploadAPITestEnv(t)
	token := env.account.Token
	raw := cleanupOpenRaw(t, env)
	convID := cleanupCreateConversation(t, env, token)
	quota := int64(env.fileCfg.QuotaBytes)
	body := bytes.Repeat([]byte("s"), 777)

	fileID := cleanupUploadFile(t, env, token, "cleanup-shared-100.bin", body)
	first := cleanupBindFile(t, env, token, convID, "cleanup-shared-first", fileID)
	firstMessageID, _ := first["messageId"].(string)
	firstSeq, _ := first["seq"].(float64)
	if firstMessageID == "" || firstSeq != 1 {
		t.Fatalf("共享引用首条消息响应不符: %v", first)
	}
	cleanupSeedExtraReferences(t, raw, convID, fileID, firstMessageID, int64(firstSeq), 99)

	if got := cleanupScalarInt(t, raw, `SELECT COUNT(*) FROM message_attachments WHERE kind='chat' AND file_id = ?`, fileID); got != 100 {
		t.Fatalf("seed 后 message_attachments 应100，实际 %d", got)
	}
	if got := cleanupScalarInt(t, raw, `SELECT COUNT(*) FROM messages WHERE conversation_id = ?`, convID); got != 100 {
		t.Fatalf("seed 后 messages 应100，实际 %d", got)
	}
	if got := cleanupScalarInt(t, raw, `SELECT ref_count FROM files WHERE id = ?`, fileID); got != 100 {
		t.Fatalf("seed 后 ref_count 应100，实际 %d", got)
	}
	if got := cleanupScalarInt(t, raw, `SELECT COUNT(*) FROM messages WHERE conversation_id = ? AND attachments_json LIKE ?`, convID, "%"+fileID+"%"); got != 100 {
		t.Fatalf("seed 后 100 条 attachments_json 应含 file id，实际 %d", got)
	}
	stateBefore := cleanupFileState(t, raw, fileID)
	messagesBefore := cleanupMessagesDump(t, raw)
	linksBefore := cleanupLinksDump(t, raw)
	if len(messagesBefore) != 100 || len(linksBefore) != 100 {
		t.Fatalf("seed 快照行数应100: messages=%d links=%d", len(messagesBefore), len(linksBefore))
	}
	cleanupCheckUsage(t, "shared before usage", env.uploadTestUsage(t), 777, quota, 1)

	rec := env.doJSON(t, http.MethodPost, "/attachments/cleanup", map[string]any{"scope": files.CleanupScopeAll}, bearer(token))
	if rec.Code != http.StatusOK {
		t.Fatalf("cleanup all(shared) 应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	payload := decodeMap(t, rec)
	if payload["scope"] != files.CleanupScopeAll || int64(payload["removedFiles"].(float64)) != 1 || int64(payload["removedBytes"].(float64)) != 777 {
		t.Fatalf("cleanup all(shared) 响应不符: %s", rec.Body.String())
	}
	usageAfter := env.uploadTestUsage(t)
	cleanupCheckUsage(t, "shared after usage", usageAfter, 0, quota, 0)
	if !reflect.DeepEqual(payload["usage"], usageAfter) {
		t.Fatalf("cleanup all(shared) 响应 usage 应等于 live usage")
	}

	if !cleanupDeletedAtSet(t, raw, fileID) {
		t.Fatal("共享 file 应被标 deleted_at")
	}
	if got := cleanupFileState(t, raw, fileID); got != stateBefore {
		t.Fatalf("cleanup 只能改 deleted_at；共享 file 其它列被改\nbefore=%s\nafter=%s", stateBefore, got)
	}
	if got := cleanupScalarInt(t, raw, `SELECT ref_count FROM files WHERE id = ?`, fileID); got != 100 {
		t.Fatalf("cleanup 后 ref_count 必须仍为100，实际 %d", got)
	}
	if !reflect.DeepEqual(messagesBefore, cleanupMessagesDump(t, raw)) {
		t.Fatal("cleanup 改动或删除了 messages/attachments_json（必须 100 条完全不变）")
	}
	if !reflect.DeepEqual(linksBefore, cleanupLinksDump(t, raw)) {
		t.Fatal("cleanup 改动或删除了 message_attachments（必须 100 条完全不变）")
	}
	if got := cleanupScalarInt(t, raw, `SELECT COUNT(*) FROM message_attachments WHERE file_id = ?`, fileID); got != 100 {
		t.Fatalf("cleanup 后共享引用应仍100，实际 %d", got)
	}
	if _, err := os.Stat(filepath.Join(env.dataDir, "files", fileID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("共享 file blob 应已删除: %v", err)
	}
	dl := cleanupDownload(t, env, token, fileID)
	if dl.Code != http.StatusNotFound {
		t.Fatalf("共享 file 清理后 download 应404，实际 %d: %s", dl.Code, dl.Body.String())
	}
	dlPayload := decodeMap(t, dl)
	dlDetails, _ := dlPayload["details"].(map[string]any)
	if dlPayload["code"] != "not_found" || dlDetails["reason"] != files.ReasonDeleted || dlDetails["resource"] != files.ResourceAttachment {
		t.Fatalf("共享 file download 404 details 不符: %s", dl.Body.String())
	}

	preview := cleanupPreviewHTTP(t, env, token)
	for _, scope := range []string{files.CleanupScopeOlderThan7d, files.CleanupScopeWithin7d, files.CleanupScopeAll} {
		if count, bytesValue := cleanupBucketValue(t, preview, scope); count != 0 || bytesValue != 0 {
			t.Fatalf("清后 preview %s 应0，实际 %d/%d", scope, count, bytesValue)
		}
	}
	cleanupCheckUsage(t, "preview after shared cleanup", preview["usage"].(map[string]any), 0, quota, 0)

	// 重复 cleanup 幂等、不碰引用/消息/ref_count。
	repeat := env.doJSON(t, http.MethodPost, "/attachments/cleanup", map[string]any{"scope": files.CleanupScopeAll}, bearer(token))
	if repeat.Code != http.StatusOK {
		t.Fatalf("重复 cleanup(all) 应200: %d %s", repeat.Code, repeat.Body.String())
	}
	repeatPayload := decodeMap(t, repeat)
	if int64(repeatPayload["removedFiles"].(float64)) != 0 || int64(repeatPayload["removedBytes"].(float64)) != 0 {
		t.Fatalf("重复 cleanup 应 0/0: %s", repeat.Body.String())
	}
	if !reflect.DeepEqual(messagesBefore, cleanupMessagesDump(t, raw)) || !reflect.DeepEqual(linksBefore, cleanupLinksDump(t, raw)) {
		t.Fatal("重复 cleanup 不应触碰 messages/message_attachments")
	}
	if got := cleanupScalarInt(t, raw, `SELECT ref_count FROM files WHERE id = ?`, fileID); got != 100 {
		t.Fatalf("重复 cleanup 后 ref_count 应仍100，实际 %d", got)
	}
}

// TestAttachmentCleanupConcurrentNoDoubleCount 覆盖并发 cleanup：多个 POST 同时打 older_than_7d，
// BEGIN IMMEDIATE 串行化，removedFiles/removedBytes 合计恰好=初始 eligible（不能双重计）。
func TestAttachmentCleanupConcurrentNoDoubleCount(t *testing.T) {
	baseNow := time.Now()
	env := newUploadAPITestEnvWith(t, func(cfg *files.Config) {
		cfg.PendingTTL = time.Hour
		cfg.Now = func() time.Time { return baseNow }
	}, nil)
	token := env.account.Token
	raw := cleanupOpenRaw(t, env)
	convID := cleanupCreateConversation(t, env, token)
	cutoffAt := files.CleanupCutoffAt(baseNow.UnixMilli())
	quota := int64(env.fileCfg.QuotaBytes)
	const n = 12
	totalBytes := int64(0)
	ids := make([]string, n)
	for i := 0; i < n; i++ {
		size := int64(100 + i)
		body := bytes.Repeat([]byte{byte('a' + i%26)}, int(size))
		id := cleanupUploadFile(t, env, token, fmt.Sprintf("cleanup-concurrent-%02d.bin", i), body)
		cleanupSetCreatedAt(t, raw, id, cutoffAt-10)
		cleanupBindFile(t, env, token, convID, fmt.Sprintf("cleanup-concurrent-%02d", i), id)
		ids[i] = id
		totalBytes += size
	}
	cleanupCheckUsage(t, "concurrent before", env.uploadTestUsage(t), totalBytes, quota, n)

	const workers = 4
	recorders := make([]*httptest.ResponseRecorder, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			recorders[idx] = env.doJSON(t, http.MethodPost, "/attachments/cleanup", map[string]any{"scope": files.CleanupScopeOlderThan7d}, bearer(token))
		}(i)
	}
	wg.Wait()

	var removedFiles, removedBytes int64
	nonzero := 0
	for i, rec := range recorders {
		if rec.Code != http.StatusOK {
			t.Fatalf("并发 cleanup[%d] 应200，实际 %d: %s", i, rec.Code, rec.Body.String())
		}
		payload := decodeMap(t, rec)
		if payload["scope"] != files.CleanupScopeOlderThan7d {
			t.Fatalf("并发 cleanup[%d] scope 不符: %v", i, payload["scope"])
		}
		filesRemoved := int64(payload["removedFiles"].(float64))
		bytesRemoved := int64(payload["removedBytes"].(float64))
		removedFiles += filesRemoved
		removedBytes += bytesRemoved
		if filesRemoved > 0 {
			nonzero++
		}
	}
	if removedFiles != n || removedBytes != totalBytes || nonzero != 1 {
		t.Fatalf("并发 cleanup 合计应恰好 %d/%d 且仅1个非零，实际 %d/%d nonzero=%d", n, totalBytes, removedFiles, removedBytes, nonzero)
	}
	usageAfter := env.uploadTestUsage(t)
	cleanupCheckUsage(t, "concurrent after", usageAfter, 0, quota, 0)
	for _, id := range ids {
		if !cleanupDeletedAtSet(t, raw, id) {
			t.Fatalf("并发 cleanup 后 %s 应 deleted_at 非空", id)
		}
	}
	preview := cleanupPreviewHTTP(t, env, token)
	for _, scope := range []string{files.CleanupScopeOlderThan7d, files.CleanupScopeWithin7d, files.CleanupScopeAll} {
		if count, bytesValue := cleanupBucketValue(t, preview, scope); count != 0 || bytesValue != 0 {
			t.Fatalf("并发 cleanup 后 preview %s 应0，实际 %d/%d", scope, count, bytesValue)
		}
	}
}
