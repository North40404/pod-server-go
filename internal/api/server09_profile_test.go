package api

// SERVER-09 自助资料更新（PATCH /auth/me）的 HTTP 回归：
//   - app 本人可改 nickname / avatar（至少一项）；trim 昵称、avatar 空串清空、长度 65535/65536 边界；
//   - 成功只写 principal 自己的账号（body 里的 accountId 不会形成对他人的写入口）；
//   - harness 禁止（403 forbidden_role）；未认证 401；
//   - 校验失败不落库、不 bump rev；
//   - 成功在同一事务内 bump rev，/sync 的 account 快照跟着更新，旧 sinceRev 必须重拉。

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"
)

type profileAccountDTO struct {
	AccountID string `json:"accountId"`
	Nickname  string `json:"nickname"`
	Avatar    string `json:"avatar"`
	CreatedAt int64  `json:"createdAt"`
}

type profileSyncAccount struct {
	AccountID string `json:"accountId"`
	Nickname  string `json:"nickname"`
	Avatar    string `json:"avatar"`
	CreatedAt int64  `json:"createdAt"`
}

type profileSyncDoc struct {
	Rev     int64              `json:"rev"`
	Account profileSyncAccount `json:"account"`
}

type profileSyncResponse struct {
	OK        bool            `json:"ok"`
	Rev       int64           `json:"rev"`
	Unchanged bool            `json:"unchanged"`
	Doc       *profileSyncDoc `json:"doc"`
}

type profilePatchResponse struct {
	OK      bool               `json:"ok"`
	Account *profileAccountDTO `json:"account"`
}

func decodeProfileJSON[T any](t *testing.T, raw []byte) T {
	t.Helper()
	var value T
	if err := json.Unmarshal(raw, &value); err != nil {
		t.Fatalf("响应不是期望的 JSON: %v: %s", err, string(raw))
	}
	return value
}

func readProfileSync(t *testing.T, world *m4HarnessEnv, token string, sinceRev int64) profileSyncResponse {
	t.Helper()
	path := "/sync?sinceRev=" + strconv.FormatInt(sinceRev, 10)
	rec := world.doJSON(t, http.MethodGet, path, nil, bearer(token))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET %s 状态 %d: %s", path, rec.Code, rec.Body.String())
	}
	synced := decodeProfileJSON[profileSyncResponse](t, rec.Body.Bytes())
	if !synced.OK {
		t.Fatalf("GET %s ok=false: %s", path, rec.Body.String())
	}
	return synced
}

func patchProfile(t *testing.T, world *m4HarnessEnv, token string, body any) (*profilePatchResponse, int, map[string]any) {
	t.Helper()
	rec := world.doJSON(t, http.MethodPatch, "/auth/me", body, bearer(token))
	if rec.Code == http.StatusOK {
		return ptrProfileResponse(decodeProfileJSON[profilePatchResponse](t, rec.Body.Bytes())), rec.Code, nil
	}
	return nil, rec.Code, decodeMap(t, rec)
}

func ptrProfileResponse(v profilePatchResponse) *profilePatchResponse { return &v }

func requireProfileCode(t *testing.T, status int, body map[string]any, wantStatus int, wantCode string) {
	t.Helper()
	if status != wantStatus {
		t.Fatalf("HTTP 状态 = %d，期望 %d: %v", status, wantStatus, body)
	}
	if got, _ := body["code"].(string); got != wantCode {
		t.Fatalf("code = %q，期望 %q: %v", got, wantCode, body)
	}
}

func TestPatchMeProfileNicknameAvatarAndSync(t *testing.T) {
	world := newM4HarnessEnv(t)
	appToken := world.account.Token
	initial := readProfileSync(t, world, appToken, 0)
	if initial.Doc == nil || initial.Doc.Account.AccountID != world.account.AccountID || initial.Doc.Account.Nickname != "阿岚" {
		t.Fatalf("初始 /sync account 异常: %+v doc=%+v", initial, initial.Doc)
	}
	oldRev := initial.Rev

	// 同时给 nickname + avatar：nickname 按 NormalizeNickname trim，avatar 原样保存数据 URL 字符串。
	dataURL := "data:image/png;base64,AAAA"
	rec := world.doJSON(t, http.MethodPatch, "/auth/me", map[string]any{
		"nickname": "  阿岚新名  ", "avatar": dataURL,
	}, bearer(appToken))
	if rec.Code != http.StatusOK {
		t.Fatalf("PATCH /auth/me 应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	patched := decodeProfileJSON[profilePatchResponse](t, rec.Body.Bytes())
	if !patched.OK || patched.Account == nil || patched.Account.AccountID != world.account.AccountID ||
		patched.Account.Nickname != "阿岚新名" || patched.Account.Avatar != dataURL || patched.Account.CreatedAt == 0 {
		t.Fatalf("PATCH /auth/me 响应异常: %s", rec.Body.String())
	}

	// /auth/me 也读到持久化值。
	meRec := world.doJSON(t, http.MethodGet, "/auth/me", nil, bearer(appToken))
	if meRec.Code != http.StatusOK {
		t.Fatalf("GET /auth/me 状态 %d: %s", meRec.Code, meRec.Body.String())
	}
	me := decodeMap(t, meRec)
	accountMap, _ := me["account"].(map[string]any)
	if accountMap == nil || accountMap["nickname"] != "阿岚新名" || accountMap["avatar"] != dataURL {
		t.Fatalf("GET /auth/me 未反映资料更新: %s", meRec.Body.String())
	}

	// 旧 sinceRev 必须拿到新 rev + 新 account；新 rev 再拉应 unchanged 且不带 doc。
	after := readProfileSync(t, world, appToken, oldRev)
	if after.Doc == nil || after.Rev != oldRev+1 || after.Doc.Rev != after.Rev {
		t.Fatalf("资料更新后 /sync rev 应 +1 且带 doc: old=%d after=%+v", oldRev, after)
	}
	if after.Doc.Account.Nickname != "阿岚新名" || after.Doc.Account.Avatar != dataURL {
		t.Fatalf("/sync account 未反映资料更新: %+v", after.Doc.Account)
	}
	unchanged := readProfileSync(t, world, appToken, after.Rev)
	if !unchanged.Unchanged || unchanged.Doc != nil {
		t.Fatalf("新 rev 的 /sync 应 unchanged 且无 doc: %+v", unchanged)
	}

	// avatar-only 空串：清空 avatar，nickname 保持；再次 bump rev。
	rec = world.doJSON(t, http.MethodPatch, "/auth/me", map[string]any{"avatar": ""}, bearer(appToken))
	if rec.Code != http.StatusOK {
		t.Fatalf("清空 avatar 应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	cleared := decodeProfileJSON[profilePatchResponse](t, rec.Body.Bytes())
	if cleared.Account == nil || cleared.Account.Nickname != "阿岚新名" || cleared.Account.Avatar != "" {
		t.Fatalf("清空 avatar 响应异常: %s", rec.Body.String())
	}
	afterClear := readProfileSync(t, world, appToken, after.Rev)
	if afterClear.Doc == nil || afterClear.Rev != after.Rev+1 || afterClear.Doc.Account.Avatar != "" || afterClear.Doc.Account.Nickname != "阿岚新名" {
		t.Fatalf("清空 avatar 后 /sync 异常: %+v", afterClear)
	}

	// nickname-only：只改昵称，不动 avatar。
	rec = world.doJSON(t, http.MethodPatch, "/auth/me", map[string]any{"nickname": "  只要昵称  "}, bearer(appToken))
	if rec.Code != http.StatusOK {
		t.Fatalf("改 nickname 应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	named := decodeProfileJSON[profilePatchResponse](t, rec.Body.Bytes())
	if named.Account == nil || named.Account.Nickname != "只要昵称" || named.Account.Avatar != "" {
		t.Fatalf("改 nickname 响应异常: %s", rec.Body.String())
	}

	// NormalizeNickname 的既有空白规则：全空白 → 默认昵称 Pod 用户（不是 invalid_nickname）。
	rec = world.doJSON(t, http.MethodPatch, "/auth/me", map[string]any{"nickname": "   "}, bearer(appToken))
	if rec.Code != http.StatusOK {
		t.Fatalf("空白昵称应走 NormalizeNickname 回退默认值，实际 %d: %s", rec.Code, rec.Body.String())
	}
	def := decodeProfileJSON[profilePatchResponse](t, rec.Body.Bytes())
	if def.Account == nil || def.Account.Nickname != "Pod 用户" {
		t.Fatalf("空白昵称应回退 Pod 用户: %s", rec.Body.String())
	}
}

func TestPatchMeProfileValidationRoleAndSelfOnly(t *testing.T) {
	world := newM4HarnessEnv(t)
	appToken := world.account.Token
	initial := readProfileSync(t, world, appToken, 0)
	rev0 := initial.Rev
	nick0 := initial.Doc.Account.Nickname

	// 至少一项：{} 必须 400 invalid_request，且不落库/不 bump rev。
	_, status, body := patchProfile(t, world, appToken, map[string]any{})
	requireProfileCode(t, status, body, http.StatusBadRequest, "invalid_request")
	if got := readProfileSync(t, world, appToken, 0); got.Rev != rev0 || got.Doc.Account.Nickname != nick0 {
		t.Fatalf("空 PATCH 不应改账号/rev: %+v", got)
	}

	// 字段类型错误应映射到域级码，而不是把错误当合法值或统一 invalid_json。
	_, status, body = patchProfile(t, world, appToken, map[string]any{"nickname": 123})
	requireProfileCode(t, status, body, http.StatusBadRequest, "invalid_nickname")
	_, status, body = patchProfile(t, world, appToken, map[string]any{"avatar": map[string]any{"x": 1}})
	requireProfileCode(t, status, body, http.StatusBadRequest, "invalid_avatar")
	if got := readProfileSync(t, world, appToken, 0); got.Rev != rev0 || got.Doc.Account.Nickname != nick0 {
		t.Fatalf("字段类型错误不应落库/rev: %+v", got)
	}

	// invalid_nickname：33 个 Unicode 码点；与合法 avatar 同送也不能部分落库。
	badNick := strings.Repeat("长", 33)
	_, status, body = patchProfile(t, world, appToken, map[string]any{"nickname": badNick, "avatar": "data:image/png;base64,AAAA"})
	requireProfileCode(t, status, body, http.StatusBadRequest, "invalid_nickname")
	if got := readProfileSync(t, world, appToken, 0); got.Rev != rev0 || got.Doc.Account.Nickname != nick0 || got.Doc.Account.Avatar != "" {
		t.Fatalf("invalid_nickname 不应部分写入: %+v", got)
	}

	// invalid_avatar：len 65536 > MaxAvatarBytes；已存 avatar 不变。
	tooLong := strings.Repeat("a", 65536)
	_, status, body = patchProfile(t, world, appToken, map[string]any{"avatar": tooLong})
	requireProfileCode(t, status, body, http.StatusBadRequest, "invalid_avatar")
	if got := readProfileSync(t, world, appToken, 0); got.Rev != rev0 || got.Doc.Account.Avatar != "" {
		t.Fatalf("invalid_avatar 不应落库/rev: %+v", got)
	}

	// 恰好 65535 字节是允许上限（只长度校验，不做 data URL 解码）。
	prefix := "data:image/png;base64,"
	exact := prefix + strings.Repeat("A", 65535-len(prefix))
	if len(exact) != 65535 {
		t.Fatalf("测试数据长度错误: %d", len(exact))
	}
	rec := world.doJSON(t, http.MethodPatch, "/auth/me", map[string]any{"avatar": exact}, bearer(appToken))
	if rec.Code != http.StatusOK {
		t.Fatalf("65535 字节 avatar 应允许（400 才失败），实际 %d: %s", rec.Code, rec.Body.String())
	}
	gotExact := decodeProfileJSON[profilePatchResponse](t, rec.Body.Bytes())
	if gotExact.Account == nil || len(gotExact.Account.Avatar) != 65535 {
		t.Fatalf("65535 边界 avatar 未保存")
	}
	revAfterExact := readProfileSync(t, world, appToken, 0).Rev
	if revAfterExact != rev0+1 {
		t.Fatalf("成功边界更新 rev 应 +1: rev0=%d now=%d", rev0, revAfterExact)
	}

	// harness token 禁止（app-only），不修改账号、不 bump rev。
	_, status, body = patchProfile(t, world, world.harnessToken, map[string]any{"nickname": "hack"})
	requireProfileCode(t, status, body, http.StatusForbidden, "forbidden_role")
	if got := readProfileSync(t, world, appToken, 0); got.Rev != revAfterExact || got.Doc.Account.Nickname != nick0 {
		t.Fatalf("harness PATCH 不应改账号/rev: %+v", got)
	}

	// 无 token → 401 invalid_token。
	rec = world.doJSON(t, http.MethodPatch, "/auth/me", map[string]any{"nickname": "anon"}, nil)
	if rec.Code != http.StatusUnauthorized || decodeMap(t, rec)["code"] != "invalid_token" {
		t.Fatalf("未认证 PATCH 应 401 invalid_token，实际 %d: %s", rec.Code, rec.Body.String())
	}

	// self only：B 用自己的 token、body 里伪造 A 的 accountId；只改 B，A 内容不变。
	other := world.registerAccount(t, "小满")
	if other.AccountID == world.account.AccountID || other.Token == appToken {
		t.Fatalf("第二账号/ token 未隔离")
	}

	// agent PATCH 的既有 owner 校验保持：B 改 A 的 agent → 403 forbidden_owner（不走资料 self 语义）。
	agentRec := world.doJSON(t, http.MethodPatch, "/agents/"+world.a1, map[string]any{"name": "越权改名"}, bearer(other.Token))
	requireProfileCode(t, agentRec.Code, decodeMap(t, agentRec), http.StatusForbidden, "forbidden_owner")

	rec = world.doJSON(t, http.MethodPatch, "/auth/me", map[string]any{
		"nickname": "  小满改名  ", "accountId": world.account.AccountID,
	}, bearer(other.Token))
	if rec.Code != http.StatusOK {
		t.Fatalf("第二账号 PATCH 应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	otherPatched := decodeProfileJSON[profilePatchResponse](t, rec.Body.Bytes())
	if otherPatched.Account == nil || otherPatched.Account.AccountID != other.AccountID || otherPatched.Account.Nickname != "小满改名" {
		t.Fatalf("第二账号应只改自己且 accountId 仍为自己: %s", rec.Body.String())
	}
	// A 的账号内容不变：nickname 仍是原值，avatar 仍是边界值；rev 因全局 bump 前进。
	gotA := readProfileSync(t, world, appToken, 0)
	if gotA.Doc.Account.AccountID != world.account.AccountID || gotA.Doc.Account.Nickname != nick0 || gotA.Doc.Account.Avatar != exact {
		t.Fatalf("B PATCH 不应改到 A 的账号内容: %+v", gotA.Doc.Account)
	}
	if gotA.Rev != revAfterExact+1 {
		t.Fatalf("B 成功 PATCH 只 bump 一次 rev: before=%d after=%d", revAfterExact, gotA.Rev)
	}
	// 用 B 的 /auth/me 确认 B 看到自己的新昵称；A 的 /auth/me 确认 A 没变。
	meA := decodeMap(t, world.doJSON(t, http.MethodGet, "/auth/me", nil, bearer(appToken)))
	if a, _ := meA["account"].(map[string]any); a == nil || a["nickname"] != nick0 || a["avatar"] != exact {
		t.Fatalf("A 的 /auth/me 被跨账号修改: %s", world.doJSON(t, http.MethodGet, "/auth/me", nil, bearer(appToken)).Body.String())
	}
	meB := decodeMap(t, world.doJSON(t, http.MethodGet, "/auth/me", nil, bearer(other.Token)))
	if b, _ := meB["account"].(map[string]any); b == nil || b["nickname"] != "小满改名" || b["accountId"] != other.AccountID {
		t.Fatalf("B 的 /auth/me 未更新: %v", meB)
	}
}
