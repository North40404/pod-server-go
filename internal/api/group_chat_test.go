package api

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"

	"pod-server-go/internal/auth"
	"pod-server-go/internal/config"
	"pod-server-go/internal/domain"
	"pod-server-go/internal/store"
)

// groupAPITestEnv 在 m4HarnessEnv（真实 auth/access + app 账号 + harness h1/a1/a2）上装配真实
// Conversation/Message/Group 服务与全部路由；group 测试只用 httptest，不碰任何真实服务/端口。
type groupAPITestEnv struct {
	*m4HarnessEnv
	groupStateRevs []int64
}

func newGroupAPITestEnv(t *testing.T) *groupAPITestEnv {
	return newGroupAPITestEnvWithHardMax(t, domain.DefaultGroupHardMaxMembers)
}

func newGroupAPITestEnvWithHardMax(t *testing.T, hardMax int) *groupAPITestEnv {
	t.Helper()
	world := newM4HarnessEnv(t)
	repo := store.NewRepo(world.db)
	conversations := domain.NewConversationService(repo, repo)
	messages := domain.NewMessageService(repo, repo, repo, repo)
	env := &groupAPITestEnv{m4HarnessEnv: world}
	groupService := domain.NewGroupService(repo,
		domain.WithGroupHardMaxMembers(hardMax),
		domain.WithGroupEvents(func(event domain.Event) {
			if event.Kind == domain.EventStateChanged {
				env.groupStateRevs = append(env.groupStateRevs, event.Rev)
			}
		}))
	principal := groupTestIdentityPrincipal(world.db)
	server, err := New(Options{
		Config: config.Config{ServerName: "Pod Relay", Registration: config.Registration{Mode: config.ModeOpen}},
		Logger: slog.New(slog.DiscardHandler),
		Deps: Deps{
			Auth:   AuthDeps{Service: world.service},
			Access: AccessDeps{Service: world.access},
			Conv:   ConvDeps{Conversations: conversations, Messages: messages, Principal: principal},
			Groups: GroupDeps{Service: groupService, Principal: principal},
		},
	})
	if err != nil {
		t.Fatalf("api.New(group): %v", err)
	}
	world.m4APITestEnv.v4APITestEnv.handler = server.Handler()
	return env
}

// groupTestIdentityPrincipal 复用 main 的 harness 补查逻辑（test-only 适配，不改变生产身份来源）。
func groupTestIdentityPrincipal(db *store.DB) func(*http.Request) (domain.Identity, bool) {
	return func(r *http.Request) (domain.Identity, bool) {
		principal, ok := auth.PrincipalFromContext(r.Context())
		if !ok {
			return domain.Identity{}, false
		}
		identity := domain.Identity{AccountID: principal.AccountID, DeviceID: principal.DeviceID, Role: string(principal.Role)}
		if principal.Role == auth.RoleHarness {
			harnessID, err := store.LookupHarnessID(r.Context(), db, principal.AccountID, principal.DeviceID)
			if err != nil {
				return domain.Identity{}, false
			}
			identity.HarnessID = harnessID
		}
		return identity, true
	}
}

func groupRev(t *testing.T, env *groupAPITestEnv) int64 {
	t.Helper()
	rev, err := store.GetRev(context.Background(), env.db)
	if err != nil {
		t.Fatalf("GetRev: %v", err)
	}
	return rev
}

func groupFromRecorder(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("群请求应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	payload := decodeMap(t, rec)
	if payload["ok"] != true {
		t.Fatalf("群响应 ok 应为 true: %s", rec.Body.String())
	}
	group, ok := payload["group"].(map[string]any)
	if !ok {
		t.Fatalf("群响应缺 group: %s", rec.Body.String())
	}
	return group
}

func groupMemberKeys(group map[string]any) []string {
	var keys []string
	members, _ := group["members"].([]any)
	for _, raw := range members {
		member, _ := raw.(map[string]any)
		kind, _ := member["kind"].(string)
		id, _ := member["id"].(string)
		role, _ := member["role"].(string)
		keys = append(keys, kind+":"+id+":"+role)
	}
	sort.Strings(keys)
	return keys
}

func groupHasMember(group map[string]any, kind, id, role string) bool {
	for _, key := range groupMemberKeys(group) {
		if key == kind+":"+id+":"+role {
			return true
		}
	}
	return false
}

func groupSettingsOf(t *testing.T, group map[string]any) map[string]any {
	t.Helper()
	settings, ok := group["settings"].(map[string]any)
	if !ok {
		t.Fatalf("group 缺 settings: %+v", group)
	}
	return settings
}

func requireGroupErr(t *testing.T, rec *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	if rec.Code != status {
		t.Fatalf("期望 %d %s，实际 %d: %s", status, code, rec.Code, rec.Body.String())
	}
	if got := decodeMap(t, rec)["code"]; got != code {
		t.Fatalf("期望错误码 %s，实际 %+v: %s", code, got, rec.Body.String())
	}
}

func findConversationInList(t *testing.T, rec *httptest.ResponseRecorder, conversationID string) map[string]any {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /conversations 应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	items, _ := decodeMap(t, rec)["conversations"].([]any)
	for _, raw := range items {
		conversation, _ := raw.(map[string]any)
		if conversation["conversationId"] == conversationID {
			return conversation
		}
	}
	return nil
}

func findSyncConversation(t *testing.T, rec *httptest.ResponseRecorder, conversationID string) map[string]any {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /sync 应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	doc, _ := decodeMap(t, rec)["doc"].(map[string]any)
	if doc == nil {
		t.Fatalf("sync 响应缺 doc: %s", rec.Body.String())
	}
	items, _ := doc["conversations"].([]any)
	for _, raw := range items {
		conversation, _ := raw.(map[string]any)
		if conversation["conversationId"] == conversationID {
			return conversation
		}
	}
	return nil
}

func groupAPIMessage(t *testing.T, env *groupAPITestEnv, token, conversationID string, body map[string]any) *httptest.ResponseRecorder {
	t.Helper()
	return env.doJSON(t, http.MethodPost, "/conversations/"+conversationID+"/messages", body, bearer(token))
}

// TestGroupHTTPCreateListDetailRenameSettingsSync 覆盖 §7 验收 1/设置/sync/rev 的主链路。
func TestGroupHTTPCreateListDetailRenameSettingsSync(t *testing.T) {
	env := newGroupAPITestEnv(t)
	rev0 := groupRev(t, env)

	rec := env.doJSON(t, http.MethodPost, "/groups", map[string]any{
		"name":     " 三人小组 ",
		"agentIds": []string{env.a1, env.a2},
		"settings": map[string]any{"userInvitePolicy": "all_members"},
	}, bearer(env.account.Token))
	group := groupFromRecorder(t, rec)
	gid, _ := group["conversationId"].(string)
	if !strings.HasPrefix(gid, "g") {
		t.Fatalf("群 id 应为 g{n}: %q", gid)
	}
	if group["type"] != "group" || group["title"] != "三人小组" {
		t.Fatalf("群基础字段不符: %+v", group)
	}
	if len(group["members"].([]any)) != 3 || !groupHasMember(group, "account", env.account.AccountID, "owner") ||
		!groupHasMember(group, "agent", env.a1, "member") || !groupHasMember(group, "agent", env.a2, "member") {
		t.Fatalf("群成员不符: %v", groupMemberKeys(group))
	}
	if _, exists := group["memberCount"]; exists {
		t.Fatal("群 DTO 不得有平行 memberCount")
	}
	if _, exists := group["ownerAccountId"]; exists {
		t.Fatal("群 DTO 不得有平行 ownerAccountId")
	}
	settings := groupSettingsOf(t, group)
	if settings["userInvitePolicy"] != "all_members" || settings["agentInviteEnabled"] != true || settings["maxMembers"] != float64(50) {
		t.Fatalf("创建群 settings 不符: %+v", settings)
	}
	if group["lastSeq"] != float64(0) || group["readSeq"] != float64(0) || group["unread"] != float64(0) || group["lastMessage"] != nil {
		t.Fatalf("新群初始 read/unread/lastSeq 不符: %+v", group)
	}
	for _, memberRaw := range group["members"].([]any) {
		member := memberRaw.(map[string]any)
		if member["displayName"] == "" || member["joinedAt"] == nil || member["role"] == nil {
			t.Fatalf("members 缺 displayName/joinedAt/role: %+v", member)
		}
	}
	rev1 := groupRev(t, env)
	if rev1 != rev0+1 {
		t.Fatalf("建群 rev 应 +1: %d→%d", rev0, rev1)
	}
	if len(env.groupStateRevs) != 1 || env.groupStateRevs[0] != rev1 {
		t.Fatalf("建群应发一次 state 且为最新 rev: %v", env.groupStateRevs)
	}

	// 列表/详情都填 members+settings（同源读取）。
	listRec := env.doJSON(t, http.MethodGet, "/conversations?limit=50", nil, bearer(env.account.Token))
	listed := findConversationInList(t, listRec, gid)
	if listed == nil || listed["title"] != "三人小组" || groupSettingsOf(t, listed)["userInvitePolicy"] != "all_members" {
		t.Fatalf("列表中的群不符: %v", listed)
	}
	if !groupHasMember(listed, "account", env.account.AccountID, "owner") || len(listed["members"].([]any)) != 3 {
		t.Fatalf("列表群的成员不符: %v", groupMemberKeys(listed))
	}
	detailRec := env.doJSON(t, http.MethodGet, "/conversations/"+gid, nil, bearer(env.account.Token))
	if detailRec.Code != http.StatusOK {
		t.Fatalf("GET group 详情应 200: %d %s", detailRec.Code, detailRec.Body.String())
	}
	detail, _ := decodeMap(t, detailRec)["conversation"].(map[string]any)
	if detail == nil || detail["type"] != "group" || len(detail["members"].([]any)) != 3 {
		t.Fatalf("群详情不符: %s", detailRec.Body.String())
	}

	// /sync：同源 settings/members，无消息正文；sinceRev 相同 → unchanged 且无 doc。
	syncRec := env.doJSON(t, http.MethodGet, "/sync?sinceRev=0", nil, bearer(env.account.Token))
	syncConv := findSyncConversation(t, syncRec, gid)
	if syncConv == nil || groupSettingsOf(t, syncConv)["agentInviteEnabled"] != true {
		t.Fatalf("sync 中的群缺 settings: %s", syncRec.Body.String())
	}
	if !groupHasMember(syncConv, "account", env.account.AccountID, "owner") || len(syncConv["members"].([]any)) != 3 {
		t.Fatalf("sync 中群成员不符: %v", groupMemberKeys(syncConv))
	}
	if strings.Contains(syncRec.Body.String(), "messages") || strings.Contains(syncRec.Body.String(), "lastMessage") {
		t.Fatalf("sync doc 不应带消息正文/lastMessage: %s", syncRec.Body.String())
	}
	unchangedRec := env.doJSON(t, http.MethodGet, fmt.Sprintf("/sync?sinceRev=%d", rev1), nil, bearer(env.account.Token))
	unchanged := decodeMap(t, unchangedRec)
	if unchanged["unchanged"] != true || unchanged["doc"] != nil {
		t.Fatalf("same sinceRev 应 unchanged 无 doc: %s", unchangedRec.Body.String())
	}

	// PATCH 改名：trim、bump rev、仍同 members/settings。
	renameRec := env.doJSON(t, http.MethodPatch, "/groups/"+gid, map[string]any{"name": " 新群名 "}, bearer(env.account.Token))
	renamed := groupFromRecorder(t, renameRec)
	if renamed["title"] != "新群名" || len(renamed["members"].([]any)) != 3 || groupSettingsOf(t, renamed)["userInvitePolicy"] != "all_members" {
		t.Fatalf("改名响应不符: %+v", renamed)
	}
	rev2 := groupRev(t, env)
	if rev2 != rev1+1 {
		t.Fatalf("改名 rev 应 +1: %d→%d", rev1, rev2)
	}
	// 无效群名：空/控制字符/41码点 → 400 invalid_group_name，不改状态不 bump rev。
	for _, bad := range []string{"   ", "a\x01b", strings.Repeat("群", 41)} {
		r := env.doJSON(t, http.MethodPatch, "/groups/"+gid, map[string]any{"name": bad}, bearer(env.account.Token))
		requireGroupErr(t, r, http.StatusBadRequest, "invalid_group_name")
	}
	if got := groupRev(t, env); got != rev2 {
		t.Fatalf("非法群名不应 bump rev: %d", got)
	}

	// PATCH settings：只接受两个字段；响应 settings 形状正确；bump rev。
	setRec := env.doJSON(t, http.MethodPatch, "/groups/"+gid+"/settings",
		map[string]any{"userInvitePolicy": "owner_only", "agentInviteEnabled": false}, bearer(env.account.Token))
	if setRec.Code != http.StatusOK {
		t.Fatalf("PATCH settings 应 200: %d %s", setRec.Code, setRec.Body.String())
	}
	setPayload := decodeMap(t, setRec)
	setSettings, _ := setPayload["settings"].(map[string]any)
	if setPayload["ok"] != true || setSettings["userInvitePolicy"] != "owner_only" || setSettings["agentInviteEnabled"] != false || setSettings["maxMembers"] != float64(50) {
		t.Fatalf("PATCH settings 响应不符: %s", setRec.Body.String())
	}
	rev3 := groupRev(t, env)
	if rev3 != rev2+1 {
		t.Fatalf("PATCH settings rev 应 +1: %d→%d", rev2, rev3)
	}
	// 部分更新保持另一字段；maxMembers/未知字段拒绝（先验证不 bump）。
	partialRec := env.doJSON(t, http.MethodPatch, "/groups/"+gid+"/settings", map[string]any{"agentInviteEnabled": true}, bearer(env.account.Token))
	partial := decodeMap(t, partialRec)["settings"].(map[string]any)
	if partial["userInvitePolicy"] != "owner_only" || partial["agentInviteEnabled"] != true {
		t.Fatalf("settings 部分更新不符: %s", partialRec.Body.String())
	}
	rev4 := groupRev(t, env)
	for _, bad := range []map[string]any{{"maxMembers": 51}, {"memberInvite": true}, {"userInvitePolicy": "bad"}} {
		r := env.doJSON(t, http.MethodPatch, "/groups/"+gid+"/settings", bad, bearer(env.account.Token))
		if r.Code != http.StatusBadRequest || decodeMap(t, r)["code"] != "invalid_request" {
			t.Fatalf("非法 settings 应 400 invalid_request: %d %s", r.Code, r.Body.String())
		}
	}
	if got := groupRev(t, env); got != rev4 {
		t.Fatalf("非法 settings 不应 bump rev: %d", got)
	}
	// 详情反映持久化后的 settings。
	detailRec2 := env.doJSON(t, http.MethodGet, "/conversations/"+gid, nil, bearer(env.account.Token))
	d2, _ := decodeMap(t, detailRec2)["conversation"].(map[string]any)
	if groupSettingsOf(t, d2)["agentInviteEnabled"] != true || groupSettingsOf(t, d2)["userInvitePolicy"] != "owner_only" {
		t.Fatalf("详情未反映 settings: %s", detailRec2.Body.String())
	}
}

func groupCreateAgentForToken(t *testing.T, env *groupAPITestEnv, token, name string) string {
	t.Helper()
	rec := env.doJSON(t, http.MethodPost, "/agents", map[string]any{"name": name}, bearer(token))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /agents 应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	agent, _ := decodeMap(t, rec)["agent"].(map[string]any)
	id, _ := agent["agentId"].(string)
	if id == "" {
		t.Fatalf("POST /agents 缺 agentId: %s", rec.Body.String())
	}
	return id
}

// TestGroupHTTPMembersPermissionsAndRev 覆盖加/移 agent、拒绝重复/他人/已删除、邀请开关、非成员 404、
// harness 管理端点 403、owner 不可移除；并核对 rev 只在结构变更时 bump。
func TestGroupHTTPMembersPermissionsAndRev(t *testing.T) {
	env := newGroupAPITestEnv(t)
	ownerToken := env.account.Token

	// 建群默认 settings：owner_only / agentInviteEnabled=true / maxMembers=50。
	rec := env.doJSON(t, http.MethodPost, "/groups", map[string]any{"name": "成员测试", "agentIds": []string{env.a1}}, bearer(ownerToken))
	group := groupFromRecorder(t, rec)
	gid := group["conversationId"].(string)
	if len(group["members"].([]any)) != 2 {
		t.Fatalf("初始应为 owner+a1 两人: %v", groupMemberKeys(group))
	}
	def := groupSettingsOf(t, group)
	if def["userInvitePolicy"] != "owner_only" || def["agentInviteEnabled"] != true || def["maxMembers"] != float64(50) {
		t.Fatalf("默认 settings 不符: %+v", def)
	}
	revCreate := groupRev(t, env)

	// 加自己的 a2：成功 + rev+1。
	rec = env.doJSON(t, http.MethodPost, "/groups/"+gid+"/members", map[string]any{"agentId": env.a2}, bearer(ownerToken))
	group = groupFromRecorder(t, rec)
	if len(group["members"].([]any)) != 3 || !groupHasMember(group, "agent", env.a2, "member") {
		t.Fatalf("加 a2 后成员不符: %v", groupMemberKeys(group))
	}
	revAdd := groupRev(t, env)
	if revAdd != revCreate+1 {
		t.Fatalf("加 agent 应 bump一次: %d→%d", revCreate, revAdd)
	}
	// 重复添加 →409 already_member，rev 不变。
	rec = env.doJSON(t, http.MethodPost, "/groups/"+gid+"/members", map[string]any{"agentId": env.a2}, bearer(ownerToken))
	requireGroupErr(t, rec, http.StatusConflict, "already_member")
	if got := groupRev(t, env); got != revAdd {
		t.Fatalf("重复添加不应 bump rev: %d", got)
	}

	// 别人的 agent →400 invalid_member。
	other := env.registerAccount(t, "小满")
	otherAgent := groupCreateAgentForToken(t, env, other.Token, "小满的助手")
	rec = env.doJSON(t, http.MethodPost, "/groups/"+gid+"/members", map[string]any{"agentId": otherAgent}, bearer(ownerToken))
	requireGroupErr(t, rec, http.StatusBadRequest, "invalid_member")
	// 已删除 agent →400 invalid_member（先正常创建唯一测试 agent，再走删除端点）。
	deadAgent := groupCreateAgentForToken(t, env, ownerToken, "已删助手")
	delRec := env.doJSON(t, http.MethodDelete, "/agents/"+deadAgent, nil, bearer(ownerToken))
	if delRec.Code != http.StatusOK {
		t.Fatalf("准备：删除 agent 失败 %d: %s", delRec.Code, delRec.Body.String())
	}
	rec = env.doJSON(t, http.MethodPost, "/groups/"+gid+"/members", map[string]any{"agentId": deadAgent}, bearer(ownerToken))
	requireGroupErr(t, rec, http.StatusBadRequest, "invalid_member")
	revAfterAgentSetup := groupRev(t, env)
	// 非法/缺失 agentId →400 invalid_member。
	for _, bad := range []map[string]any{{"agentId": "not-an-agent"}, {"agentId": "a999999"}, {}} {
		r := env.doJSON(t, http.MethodPost, "/groups/"+gid+"/members", bad, bearer(ownerToken))
		requireGroupErr(t, r, http.StatusBadRequest, "invalid_member")
	}
	if got := groupRev(t, env); got != revAfterAgentSetup {
		t.Fatalf("无效成员请求不应 bump rev: %d", got)
	}

	// 非成员（other 此时不在群）：GET 详情/消息 →404 conversation_not_found；群管理 →404 group_not_found。
	rec = env.doJSON(t, http.MethodGet, "/conversations/"+gid, nil, bearer(other.Token))
	if rec.Code != http.StatusNotFound || decodeMap(t, rec)["code"] != "conversation_not_found" {
		t.Fatalf("非成员 GET 群详情应 404 conversation_not_found: %d %s", rec.Code, rec.Body.String())
	}
	rec = env.doJSON(t, http.MethodPatch, "/groups/"+gid, map[string]any{"name": "越权"}, bearer(other.Token))
	requireGroupErr(t, rec, http.StatusNotFound, "group_not_found")
	rec = env.doJSON(t, http.MethodPost, "/groups/"+gid+"/members", map[string]any{"agentId": otherAgent}, bearer(other.Token))
	requireGroupErr(t, rec, http.StatusNotFound, "group_not_found")
	rec = env.doJSON(t, http.MethodDelete, "/groups/"+gid+"/members/agent/"+env.a1, nil, bearer(other.Token))
	requireGroupErr(t, rec, http.StatusNotFound, "group_not_found")
	rec = env.doJSON(t, http.MethodPost, "/groups/"+gid+"/dissolve", nil, bearer(other.Token))
	requireGroupErr(t, rec, http.StatusNotFound, "group_not_found")

	// harness 调全部群管理端点 →403 forbidden_role；无任何状态/rev 改变。
	beforeHarness := groupRev(t, env)
	for _, attempt := range []struct {
		method, path string
		body         any
	}{
		{http.MethodPost, "/groups", map[string]any{"name": "harness群"}},
		{http.MethodPatch, "/groups/" + gid, map[string]any{"name": "harness改名"}},
		{http.MethodPatch, "/groups/" + gid + "/settings", map[string]any{"agentInviteEnabled": false}},
		{http.MethodPost, "/groups/" + gid + "/members", map[string]any{"agentId": env.a1}},
		{http.MethodDelete, "/groups/" + gid + "/members/agent/" + env.a2, nil},
		{http.MethodPost, "/groups/" + gid + "/dissolve", nil},
	} {
		r := env.doJSON(t, attempt.method, attempt.path, attempt.body, bearer(env.harnessToken))
		if r.Code != http.StatusForbidden || decodeMap(t, r)["code"] != "forbidden_role" {
			t.Fatalf("harness %s %s 应 403 forbidden_role，实际 %d: %s", attempt.method, attempt.path, r.Code, r.Body.String())
		}
	}
	if got := groupRev(t, env); got != beforeHarness {
		t.Fatalf("harness 403 不应 bump rev: %d", got)
	}

	// agentInviteEnabled=false 后添加任何自有 agent（含 owner 自己）→403 agent_invite_disabled。
	rec = env.doJSON(t, http.MethodPatch, "/groups/"+gid+"/settings", map[string]any{"agentInviteEnabled": false}, bearer(ownerToken))
	if rec.Code != http.StatusOK {
		t.Fatalf("关 agent 邀请应 200: %d %s", rec.Code, rec.Body.String())
	}
	pending := groupCreateAgentForToken(t, env, ownerToken, "待加入助手")
	revOff := groupRev(t, env)
	rec = env.doJSON(t, http.MethodPost, "/groups/"+gid+"/members", map[string]any{"agentId": pending}, bearer(ownerToken))
	requireGroupErr(t, rec, http.StatusForbidden, "agent_invite_disabled")
	if got := groupRev(t, env); got != revOff {
		t.Fatalf("agent_invite_disabled 不应 bump rev: %d", got)
	}
	// 开回：同样 pending 可加（验证开关生效 + max_agents 旧列不参与：group_settings.max_agents=0）。
	rec = env.doJSON(t, http.MethodPatch, "/groups/"+gid+"/settings", map[string]any{"agentInviteEnabled": true}, bearer(ownerToken))
	if rec.Code != http.StatusOK {
		t.Fatalf("开 agent 邀请应 200: %d %s", rec.Code, rec.Body.String())
	}
	revOn := groupRev(t, env)
	rec = env.doJSON(t, http.MethodPost, "/groups/"+gid+"/members", map[string]any{"agentId": pending}, bearer(ownerToken))
	group = groupFromRecorder(t, rec)
	if !groupHasMember(group, "agent", pending, "member") || len(group["members"].([]any)) != 4 {
		t.Fatalf("开回后应可加 pending: %v", groupMemberKeys(group))
	}
	revPending := groupRev(t, env)
	if revPending != revOn+1 {
		t.Fatalf("加 pending 应 bump: %d→%d", revOn, revPending)
	}

	// 移除 agent：成功；rev+1；成员不再有；重复移除 404；owner 不可被移除；非法参数按码。
	rec = env.doJSON(t, http.MethodDelete, "/groups/"+gid+"/members/agent/"+env.a1, nil, bearer(ownerToken))
	group = groupFromRecorder(t, rec)
	if groupHasMember(group, "agent", env.a1, "member") || len(group["members"].([]any)) != 3 {
		t.Fatalf("移除 a1 后成员不符: %v", groupMemberKeys(group))
	}
	revRemove := groupRev(t, env)
	if revRemove != revPending+1 {
		t.Fatalf("移除 agent 应 bump一次: %d→%d", revPending, revRemove)
	}
	rec = env.doJSON(t, http.MethodDelete, "/groups/"+gid+"/members/agent/"+env.a1, nil, bearer(ownerToken))
	requireGroupErr(t, rec, http.StatusNotFound, "group_not_found")
	rec = env.doJSON(t, http.MethodDelete, "/groups/"+gid+"/members/account/"+env.account.AccountID, nil, bearer(ownerToken))
	requireGroupErr(t, rec, http.StatusForbidden, "cannot_remove_owner")
	rec = env.doJSON(t, http.MethodDelete, "/groups/"+gid+"/members/agent/a999999", nil, bearer(ownerToken))
	requireGroupErr(t, rec, http.StatusNotFound, "group_not_found")
	rec = env.doJSON(t, http.MethodDelete, "/groups/"+gid+"/members/robot/x", nil, bearer(ownerToken))
	requireGroupErr(t, rec, http.StatusBadRequest, "invalid_member")
	if got := groupRev(t, env); got != revRemove {
		t.Fatalf("被拒的移除操作不应 bump rev: %d", got)
	}
}

// TestGroupHTTPServerOwnerRoleAndNonOwnerPermissions 用 store.CreateConversation 种一个「created_by
// 不等于 owner」且有第二账号成员的群：owner 判定只看 members.role=owner；非 owner 成员的管理端点
// 一律 403 not_group_owner；但作为有效 account 成员，可添加自己的 agent（§4.4 口径）。
func TestGroupHTTPServerOwnerRoleAndNonOwnerPermissions(t *testing.T) {
	env := newGroupAPITestEnv(t)
	other := env.registerAccount(t, "小满")
	now := time.Now().UnixMilli()
	seeded, _, _, err := store.NewRepo(env.db).CreateConversation(context.Background(), domain.CreateConversationCommand{
		Type: domain.ConversationGroup, Title: "角色种子", CreatedBy: other.AccountID, // 故意不等于 owner
		Members: []domain.ConversationMember{
			{Kind: domain.KindAccount, ID: env.account.AccountID, Role: domain.RoleOwner, JoinedAt: now},
			{Kind: domain.KindAccount, ID: other.AccountID, Role: domain.RoleMember, JoinedAt: now},
			{Kind: domain.KindAgent, ID: env.a1, Role: domain.RoleMember, JoinedAt: now},
		},
		Now: now, ViewerAccountID: env.account.AccountID, ViewerDeviceID: "d1",
	})
	if err != nil {
		t.Fatalf("seed group conversation: %v", err)
	}
	gid := seeded.ConversationID
	if seeded.Settings == nil || seeded.Settings.MaxMembers != 50 {
		t.Fatalf("seed group 应有默认 settings: %+v", seeded.Settings)
	}
	rev0 := groupRev(t, env)

	// created_by 指向 other，但 owner role 是 env.account → owner 可改名。
	rec := env.doJSON(t, http.MethodPatch, "/groups/"+gid, map[string]any{"name": "按角色判定 owner"}, bearer(env.account.Token))
	renamed := groupFromRecorder(t, rec)
	if renamed["title"] != "按角色判定 owner" {
		t.Fatalf("按 role=owner 的账号应能改名: %+v", renamed)
	}
	rev1 := groupRev(t, env)
	if rev1 != rev0+1 {
		t.Fatalf("seed 群 owner 改名应 bump: %d→%d", rev0, rev1)
	}
	if !groupHasMember(renamed, "account", other.AccountID, "member") {
		t.Fatalf("seed 群应有非 owner 成员: %v", groupMemberKeys(renamed))
	}

	// 非 owner 成员（有效成员）：改群名/设置/移除/解散全部 403 not_group_owner；不 bump 不变状态。
	beforeDenied := groupRev(t, env)
	for _, attempt := range []struct {
		method, path string
		body         any
	}{
		{http.MethodPatch, "/groups/" + gid, map[string]any{"name": "非owner改名"}},
		{http.MethodPatch, "/groups/" + gid + "/settings", map[string]any{"agentInviteEnabled": false}},
		{http.MethodDelete, "/groups/" + gid + "/members/agent/" + env.a1, nil},
		{http.MethodPost, "/groups/" + gid + "/dissolve", nil},
	} {
		r := env.doJSON(t, attempt.method, attempt.path, attempt.body, bearer(other.Token))
		requireGroupErr(t, r, http.StatusForbidden, "not_group_owner")
	}
	if got := groupRev(t, env); got != beforeDenied {
		t.Fatalf("非 owner 被拒不应 bump rev: %d", got)
	}
	// 状态确实未变：owner 仍能读，a1 仍是成员，title 没被改。
	detailRec := env.doJSON(t, http.MethodGet, "/conversations/"+gid, nil, bearer(env.account.Token))
	if detailRec.Code != http.StatusOK {
		t.Fatalf("denied 后群应仍存在: %d %s", detailRec.Code, detailRec.Body.String())
	}
	detail, _ := decodeMap(t, detailRec)["conversation"].(map[string]any)
	if detail["title"] != "按角色判定 owner" || !groupHasMember(detail, "agent", env.a1, "member") {
		t.Fatalf("denied 操作竟改了群状态: %v", detail)
	}

	// 有效 account 成员（非 owner）可添加自己的 agent（§4.4）。
	otherAgent := groupCreateAgentForToken(t, env, other.Token, "小满群助手")
	revAfterAgentCreate := groupRev(t, env)
	rec = env.doJSON(t, http.MethodPost, "/groups/"+gid+"/members", map[string]any{"agentId": otherAgent}, bearer(other.Token))
	if rec.Code != http.StatusOK {
		t.Fatalf("非 owner 成员添加自己 agent 应 200: %d %s", rec.Code, rec.Body.String())
	}
	added := groupFromRecorder(t, rec)
	if !groupHasMember(added, "agent", otherAgent, "member") {
		t.Fatalf("非 owner 成员添加的 agent 未进群: %v", groupMemberKeys(added))
	}
	if got := groupRev(t, env); got != revAfterAgentCreate+1 {
		t.Fatalf("成功加 agent 应 bump 一次: %d→%d", revAfterAgentCreate, got)
	}

	// owner 移除该 agent / 改名仍可（owner 权限没被非 owner 流程污染）。
	rec = env.doJSON(t, http.MethodDelete, "/groups/"+gid+"/members/agent/"+otherAgent, nil, bearer(env.account.Token))
	group := groupFromRecorder(t, rec)
	if groupHasMember(group, "agent", otherAgent, "member") {
		t.Fatalf("owner 应能移除非 owner 成员加的 agent: %v", groupMemberKeys(group))
	}
}

// TestGroupHTTPMessagesUnreadReadWindowAndRemovedAgent 覆盖 group 复用现有 message/seq/read/unread：
// app 本人消息不计未读，自己 agent 的消息计未读；读取游标/分页/留档不变；移除 agent 后历史 sender 保留
// 且不能再发；重加后同一成员复活；消息/已读不 bump rev。
func TestGroupHTTPMessagesUnreadReadWindowAndRemovedAgent(t *testing.T) {
	env := newGroupAPITestEnv(t)
	ownerToken := env.account.Token
	rec := env.doJSON(t, http.MethodPost, "/groups", map[string]any{"name": "消息群", "agentIds": []string{env.a1}}, bearer(ownerToken))
	group := groupFromRecorder(t, rec)
	gid := group["conversationId"].(string)
	revAfterCreate := groupRev(t, env)
	oldJoinedAt := float64(0)
	for _, raw := range group["members"].([]any) {
		m := raw.(map[string]any)
		if m["kind"] == "agent" && m["id"] == env.a1 {
			oldJoinedAt, _ = m["joinedAt"].(float64)
		}
	}
	if oldJoinedAt <= 0 {
		t.Fatalf("群成员 a1 缺 joinedAt: %v", groupMemberKeys(group))
	}

	// app（owner 本人）发消息：sender=account 本人，seq=1，本人消息不计未读。
	rec = groupAPIMessage(t, env, ownerToken, gid, map[string]any{"clientMsgId": "g-app-1", "text": "owner hello"})
	if rec.Code != http.StatusOK {
		t.Fatalf("owner 发群消息应 200: %d %s", rec.Code, rec.Body.String())
	}
	msg := decodeMap(t, rec)["message"].(map[string]any)
	sender := msg["sender"].(map[string]any)
	if msg["seq"] != float64(1) || msg["conversationId"] != gid || sender["kind"] != "account" || sender["id"] != env.account.AccountID || sender["name"] != "阿岚" {
		t.Fatalf("app 群消息 sender/seq 不符: %s", rec.Body.String())
	}
	if got := groupRev(t, env); got != revAfterCreate {
		t.Fatalf("发消息不得 bump rev: %d→%d", revAfterCreate, got)
	}
	listed := findConversationInList(t, env.doJSON(t, http.MethodGet, "/conversations?limit=50", nil, bearer(ownerToken)), gid)
	if listed["lastSeq"] != float64(1) || listed["unread"] != float64(0) || listed["readSeq"] != float64(0) {
		t.Fatalf("本人发消息后 unread/lastSeq 不符（本人消息不计未读）: %+v", listed)
	}
	if lm, _ := listed["lastMessage"].(map[string]any); lm == nil || lm["preview"] != "owner hello" {
		t.Fatalf("lastMessage preview 未更新: %+v", listed["lastMessage"])
	}

	// harness 以自己 agent a1 发消息（asAgentId）：成功、sender=agent a1、seq=2、自己 agent 消息计未读。
	rec = env.doJSON(t, http.MethodPost, "/conversations/"+gid+"/messages",
		map[string]any{"clientMsgId": "g-a1-1", "text": "agent hello", "asAgentId": env.a1}, bearer(env.harnessToken))
	if rec.Code != http.StatusOK {
		t.Fatalf("harness 以群成员 a1 发消息应 200: %d %s", rec.Code, rec.Body.String())
	}
	a1msg := decodeMap(t, rec)["message"].(map[string]any)
	a1sender := a1msg["sender"].(map[string]any)
	if a1msg["seq"] != float64(2) || a1sender["kind"] != "agent" || a1sender["id"] != env.a1 || a1sender["name"] != "小助" {
		t.Fatalf("agent 群消息 sender/seq 不符: %s", rec.Body.String())
	}
	// 同 harness 的 a2 不在群内 →403 not_member（harness 因 a1 仍可见该群）；app 带 asAgentId →403 forbidden_role。
	rec = env.doJSON(t, http.MethodPost, "/conversations/"+gid+"/messages",
		map[string]any{"clientMsgId": "g-a2-bad", "text": "x", "asAgentId": env.a2}, bearer(env.harnessToken))
	if rec.Code != http.StatusForbidden || decodeMap(t, rec)["code"] != "not_member" {
		t.Fatalf("非成员 agent 发送应 403 not_member: %d %s", rec.Code, rec.Body.String())
	}
	rec = groupAPIMessage(t, env, ownerToken, gid, map[string]any{"clientMsgId": "g-app-bad", "text": "x", "asAgentId": env.a1})
	if rec.Code != http.StatusForbidden || decodeMap(t, rec)["code"] != "forbidden_role" {
		t.Fatalf("app 带 asAgentId 应 403 forbidden_role: %d %s", rec.Code, rec.Body.String())
	}
	if got := groupRev(t, env); got != revAfterCreate {
		t.Fatalf("agent 消息/被拒发送不得 bump rev: %d", got)
	}
	listed = findConversationInList(t, env.doJSON(t, http.MethodGet, "/conversations?limit=50", nil, bearer(ownerToken)), gid)
	if listed["lastSeq"] != float64(2) || listed["unread"] != float64(1) || listed["readSeq"] != float64(0) {
		t.Fatalf("自己 agent 消息应计未读1: %+v", listed)
	}

	// 窗口/分页复用现有 ListMessages：limit=1 最新→seq2, hasMore=true；beforeSeq=2→seq1, hasMore=false。
	pageRec := env.doJSON(t, http.MethodGet, "/conversations/"+gid+"/messages?limit=1", nil, bearer(ownerToken))
	if pageRec.Code != http.StatusOK {
		t.Fatalf("GET group messages 应 200: %d %s", pageRec.Code, pageRec.Body.String())
	}
	page := decodeMap(t, pageRec)
	msgs := page["messages"].([]any)
	if len(msgs) != 1 || msgs[0].(map[string]any)["seq"] != float64(2) || page["hasMore"] != true || page["lastSeq"] != float64(2) || page["retainedFromSeq"] != float64(1) {
		t.Fatalf("最新页不符: %s", pageRec.Body.String())
	}
	olderRec := env.doJSON(t, http.MethodGet, "/conversations/"+gid+"/messages?beforeSeq=2&limit=1", nil, bearer(ownerToken))
	older := decodeMap(t, olderRec)
	olderMsgs := older["messages"].([]any)
	if len(olderMsgs) != 1 || olderMsgs[0].(map[string]any)["seq"] != float64(1) || older["hasMore"] != false {
		t.Fatalf("beforeSeq 页不符: %s", olderRec.Body.String())
	}

	// read：readSeq=2、unread=0；不改 rev；/sync 的 cursors 能看到既有设备游标。
	readRec := env.doJSON(t, http.MethodPost, "/conversations/"+gid+"/read", map[string]any{"seq": 2}, bearer(ownerToken))
	if readRec.Code != http.StatusOK {
		t.Fatalf("group read 应 200: %d %s", readRec.Code, readRec.Body.String())
	}
	readState := decodeMap(t, readRec)
	if readState["readSeq"] != float64(2) || readState["lastSeq"] != float64(2) || readState["unread"] != float64(0) {
		t.Fatalf("group read 回执不符: %s", readRec.Body.String())
	}
	if got := groupRev(t, env); got != revAfterCreate {
		t.Fatalf("read 不得 bump rev: %d→%d", revAfterCreate, got)
	}
	listed = findConversationInList(t, env.doJSON(t, http.MethodGet, "/conversations?limit=50", nil, bearer(ownerToken)), gid)
	if listed["readSeq"] != float64(2) || listed["unread"] != float64(0) {
		t.Fatalf("read 后列表游标未更新: %+v", listed)
	}
	syncRec := env.doJSON(t, http.MethodGet, fmt.Sprintf("/sync?sinceRev=%d", revAfterCreate-1), nil, bearer(ownerToken))
	syncBody := decodeMap(t, syncRec)
	doc := syncBody["doc"].(map[string]any)
	foundCursor := false
	for _, raw := range doc["cursors"].([]any) {
		c := raw.(map[string]any)
		if c["conversationId"] == gid && c["readSeq"] == float64(2) {
			foundCursor = true
		}
	}
	if !foundCursor {
		t.Fatalf("sync cursors 未包含群 readSeq=2: %s", syncRec.Body.String())
	}

	// typing 复用现有群成员/事件路径，不落库、不 bump rev。
	typingRec := env.doJSON(t, http.MethodPost, "/conversations/"+gid+"/typing", map[string]any{"state": "start"}, bearer(ownerToken))
	if typingRec.Code != http.StatusOK {
		t.Fatalf("group typing 应 200: %d %s", typingRec.Code, typingRec.Body.String())
	}
	if got := groupRev(t, env); got != revAfterCreate {
		t.Fatalf("typing 不得 bump rev: %d→%d", revAfterCreate, got)
	}

	// 移除 a1：成员不再有；历史消息仍可读且 sender 快照保留；harness a1 不能再发（此时无任何活跃 agent 成员 →404）。
	remRec := env.doJSON(t, http.MethodDelete, "/groups/"+gid+"/members/agent/"+env.a1, nil, bearer(ownerToken))
	removed := groupFromRecorder(t, remRec)
	if groupHasMember(removed, "agent", env.a1, "member") {
		t.Fatalf("a1 移除后仍在 members: %v", groupMemberKeys(removed))
	}
	revRemoved := groupRev(t, env)
	if revRemoved != revAfterCreate+1 {
		t.Fatalf("移除 a1 应 bump once: %d→%d", revAfterCreate, revRemoved)
	}
	historyRec := env.doJSON(t, http.MethodGet, "/conversations/"+gid+"/messages?limit=50", nil, bearer(ownerToken))
	history := decodeMap(t, historyRec)["messages"].([]any)
	if len(history) != 2 || history[1].(map[string]any)["sender"].(map[string]any)["id"] != env.a1 || history[1].(map[string]any)["sender"].(map[string]any)["name"] != "小助" {
		t.Fatalf("移除后历史 sender 快照应保留: %s", historyRec.Body.String())
	}
	rec = env.doJSON(t, http.MethodPost, "/conversations/"+gid+"/messages",
		map[string]any{"clientMsgId": "g-a1-after-remove", "text": "x", "asAgentId": env.a1}, bearer(env.harnessToken))
	if rec.Code != http.StatusNotFound || decodeMap(t, rec)["code"] != "conversation_not_found" {
		t.Fatalf("移除后的 agent 发送应 404 conversation_not_found: %d %s", rec.Code, rec.Body.String())
	}
	// owner 仍可发文字消息（没被移除）；seq 继续沿用。
	rec = groupAPIMessage(t, env, ownerToken, gid, map[string]any{"clientMsgId": "g-app-after-remove", "text": "owner still here"})
	if rec.Code != http.StatusOK || decodeMap(t, rec)["message"].(map[string]any)["seq"] != float64(3) {
		t.Fatalf("owner 移除 agent 后发消息应 200 seq3: %d %s", rec.Code, rec.Body.String())
	}

	// 重加 a1：同一 agent 成员复活（left_at=NULL，可用/可发），joinedAt=now 不早于旧值；rev bump。
	time.Sleep(2 * time.Millisecond)
	readdRec := env.doJSON(t, http.MethodPost, "/groups/"+gid+"/members", map[string]any{"agentId": env.a1}, bearer(ownerToken))
	readded := groupFromRecorder(t, readdRec)
	if !groupHasMember(readded, "agent", env.a1, "member") {
		t.Fatalf("重加 a1 未复活: %v", groupMemberKeys(readded))
	}
	var newJoinedAt float64
	for _, raw := range readded["members"].([]any) {
		m := raw.(map[string]any)
		if m["kind"] == "agent" && m["id"] == env.a1 {
			newJoinedAt, _ = m["joinedAt"].(float64)
		}
	}
	if newJoinedAt < oldJoinedAt {
		t.Fatalf("重加后 joinedAt 应刷新为 now: old=%v new=%v", oldJoinedAt, newJoinedAt)
	}
	revReadd := groupRev(t, env)
	if revReadd != revRemoved+1 {
		t.Fatalf("重加 a1 应 bump once: %d→%d", revRemoved, revReadd)
	}
	rec = env.doJSON(t, http.MethodPost, "/conversations/"+gid+"/messages",
		map[string]any{"clientMsgId": "g-a1-back", "text": "agent is back", "asAgentId": env.a1}, bearer(env.harnessToken))
	if rec.Code != http.StatusOK || decodeMap(t, rec)["message"].(map[string]any)["seq"] != float64(4) {
		t.Fatalf("重加 a1 后应可再发 seq4: %d %s", rec.Code, rec.Body.String())
	}
	if got := groupRev(t, env); got != revReadd {
		t.Fatalf("重加后的消息不得 bump rev: %d", got)
	}
}

// seedGroupOwnedAgents 直接 seed N 个 owner 的未删除 agent（超过账号常规 20 上限的测试数据，
// 用于验证群 50 上限与服务端硬上限；不经 HTTP，不改变 group 路径）。
func seedGroupOwnedAgents(t *testing.T, env *groupAPITestEnv, count int) []string {
	t.Helper()
	now := time.Now().UnixMilli()
	ids := make([]string, 0, count)
	for i := 0; i < count; i++ {
		id := fmt.Sprintf("a80%03d", i)
		agent := &store.AgentRecord{
			ID: id, OwnerAccountID: env.account.AccountID, Name: fmt.Sprintf("限额助手%d", i),
			Avatar: "", Visibility: "private", CreatedAt: now + int64(i), UpdatedAt: now + int64(i),
		}
		if err := store.CreateAgent(context.Background(), env.db, agent); err != nil {
			t.Fatalf("seed agent %s: %v", id, err)
		}
		ids = append(ids, id)
	}
	return ids
}

// TestGroupHTTPLimitsAccountPlusAgentAndHardCap 验证：50 是 owner+agent 合计上限；50+1 建群/超限加
// 均 409 member_limit_exceeded；max_agents 旧列不参与；服务端硬上限可配置且 min(50,hard) 生效。
func TestGroupHTTPLimitsAccountPlusAgentAndHardCap(t *testing.T) {
	env := newGroupAPITestEnv(t)
	ids := seedGroupOwnedAgents(t, env, 51)
	rev0 := groupRev(t, env)

	// 初始 1 owner + 50 agent = 51 > 50 → 拒绝，bump 不产生。
	rec := env.doJSON(t, http.MethodPost, "/groups", map[string]any{"name": "超限群", "agentIds": ids[:50]}, bearer(env.account.Token))
	requireGroupErr(t, rec, http.StatusConflict, "member_limit_exceeded")
	if got := groupRev(t, env); got != rev0 {
		t.Fatalf("超限建群不应 bump rev: %d", got)
	}
	// 1 owner + 49 agent = 50 → 允许。
	rec = env.doJSON(t, http.MethodPost, "/groups", map[string]any{"name": "满员群", "agentIds": ids[:49]}, bearer(env.account.Token))
	group := groupFromRecorder(t, rec)
	gid := group["conversationId"].(string)
	if len(group["members"].([]any)) != 50 || groupSettingsOf(t, group)["maxMembers"] != float64(50) {
		t.Fatalf("满员群应 owner+49 agent=50: members=%d settings=%v", len(group["members"].([]any)), groupSettingsOf(t, group))
	}
	revFull := groupRev(t, env)
	if revFull != rev0+1 {
		t.Fatalf("满员建群应 bump 一次: %d→%d", rev0, revFull)
	}
	// 第 51 个 agent（总 51）→409；rev 不变；成员仍 50。
	rec = env.doJSON(t, http.MethodPost, "/groups/"+gid+"/members", map[string]any{"agentId": ids[49]}, bearer(env.account.Token))
	requireGroupErr(t, rec, http.StatusConflict, "member_limit_exceeded")
	if got := groupRev(t, env); got != revFull {
		t.Fatalf("超限加 agent 不应 bump rev: %d", got)
	}
	detailRec := env.doJSON(t, http.MethodGet, "/conversations/"+gid, nil, bearer(env.account.Token))
	detail, _ := decodeMap(t, detailRec)["conversation"].(map[string]any)
	if len(detail["members"].([]any)) != 50 {
		t.Fatalf("超限后成员数应仍 50: %d", len(detail["members"].([]any)))
	}

	// 硬上限是服务端配置：hardMax=2 时，owner+2=3 的建群/添加都被拒（min(50, hardMax) 生效）。
	envHard := newGroupAPITestEnvWithHardMax(t, 2)
	rec = envHard.doJSON(t, http.MethodPost, "/groups", map[string]any{"name": "硬上限建群", "agentIds": []string{envHard.a1, envHard.a2}}, bearer(envHard.account.Token))
	requireGroupErr(t, rec, http.StatusConflict, "member_limit_exceeded")
	rec = envHard.doJSON(t, http.MethodPost, "/groups", map[string]any{"name": "硬上限建群2", "agentIds": []string{envHard.a1}}, bearer(envHard.account.Token))
	hardGroup := groupFromRecorder(t, rec)
	hardGID := hardGroup["conversationId"].(string)
	if len(hardGroup["members"].([]any)) != 2 || groupSettingsOf(t, hardGroup)["maxMembers"] != float64(50) {
		t.Fatalf("hardMax=2 下 owner+a1 应允许且 maxMembers DTO 仍50: %s", rec.Body.String())
	}
	rec = envHard.doJSON(t, http.MethodPost, "/groups/"+hardGID+"/members", map[string]any{"agentId": envHard.a2}, bearer(envHard.account.Token))
	requireGroupErr(t, rec, http.StatusConflict, "member_limit_exceeded")
}

// TestGroupHTTPDissolveSyncAndRevTransitions 验证结构操作各 bump 一次且 /sync diff 带出新结构，
// 消息/已读不 bump；解散后列表/sync 不再返回，会话/消息/管理端点统一 404。
func TestGroupHTTPDissolveSyncAndRevTransitions(t *testing.T) {
	env := newGroupAPITestEnv(t)
	ownerToken := env.account.Token

	rev0 := groupRev(t, env)
	rec := env.doJSON(t, http.MethodPost, "/groups", map[string]any{"name": "同步群", "agentIds": []string{env.a1}}, bearer(ownerToken))
	group := groupFromRecorder(t, rec)
	gid := group["conversationId"].(string)
	revCreate := groupRev(t, env)
	if revCreate != rev0+1 {
		t.Fatalf("建群 rev +1: %d→%d", rev0, revCreate)
	}
	// 改名 → rev+1，/sync since 上一 rev 见到新 title。
	rec = env.doJSON(t, http.MethodPatch, "/groups/"+gid, map[string]any{"name": "同步群-改名"}, bearer(ownerToken))
	if rec.Code != http.StatusOK {
		t.Fatalf("改名应 200: %d %s", rec.Code, rec.Body.String())
	}
	revRename := groupRev(t, env)
	if revRename != revCreate+1 {
		t.Fatalf("改名 rev +1: %d→%d", revCreate, revRename)
	}
	syncTitleRec := env.doJSON(t, http.MethodGet, fmt.Sprintf("/sync?sinceRev=%d", revCreate), nil, bearer(ownerToken))
	if syncTitle := findSyncConversation(t, syncTitleRec, gid); syncTitle == nil || syncTitle["title"] != "同步群-改名" {
		t.Fatalf("/sync 未带出改名后的群: %s", syncTitleRec.Body.String())
	}
	// 改设置 → rev+1，/sync 见到新 settings。
	rec = env.doJSON(t, http.MethodPatch, "/groups/"+gid+"/settings", map[string]any{"userInvitePolicy": "all_members", "agentInviteEnabled": true}, bearer(ownerToken))
	if rec.Code != http.StatusOK {
		t.Fatalf("改设置应 200: %d %s", rec.Code, rec.Body.String())
	}
	revSettings := groupRev(t, env)
	if revSettings != revRename+1 {
		t.Fatalf("改设置 rev +1: %d→%d", revRename, revSettings)
	}
	syncSetRec := env.doJSON(t, http.MethodGet, fmt.Sprintf("/sync?sinceRev=%d", revRename), nil, bearer(ownerToken))
	if syncSet := findSyncConversation(t, syncSetRec, gid); syncSet == nil || groupSettingsOf(t, syncSet)["userInvitePolicy"] != "all_members" {
		t.Fatalf("/sync 未带出设置的更新: %s", syncSetRec.Body.String())
	}
	// 加成员 → rev+1，/sync 见到 a2。
	rec = env.doJSON(t, http.MethodPost, "/groups/"+gid+"/members", map[string]any{"agentId": env.a2}, bearer(ownerToken))
	if rec.Code != http.StatusOK {
		t.Fatalf("加 a2 应 200: %d %s", rec.Code, rec.Body.String())
	}
	revAdd := groupRev(t, env)
	if revAdd != revSettings+1 {
		t.Fatalf("加成员 rev +1: %d→%d", revSettings, revAdd)
	}
	syncAddRec := env.doJSON(t, http.MethodGet, fmt.Sprintf("/sync?sinceRev=%d", revSettings), nil, bearer(ownerToken))
	if syncAdd := findSyncConversation(t, syncAddRec, gid); syncAdd == nil || !groupHasMember(syncAdd, "agent", env.a2, "member") {
		t.Fatalf("/sync 未带出新增成员: %s", syncAddRec.Body.String())
	}
	// 消息/已读不 bump rev：发一条消息并 read，current rev 仍为 revAdd；sinceRev=revAdd 应 unchanged。
	rec = groupAPIMessage(t, env, ownerToken, gid, map[string]any{"clientMsgId": "g-sync-msg", "text": "sync-secret-text"})
	if rec.Code != http.StatusOK {
		t.Fatalf("发消息应 200: %d %s", rec.Code, rec.Body.String())
	}
	rec = env.doJSON(t, http.MethodPost, "/conversations/"+gid+"/read", map[string]any{"seq": 1}, bearer(ownerToken))
	if rec.Code != http.StatusOK {
		t.Fatalf("read 应 200: %d %s", rec.Code, rec.Body.String())
	}
	if got := groupRev(t, env); got != revAdd {
		t.Fatalf("消息/已读不得 bump rev: %d→%d", revAdd, got)
	}
	sameRevRec := env.doJSON(t, http.MethodGet, fmt.Sprintf("/sync?sinceRev=%d", revAdd), nil, bearer(ownerToken))
	sameRev := decodeMap(t, sameRevRec)
	if sameRev["unchanged"] != true || sameRev["doc"] != nil {
		t.Fatalf("消息/已读后 same sinceRev 应 unchanged: %s", sameRevRec.Body.String())
	}
	// full sync 不带消息正文/lastMessage（只有结构）。
	fullRec := env.doJSON(t, http.MethodGet, fmt.Sprintf("/sync?sinceRev=%d", revSettings), nil, bearer(ownerToken))
	if strings.Contains(fullRec.Body.String(), "sync-secret-text") || strings.Contains(fullRec.Body.String(), "lastMessage") {
		t.Fatalf("sync 不得带消息正文/lastMessage: %s", fullRec.Body.String())
	}
	// 移除成员 → rev+1。
	rec = env.doJSON(t, http.MethodDelete, "/groups/"+gid+"/members/agent/"+env.a2, nil, bearer(ownerToken))
	if rec.Code != http.StatusOK {
		t.Fatalf("移除 a2 应 200: %d %s", rec.Code, rec.Body.String())
	}
	revRemove := groupRev(t, env)
	if revRemove != revAdd+1 {
		t.Fatalf("移除成员 rev +1: %d→%d", revAdd, revRemove)
	}
	syncRemoveRec := env.doJSON(t, http.MethodGet, fmt.Sprintf("/sync?sinceRev=%d", revAdd), nil, bearer(ownerToken))
	if syncRemove := findSyncConversation(t, syncRemoveRec, gid); syncRemove == nil || groupHasMember(syncRemove, "agent", env.a2, "member") {
		t.Fatalf("/sync 未带出移除后的成员: %s", syncRemoveRec.Body.String())
	}
	// 解散 → rev+1，返回 ok:true（无 group）。
	rec = env.doJSON(t, http.MethodPost, "/groups/"+gid+"/dissolve", nil, bearer(ownerToken))
	if rec.Code != http.StatusOK {
		t.Fatalf("解散应 200: %d %s", rec.Code, rec.Body.String())
	}
	if payload := decodeMap(t, rec); payload["ok"] != true || payload["group"] != nil {
		t.Fatalf("解散响应应只有 ok:true: %s", rec.Body.String())
	}
	revDissolve := groupRev(t, env)
	if revDissolve != revRemove+1 {
		t.Fatalf("解散 rev +1: %d→%d", revRemove, revDissolve)
	}
	// 列表不再有；详情/消息/read 404 conversation_not_found；管理端点 404 group_not_found。
	listRec := env.doJSON(t, http.MethodGet, "/conversations?limit=50", nil, bearer(ownerToken))
	if items, _ := decodeMap(t, listRec)["conversations"].([]any); len(items) != 0 {
		t.Fatalf("解散后列表应不含群: %s", listRec.Body.String())
	}
	rec = env.doJSON(t, http.MethodGet, "/conversations/"+gid, nil, bearer(ownerToken))
	if rec.Code != http.StatusNotFound || decodeMap(t, rec)["code"] != "conversation_not_found" {
		t.Fatalf("解散后 GET 详情应 404 conversation_not_found: %d %s", rec.Code, rec.Body.String())
	}
	rec = env.doJSON(t, http.MethodGet, "/conversations/"+gid+"/messages", nil, bearer(ownerToken))
	if rec.Code != http.StatusNotFound || decodeMap(t, rec)["code"] != "conversation_not_found" {
		t.Fatalf("解散后 GET messages 应 404 conversation_not_found: %d %s", rec.Code, rec.Body.String())
	}
	rec = groupAPIMessage(t, env, ownerToken, gid, map[string]any{"clientMsgId": "g-after-dissolve", "text": "x"})
	if rec.Code != http.StatusNotFound || decodeMap(t, rec)["code"] != "conversation_not_found" {
		t.Fatalf("解散后 POST messages 应 404 conversation_not_found: %d %s", rec.Code, rec.Body.String())
	}
	rec = env.doJSON(t, http.MethodPost, "/conversations/"+gid+"/read", map[string]any{"seq": 1}, bearer(ownerToken))
	if rec.Code != http.StatusNotFound || decodeMap(t, rec)["code"] != "conversation_not_found" {
		t.Fatalf("解散后 read 应 404 conversation_not_found: %d %s", rec.Code, rec.Body.String())
	}
	for _, attempt := range []struct {
		method, path string
		body         any
	}{
		{http.MethodPatch, "/groups/" + gid, map[string]any{"name": "解散后"}},
		{http.MethodPatch, "/groups/" + gid + "/settings", map[string]any{"agentInviteEnabled": false}},
		{http.MethodPost, "/groups/" + gid + "/members", map[string]any{"agentId": env.a1}},
		{http.MethodDelete, "/groups/" + gid + "/members/agent/" + env.a1, nil},
		{http.MethodPost, "/groups/" + gid + "/dissolve", nil},
	} {
		r := env.doJSON(t, attempt.method, attempt.path, attempt.body, bearer(ownerToken))
		requireGroupErr(t, r, http.StatusNotFound, "group_not_found")
	}
	if got := groupRev(t, env); got != revDissolve {
		t.Fatalf("解散后被拒操作不得 bump rev: %d", got)
	}
	// /sync 后所有 doc 不再带该群；same sinceRev unchanged。
	syncGoneRec := env.doJSON(t, http.MethodGet, fmt.Sprintf("/sync?sinceRev=%d", revRemove), nil, bearer(ownerToken))
	if findSyncConversation(t, syncGoneRec, gid) != nil {
		t.Fatalf("解散后 /sync 仍返回群: %s", syncGoneRec.Body.String())
	}
	syncGone := decodeMap(t, syncGoneRec)
	if syncGone["rev"] != float64(revDissolve) || syncGone["unchanged"] == true {
		t.Fatalf("解散后 sync rev/unchanged 不符: %+v", syncGone)
	}
	unchangedAfter := env.doJSON(t, http.MethodGet, fmt.Sprintf("/sync?sinceRev=%d", revDissolve), nil, bearer(ownerToken))
	if decodeMap(t, unchangedAfter)["unchanged"] != true {
		t.Fatalf("解散后 same rev 应 unchanged: %s", unchangedAfter.Body.String())
	}
}

// TestGroupHTTPCreateValidationVisibilityIsolation 覆盖创建期错误码、默认邀请开关、maxMembers 不可写、
// agent 归属/删除校验、agentIds 去重、40 码点边界、缺失资源 404，并显式确认私有 visibility agent
// 仍可被 owner 拉群（群路径不看 visibility）。
func TestGroupHTTPCreateValidationVisibilityIsolation(t *testing.T) {
	env := newGroupAPITestEnv(t)
	ownerToken := env.account.Token

	// 明确 a1 是 visibility=private（POST /agents 默认），随后群创建/添加仍通过 → 不读 visibility 门禁。
	agentRec := env.doJSON(t, http.MethodGet, "/agents/"+env.a1, nil, bearer(ownerToken))
	if agentRec.Code != http.StatusOK {
		t.Fatalf("GET a1 应 200: %d %s", agentRec.Code, agentRec.Body.String())
	}
	a1view, _ := decodeMap(t, agentRec)["agent"].(map[string]any)
	if a1view["visibility"] != "private" {
		t.Fatalf("测试前提：a1 应默认 private visibility，实际 %+v", a1view["visibility"])
	}

	rev0 := groupRev(t, env)
	for _, bad := range []string{"", "   ", "a\x01b", strings.Repeat("群", 41)} {
		rec := env.doJSON(t, http.MethodPost, "/groups", map[string]any{"name": bad, "agentIds": []string{env.a1}}, bearer(ownerToken))
		requireGroupErr(t, rec, http.StatusBadRequest, "invalid_group_name")
	}
	rec := env.doJSON(t, http.MethodPost, "/groups", map[string]any{"agentIds": []string{env.a1}}, bearer(ownerToken))
	requireGroupErr(t, rec, http.StatusBadRequest, "invalid_group_name")
	if got := groupRev(t, env); got != rev0 {
		t.Fatalf("非法名称建群不应 bump rev: %d", got)
	}

	// agentIds 类型/形状错误 →400 invalid_member。
	for _, bad := range []any{"a1", []any{"not-an-agent"}, []any{123}} {
		rec = env.doJSON(t, http.MethodPost, "/groups", map[string]any{"name": "错误agent列表", "agentIds": bad}, bearer(ownerToken))
		requireGroupErr(t, rec, http.StatusBadRequest, "invalid_member")
	}
	// 别人的 agent →400 invalid_member。
	other := env.registerAccount(t, "小满")
	otherAgent := groupCreateAgentForToken(t, env, other.Token, "小满助手")
	rec = env.doJSON(t, http.MethodPost, "/groups", map[string]any{"name": "拉别人agent", "agentIds": []string{otherAgent}}, bearer(ownerToken))
	requireGroupErr(t, rec, http.StatusBadRequest, "invalid_member")
	// 已删除 agent →400 invalid_member。
	deadAgent := groupCreateAgentForToken(t, env, ownerToken, "已删建群助手")
	if delRec := env.doJSON(t, http.MethodDelete, "/agents/"+deadAgent, nil, bearer(ownerToken)); delRec.Code != http.StatusOK {
		t.Fatalf("准备：删 agent 失败: %d %s", delRec.Code, delRec.Body.String())
	}
	rec = env.doJSON(t, http.MethodPost, "/groups", map[string]any{"name": "拉已删agent", "agentIds": []string{deadAgent}}, bearer(ownerToken))
	requireGroupErr(t, rec, http.StatusBadRequest, "invalid_member")

	// 建群 settings.agentInviteEnabled=false 且带 agentIds →403 agent_invite_disabled；
	// 空 agentIds 的关闭邀请群可以建（只有 owner），settings 保持 false。
	rec = env.doJSON(t, http.MethodPost, "/groups", map[string]any{
		"name": "关闭邀请带 agent", "agentIds": []string{env.a1}, "settings": map[string]any{"agentInviteEnabled": false},
	}, bearer(ownerToken))
	requireGroupErr(t, rec, http.StatusForbidden, "agent_invite_disabled")
	rec = env.doJSON(t, http.MethodPost, "/groups", map[string]any{
		"name": "关闭邀请空群", "settings": map[string]any{"agentInviteEnabled": false},
	}, bearer(ownerToken))
	closedGroup := groupFromRecorder(t, rec)
	if len(closedGroup["members"].([]any)) != 1 || groupSettingsOf(t, closedGroup)["agentInviteEnabled"] != false {
		t.Fatalf("关闭邀请空群应 owner-only 可建: %s", rec.Body.String())
	}
	// 建群 settings 不允许 maxMembers/未知字段，policy 必须枚举。
	for _, bad := range []map[string]any{{"maxMembers": 30}, {"nope": true}, {"userInvitePolicy": "all"}} {
		rec = env.doJSON(t, http.MethodPost, "/groups", map[string]any{"name": "坏设置", "settings": bad}, bearer(ownerToken))
		if rec.Code != http.StatusBadRequest || decodeMap(t, rec)["code"] != "invalid_request" {
			t.Fatalf("创建坏 settings 应 400 invalid_request: %d %s", rec.Code, rec.Body.String())
		}
	}

	// agentIds 去重 + 40 码点边界（trim 后 40 命中边界）可成功；重复 a1 只计 1 个 agent。
	forty := strings.Repeat("群", 40)
	rec = env.doJSON(t, http.MethodPost, "/groups", map[string]any{"name": "  " + forty + "  ", "agentIds": []string{env.a1, env.a1}}, bearer(ownerToken))
	dedupGroup := groupFromRecorder(t, rec)
	if dedupGroup["title"] != forty || len(dedupGroup["members"].([]any)) != 2 || !groupHasMember(dedupGroup, "agent", env.a1, "member") {
		t.Fatalf("agentIds 去重/40码点边界创建不符: %s", rec.Body.String())
	}

	// 缺失/不存在：
	rec = env.doJSON(t, http.MethodGet, "/conversations/g999999", nil, bearer(ownerToken))
	if rec.Code != http.StatusNotFound || decodeMap(t, rec)["code"] != "conversation_not_found" {
		t.Fatalf("不存在会话详情应 404 conversation_not_found: %d %s", rec.Code, rec.Body.String())
	}
	rec = env.doJSON(t, http.MethodPatch, "/groups/g999999", map[string]any{"name": "x"}, bearer(ownerToken))
	requireGroupErr(t, rec, http.StatusNotFound, "group_not_found")
	rec = env.doJSON(t, http.MethodGet, "/conversations/g999999/messages", nil, bearer(ownerToken))
	if rec.Code != http.StatusNotFound || decodeMap(t, rec)["code"] != "conversation_not_found" {
		t.Fatalf("不存在会话消息应 404 conversation_not_found: %d %s", rec.Code, rec.Body.String())
	}
}
