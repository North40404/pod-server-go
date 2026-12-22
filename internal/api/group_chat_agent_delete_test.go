package api

import (
	"fmt"
	"net/http"
	"testing"
)

// TestGroupHTTPDeleteAgentAutoLeavesGroups 覆盖 task-17：DELETE /agents/{id} 在同一事务把 a1 从
// 所有活跃群软移出（left_at=now），成员列表/计数减少；rev bump 后 /sync 带出新 members；历史消息
// 与 sender 快照保留；已删 agent 再加群 invalid_member；不动的群与旧 DM 语义不受影响。
func TestGroupHTTPDeleteAgentAutoLeavesGroups(t *testing.T) {
	env := newGroupAPITestEnv(t)
	ownerToken := env.account.Token

	// 旧 DM（a1 为 member）用于验证删除 agent 不会改 DM 成员行。
	dmRec := env.doJSON(t, http.MethodPost, "/conversations", map[string]any{"type": "dm_agent", "agentId": env.a1}, bearer(ownerToken))
	if dmRec.Code != http.StatusOK {
		t.Fatalf("建 dm_agent 应 200: %d %s", dmRec.Code, dmRec.Body.String())
	}
	dm := decodeMap(t, dmRec)["conversation"].(map[string]any)
	dmID := dm["conversationId"].(string)

	createGroup := func(name string, agentIDs []string) map[string]any {
		rec := env.doJSON(t, http.MethodPost, "/groups", map[string]any{"name": name, "agentIds": agentIDs}, bearer(ownerToken))
		return groupFromRecorder(t, rec)
	}
	g1 := createGroup("删除退群群一", []string{env.a1, env.a2})
	g2 := createGroup("删除退群群二", []string{env.a1})
	g3 := createGroup("未含a1的群", []string{env.a2})
	g1ID, g2ID, g3ID := g1["conversationId"].(string), g2["conversationId"].(string), g3["conversationId"].(string)
	if len(g1["members"].([]any)) != 3 || len(g2["members"].([]any)) != 2 || len(g3["members"].([]any)) != 2 {
		t.Fatalf("删除前群成员数不符: g1=%d g2=%d g3=%d", len(g1["members"].([]any)), len(g2["members"].([]any)), len(g3["members"].([]any)))
	}

	// 删除前用 a1（harness + asAgentId）在两个群各发一条历史消息。
	for i, gid := range []string{g1ID, g2ID} {
		rec := env.doJSON(t, http.MethodPost, "/conversations/"+gid+"/messages",
			map[string]any{"clientMsgId": fmt.Sprintf("g-auto-del-history-%d", i+1), "text": fmt.Sprintf("a1 历史消息%d", i+1), "asAgentId": env.a1},
			bearer(env.harnessToken))
		if rec.Code != http.StatusOK {
			t.Fatalf("删除前 a1 向群发消息应 200: %d %s", rec.Code, rec.Body.String())
		}
	}

	revBefore := groupRev(t, env)
	delRec := env.doJSON(t, http.MethodDelete, "/agents/"+env.a1, nil, bearer(ownerToken))
	if delRec.Code != http.StatusOK {
		t.Fatalf("DELETE /agents/a1 应 200: %d %s", delRec.Code, delRec.Body.String())
	}
	delPayload := decodeMap(t, delRec)
	if delPayload["ok"] != true || delPayload["agentId"] != env.a1 || delPayload["deletedAt"] == nil {
		t.Fatalf("DELETE agent 响应不符: %s", delRec.Body.String())
	}
	revAfter := groupRev(t, env)
	if revAfter != revBefore+1 {
		t.Fatalf("删除 agent 应 bump 全局 rev 一次（覆盖所有受影响群）: %d→%d", revBefore, revAfter)
	}

	// 两个受影响群：members 不含 a1、members 数各减1；g3 不变。
	detail := func(gid string) map[string]any {
		rec := env.doJSON(t, http.MethodGet, "/conversations/"+gid, nil, bearer(ownerToken))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s 应 200: %d %s", gid, rec.Code, rec.Body.String())
		}
		return decodeMap(t, rec)["conversation"].(map[string]any)
	}
	g1After := detail(g1ID)
	g2After := detail(g2ID)
	g3After := detail(g3ID)
	if groupHasMember(g1After, "agent", env.a1, "member") || len(g1After["members"].([]any)) != 2 || !groupHasMember(g1After, "agent", env.a2, "member") {
		t.Fatalf("g1 删 agent 后应只剩 owner+a2: %v", groupMemberKeys(g1After))
	}
	if groupHasMember(g2After, "agent", env.a1, "member") || len(g2After["members"].([]any)) != 1 || !groupHasMember(g2After, "account", env.account.AccountID, "owner") {
		t.Fatalf("g2 删 agent 后应只剩 owner: %v", groupMemberKeys(g2After))
	}
	if !groupHasMember(g3After, "agent", env.a2, "member") || len(g3After["members"].([]any)) != 2 || groupHasMember(g3After, "agent", env.a1, "member") {
		t.Fatalf("不含 a1 的 g3 不应被改: %v", groupMemberKeys(g3After))
	}
	// 列表同源反映成员减少（不能只在 detail 里过滤）。
	listRec := env.doJSON(t, http.MethodGet, "/conversations?limit=50", nil, bearer(ownerToken))
	for _, gid := range []string{g1ID, g2ID} {
		listed := findConversationInList(t, listRec, gid)
		if listed == nil || groupHasMember(listed, "agent", env.a1, "member") {
			t.Fatalf("列表仍含已退群 a1: %s", listRec.Body.String())
		}
	}
	if listed := findConversationInList(t, listRec, g3ID); listed == nil || !groupHasMember(listed, "agent", env.a2, "member") {
		t.Fatalf("列表 g3 应不受影响: %s", listRec.Body.String())
	}

	// /sync since revBefore：同一次 rev bump 后完整 doc 的 g1/g2 新 members 均不含 a1；g3 不变。
	syncRec := env.doJSON(t, http.MethodGet, fmt.Sprintf("/sync?sinceRev=%d", revBefore), nil, bearer(ownerToken))
	syncPayload := decodeMap(t, syncRec)
	if syncPayload["rev"] != float64(revAfter) || syncPayload["doc"] == nil {
		t.Fatalf("/sync 应返回新 rev 的完整 doc: %s", syncRec.Body.String())
	}
	if s1 := findSyncConversation(t, syncRec, g1ID); s1 == nil || groupHasMember(s1, "agent", env.a1, "member") || len(s1["members"].([]any)) != 2 {
		t.Fatalf("/sync g1 未反映 a1 退群: %s", syncRec.Body.String())
	}
	if s2 := findSyncConversation(t, syncRec, g2ID); s2 == nil || groupHasMember(s2, "agent", env.a1, "member") || len(s2["members"].([]any)) != 1 {
		t.Fatalf("/sync g2 未反映 a1 退群: %s", syncRec.Body.String())
	}
	if s3 := findSyncConversation(t, syncRec, g3ID); s3 == nil || !groupHasMember(s3, "agent", env.a2, "member") {
		t.Fatalf("/sync g3 不应受影响: %s", syncRec.Body.String())
	}

	// 历史消息仍在、sender 快照仍是 a1（不删消息、不改 sender snapshot）。
	for i, gid := range []string{g1ID, g2ID} {
		histRec := env.doJSON(t, http.MethodGet, "/conversations/"+gid+"/messages?limit=20", nil, bearer(ownerToken))
		if histRec.Code != http.StatusOK {
			t.Fatalf("删 agent 后读群历史应 200: %d %s", histRec.Code, histRec.Body.String())
		}
		msgs, _ := decodeMap(t, histRec)["messages"].([]any)
		if len(msgs) != 1 {
			t.Fatalf("删 agent 后群 %s 历史应仍1条: %s", gid, histRec.Body.String())
		}
		msg := msgs[0].(map[string]any)
		sender := msg["sender"].(map[string]any)
		if msg["text"] != fmt.Sprintf("a1 历史消息%d", i+1) || sender["kind"] != "agent" || sender["id"] != env.a1 || sender["name"] != "小助" {
			t.Fatalf("群 %s 历史 sender 快照丢失: %s", gid, histRec.Body.String())
		}
	}

	// 已删 agent 不能再加回（不是 409 already_member，而是 invalid_member）；拒绝不 bump rev。
	readdRec := env.doJSON(t, http.MethodPost, "/groups/"+g1ID+"/members", map[string]any{"agentId": env.a1}, bearer(ownerToken))
	requireGroupErr(t, readdRec, http.StatusBadRequest, "invalid_member")
	if got := groupRev(t, env); got != revAfter {
		t.Fatalf("已删 agent 加回被拒不应 bump rev: %d→%d", revAfter, got)
	}

	// 已删 agent 也不能再以 asAgentId 发送：g1 仍有 a2（同 harness 可见）→403 not_member；
	// g2 已无任何活跃 agent → 现有 B13 的 404 conversation_not_found。
	afterG1 := env.doJSON(t, http.MethodPost, "/conversations/"+g1ID+"/messages",
		map[string]any{"clientMsgId": "g-auto-del-after1", "text": "x", "asAgentId": env.a1}, bearer(env.harnessToken))
	if afterG1.Code != http.StatusForbidden || decodeMap(t, afterG1)["code"] != "not_member" {
		t.Fatalf("g1 已删 a1 发送应 403 not_member: %d %s", afterG1.Code, afterG1.Body.String())
	}
	afterG2 := env.doJSON(t, http.MethodPost, "/conversations/"+g2ID+"/messages",
		map[string]any{"clientMsgId": "g-auto-del-after2", "text": "x", "asAgentId": env.a1}, bearer(env.harnessToken))
	if afterG2.Code != http.StatusNotFound || decodeMap(t, afterG2)["code"] != "conversation_not_found" {
		t.Fatalf("g2 已删 a1 发送应 404 conversation_not_found: %d %s", afterG2.Code, afterG2.Body.String())
	}

	// 旧 DM 成员行不能被动：a1 仍是 DM member；旧 DM 只读语义（删除 agent 后发消息 403 conversation_read_only）保持。
	dmAfterRec := env.doJSON(t, http.MethodGet, "/conversations/"+dmID, nil, bearer(ownerToken))
	if dmAfterRec.Code != http.StatusOK {
		t.Fatalf("删 agent 后旧 DM 详情应仍 200: %d %s", dmAfterRec.Code, dmAfterRec.Body.String())
	}
	dmAfter := decodeMap(t, dmAfterRec)["conversation"].(map[string]any)
	if !groupHasMember(dmAfter, "agent", env.a1, "member") || len(dmAfter["members"].([]any)) != 2 {
		t.Fatalf("删 agent 不应改 DM 成员行: %v", groupMemberKeys(dmAfter))
	}
	dmSendRec := env.doJSON(t, http.MethodPost, "/conversations/"+dmID+"/messages",
		map[string]any{"clientMsgId": "g-auto-del-dm", "text": "旧DM只读"}, bearer(ownerToken))
	if dmSendRec.Code != http.StatusForbidden || decodeMap(t, dmSendRec)["code"] != "conversation_read_only" {
		t.Fatalf("旧 DM 删除 agent 后应仍 403 conversation_read_only: %d %s", dmSendRec.Code, dmSendRec.Body.String())
	}
	if got := groupRev(t, env); got != revAfter {
		t.Fatalf("删 agent 后的只读/退群相关拒绝不应再 bump rev: %d→%d", revAfter, got)
	}
}
