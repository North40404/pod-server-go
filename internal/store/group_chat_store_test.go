package store

import (
	"context"
	"strings"
	"testing"

	"pod-server-go/internal/domain"
)

// TestGroupStoreAgentReturnRevivesSameRow 验证 §5：移除 agent 是 left_at 软移出，再添加同一 agent
// 复活同一 member 行（不新增行），joined_at=now；历史消息（sender 快照）仍保留；rev 只按成功结构变更走。
func TestGroupStoreAgentReturnRevivesSameRow(t *testing.T) {
	f := newConversationFixture(t)
	ctx := context.Background()
	group, rev, err := f.repo.CreateGroup(ctx, domain.CreateGroupCommand{
		OwnerAccountID: "acc0000000001", ViewerDeviceID: "d1", Name: "复活测试",
		UserInvitePolicy: domain.UserInvitePolicyOwnerOnly, AgentInviteEnabled: true,
		MaxMembers: 50, HardMaxMembers: 200, Now: f.now,
	})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	gid := group.ConversationID
	if _, rev2, err := f.repo.AddGroupAgent(ctx, domain.AddGroupAgentCommand{
		GroupID: gid, ActorAccountID: "acc0000000001", ViewerDeviceID: "d1", AgentID: "a1",
		HardMaxMembers: 200, Now: f.now + 10,
	}); err != nil || rev2 != rev+1 {
		t.Fatalf("AddGroupAgent: rev=%d err=%v", rev2, err)
	}
	msg := f.appendMessage(gid, "cmid-group-retain-history", domain.KindAgent, "a1", "小助", "历史群消息", f.now+20)
	if msg.Message.Seq != 1 {
		t.Fatalf("群消息 seq1: %+v", msg)
	}
	if _, rev3, err := f.repo.RemoveGroupMember(ctx, domain.RemoveGroupMemberCommand{
		GroupID: gid, ActorAccountID: "acc0000000001", ViewerDeviceID: "d1",
		MemberKind: domain.KindAgent, MemberID: "a1", Now: f.now + 100,
	}); err != nil || rev3 != rev+2 {
		t.Fatalf("RemoveGroupMember: rev=%d err=%v", rev3, err)
	}
	if got := queryInt(t, f.db, "SELECT COUNT(*) FROM conversation_members WHERE conversation_id=? AND member_kind='agent' AND member_id='a1' AND left_at IS NOT NULL", gid); got != 1 {
		t.Fatalf("软移除后应保留1行 left_at 非空，实际 %d", got)
	}
	if got := queryInt(t, f.db, "SELECT COUNT(*) FROM messages WHERE conversation_id=?", gid); got != 1 {
		t.Fatalf("移除 agent 不应删历史消息: %d", got)
	}
	readded, rev4, err := f.repo.AddGroupAgent(ctx, domain.AddGroupAgentCommand{
		GroupID: gid, ActorAccountID: "acc0000000001", ViewerDeviceID: "d1", AgentID: "a1",
		HardMaxMembers: 200, Now: f.now + 200,
	})
	if err != nil || rev4 != rev+3 {
		t.Fatalf("再添加 a1: rev=%d err=%v", rev4, err)
	}
	if got := queryInt(t, f.db, "SELECT COUNT(*) FROM conversation_members WHERE conversation_id=? AND member_kind='agent' AND member_id='a1'", gid); got != 1 {
		t.Fatalf("复活应复用同一行（总数应1），实际 %d", got)
	}
	if got := queryInt(t, f.db, "SELECT joined_at FROM conversation_members WHERE conversation_id=? AND member_kind='agent' AND member_id='a1'", gid); got != f.now+200 {
		t.Fatalf("复活后 joined_at 应=now(%d)，实际 %d", f.now+200, got)
	}
	if got := queryInt(t, f.db, "SELECT COUNT(*) FROM conversation_members WHERE conversation_id=? AND member_kind='agent' AND member_id='a1' AND left_at IS NULL", gid); got != 1 {
		t.Fatalf("复活后 left_at 应 NULL，实际 active 行 %d", got)
	}
	joined := false
	for _, member := range readded.Members {
		if member.Kind == domain.KindAgent && member.ID == "a1" {
			joined = true
			if member.JoinedAt != f.now+200 {
				t.Fatalf("返回成员 joinedAt=%d，期望%d", member.JoinedAt, f.now+200)
			}
		}
	}
	if !joined {
		t.Fatalf("复活后返回 members 缺 a1: %+v", readded.Members)
	}
	messages, err := f.repo.ListMessages(ctx, gid, nil, nil, 50)
	if err != nil || len(messages.Messages) != 1 || messages.Messages[0].Sender.ID == nil || *messages.Messages[0].Sender.ID != "a1" {
		t.Fatalf("复活后历史消息/sender 快照应保留: %+v err=%v", messages, err)
	}
}

// TestGroupNewDeviceCursorInitUsesSharedPath 证明群没有自己的已读初始化路径：既有
// InitDeviceReadCursors（新 app 设备）自然覆盖 type=group；新设备 readSeq=lastSeq、unread=0。
// （跨 owner「新 account 入群」的 readSeq=lastSeq 属 §8 后置，无 API，不在本期凭空新增入口。）
func TestGroupNewDeviceCursorInitUsesSharedPath(t *testing.T) {
	f := newConversationFixture(t)
	ctx := context.Background()
	group, _, err := f.repo.CreateGroup(ctx, domain.CreateGroupCommand{
		OwnerAccountID: "acc0000000001", ViewerDeviceID: "d1", Name: "新设备群", AgentIDs: []string{"a1"},
		UserInvitePolicy: domain.UserInvitePolicyOwnerOnly, AgentInviteEnabled: true,
		MaxMembers: 50, HardMaxMembers: 200, Now: f.now,
	})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	f.appendMessage(group.ConversationID, "cmid-group-newdev-1", domain.KindAgent, "a1", "小助", "一", f.now+1)
	f.appendMessage(group.ConversationID, "cmid-group-newdev-2", domain.KindAgent, "a1", "小助", "二", f.now+2)
	f.mustExec("INSERT INTO devices (id, account_id, pubkey, fingerprint, name, created_at) VALUES (?, ?, ?, ?, ?, ?)", "d-new", "acc0000000001", strings.Repeat("D", 43), "2222222222222222", "新设备", f.now)
	if err := InitDeviceReadCursors(ctx, f.db, "acc0000000001", "d-new", f.now+3); err != nil {
		t.Fatalf("InitDeviceReadCursors: %v", err)
	}
	if got := queryInt(t, f.db, "SELECT seq FROM cursors WHERE account_id='acc0000000001' AND device_id='d-new' AND conversation_id=?", group.ConversationID); got != 2 {
		t.Fatalf("新设备群 readSeq 应初始化=lastSeq=2，实际 %d", got)
	}
	unread, err := f.repo.UnreadCount(ctx, group.ConversationID, "acc0000000001", "d-new")
	if err != nil || unread != 0 {
		t.Fatalf("新设备群 unread 应为0: %d err=%v", unread, err)
	}
}

// TestLeaveAgentActiveGroupsOnlyActiveGroups 验证自动退群 helper 只处理「活跃 group」：已解散群、
// 已手动移出的行、DM 行都不改；活跃群行 left_at=now；返回受影响群列表。
func TestLeaveAgentActiveGroupsOnlyActiveGroups(t *testing.T) {
	f := newConversationFixture(t)
	ctx := context.Background()
	mkGroup := func(name string) domain.Conversation {
		t.Helper()
		group, _, err := f.repo.CreateGroup(ctx, domain.CreateGroupCommand{
			OwnerAccountID: "acc0000000001", ViewerDeviceID: "d1", Name: name, AgentIDs: []string{"a1"},
			UserInvitePolicy: domain.UserInvitePolicyOwnerOnly, AgentInviteEnabled: true,
			MaxMembers: 50, HardMaxMembers: 200, Now: f.now,
		})
		if err != nil {
			t.Fatalf("CreateGroup(%s): %v", name, err)
		}
		return group
	}
	active1 := mkGroup("活跃群1")
	active2 := mkGroup("活跃群2")
	dissolved := mkGroup("已解散群")
	if _, err := f.repo.DissolveGroup(ctx, domain.DissolveGroupCommand{
		GroupID: dissolved.ConversationID, ActorAccountID: "acc0000000001", Now: f.now + 10,
	}); err != nil {
		t.Fatalf("DissolveGroup: %v", err)
	}
	alreadyLeft := mkGroup("已手动移出群")
	if _, _, err := f.repo.RemoveGroupMember(ctx, domain.RemoveGroupMemberCommand{
		GroupID: alreadyLeft.ConversationID, ActorAccountID: "acc0000000001", ViewerDeviceID: "d1",
		MemberKind: domain.KindAgent, MemberID: "a1", Now: f.now + 20,
	}); err != nil {
		t.Fatalf("RemoveGroupMember: %v", err)
	}
	dm, _, _, err := f.repo.CreateConversation(ctx, domain.CreateConversationCommand{
		Type: domain.ConversationDMAgent, Title: "旧DM", DMKey: "acc0000000001:a1", CreatedBy: "acc0000000001",
		Members: []domain.ConversationMember{
			{Kind: domain.KindAccount, ID: "acc0000000001", Role: domain.RoleMember, JoinedAt: f.now},
			{Kind: domain.KindAgent, ID: "a1", Role: domain.RoleMember, JoinedAt: f.now},
		},
		Now: f.now, ViewerAccountID: "acc0000000001", ViewerDeviceID: "d1",
	})
	if err != nil {
		t.Fatalf("create DM: %v", err)
	}
	leaveAt := f.now + 100
	var affected []string
	if err := f.db.WithinTx(ctx, func(tx *Tx) error {
		var leaveErr error
		affected, leaveErr = LeaveAgentActiveGroups(ctx, tx, "a1", leaveAt)
		return leaveErr
	}); err != nil {
		t.Fatalf("LeaveAgentActiveGroups: %v", err)
	}
	if len(affected) != 2 || affected[0] != active1.ConversationID || affected[1] != active2.ConversationID {
		t.Fatalf("受影响群应仅2个活跃群，实际 %v", affected)
	}
	for _, gid := range affected {
		if got := queryInt(t, f.db, "SELECT left_at FROM conversation_members WHERE conversation_id=? AND member_kind='agent' AND member_id='a1'", gid); got != leaveAt {
			t.Fatalf("活跃群 %s left_at=%d 期望%d", gid, got, leaveAt)
		}
	}
	if got := queryInt(t, f.db, "SELECT left_at IS NULL FROM conversation_members WHERE conversation_id=? AND member_kind='agent' AND member_id='a1'", dissolved.ConversationID); got != 1 {
		t.Fatalf("已解散群的成员行不应被 helper 修改")
	}
	if got := queryInt(t, f.db, "SELECT left_at FROM conversation_members WHERE conversation_id=? AND member_kind='agent' AND member_id='a1'", alreadyLeft.ConversationID); got != f.now+20 {
		t.Fatalf("已手动移出的 left_at 不应被覆盖，实际 %d", got)
	}
	if got := queryInt(t, f.db, "SELECT left_at IS NULL FROM conversation_members WHERE conversation_id=? AND member_kind='agent' AND member_id='a1'", dm.ConversationID); got != 1 {
		t.Fatalf("DM 成员行不应被自动退群改（旧语义保持）")
	}
}
