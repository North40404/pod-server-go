package store

import (
	"context"
	"testing"

	"pod-server-go/internal/domain"
)

// TestGroupChatMigrationFromV7 覆盖 0005：group_settings 增 agent_invite_enabled（默认1）、
// member_invite 沿用映射 userInvitePolicy、max_members 归一 50、旧 group 缺 settings 回填默认。
func TestGroupChatMigrationFromV7(t *testing.T) {
	f := newConversationFixture(t)
	ctx := context.Background()
	conv, _, err := f.repo.CreateGroup(ctx, domain.CreateGroupCommand{
		OwnerAccountID: "acc0000000001", ViewerDeviceID: "d1", Name: "迁移群", AgentIDs: []string{"a1"},
		UserInvitePolicy: domain.UserInvitePolicyAllMembers, AgentInviteEnabled: false,
		MaxMembers: 50, HardMaxMembers: 200, Now: f.now,
	})
	if err != nil {
		t.Fatalf("seed group: %v", err)
	}
	// 另一个历史 group 行：没有 group_settings，应在迁移时补默认。
	legacy, _, _, err := f.repo.CreateConversation(ctx, domain.CreateConversationCommand{
		Type: domain.ConversationGroup, Title: "无设置旧群", CreatedBy: "acc0000000001",
		Members: []domain.ConversationMember{{Kind: domain.KindAccount, ID: "acc0000000001", Role: domain.RoleOwner, JoinedAt: f.now + 1}},
		Now:     f.now + 1, ViewerAccountID: "acc0000000001", ViewerDeviceID: "d1",
	})
	if err != nil {
		t.Fatalf("seed legacy group: %v", err)
	}
	// 模拟 v7：旧行 max_members=100（迁移应归一50）；member_invite=1（all_members）；agent_invite_enabled 列尚不存在。
	f.mustExec("UPDATE group_settings SET max_members = 100 WHERE conversation_id = ?", conv.ConversationID)
	f.mustExec("ALTER TABLE group_settings DROP COLUMN agent_invite_enabled")
	f.mustExec("DROP INDEX ux_files_owner_upload_id")
	f.mustExec("ALTER TABLE files DROP COLUMN upload_fingerprint")
	f.mustExec("ALTER TABLE files DROP COLUMN upload_id")
	f.mustExec("DELETE FROM schema_migrations WHERE version IN (8, 9)")
	f.mustExec("PRAGMA user_version = 7")

	if err := f.db.Setup(ctx); err != nil {
		t.Fatalf("v7→v8 Setup: %v", err)
	}
	ver, err := f.db.SchemaVersion(ctx)
	if SchemaVersion != 9 {
		t.Fatalf("SchemaVersion=%d want9", SchemaVersion)
	}
	if err != nil || ver != SchemaVersion {
		t.Fatalf("migration version=%d want9 err=%v", ver, err)
	}
	if got := queryInt(t, f.db, "SELECT COUNT(*) FROM pragma_table_info('group_settings') WHERE name='agent_invite_enabled'"); got != 1 {
		t.Fatalf("迁移后缺 agent_invite_enabled")
	}
	if got := queryInt(t, f.db, "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='group_invites'"); got != 0 {
		t.Fatalf("一期不建 group_invites 表，实际 count=%d", got)
	}
	if got := queryInt(t, f.db, "SELECT max_members FROM group_settings WHERE conversation_id=?", conv.ConversationID); got != 50 {
		t.Fatalf("旧 max_members 应归一50，实际 %d", got)
	}
	if got := queryInt(t, f.db, "SELECT agent_invite_enabled FROM group_settings WHERE conversation_id=?", conv.ConversationID); got != 1 {
		t.Fatalf("迁移后 agent_invite_enabled 默认应1，实际 %d", got)
	}
	// 迁移后的 GetConversation settings：member_invite=1 → all_members；新列默认 true；maxMembers50。
	migrated, err := f.repo.GetConversation(ctx, conv.ConversationID, "acc0000000001", "d1")
	if err != nil {
		t.Fatalf("GetConversation migrated: %v", err)
	}
	if migrated.Settings == nil || migrated.Settings.UserInvitePolicy != domain.UserInvitePolicyAllMembers ||
		!migrated.Settings.AgentInviteEnabled || migrated.Settings.MaxMembers != 50 {
		t.Fatalf("旧 member_invite 映射不符: %+v", migrated.Settings)
	}
	// 缺失 settings 的旧群回填默认（owner_only/true/50）。
	if got := queryInt(t, f.db, "SELECT COUNT(*) FROM group_settings WHERE conversation_id=?", legacy.ConversationID); got != 1 {
		t.Fatalf("旧群应回填 group_settings，实际 %d", got)
	}
	legacyConv, err := f.repo.GetConversation(ctx, legacy.ConversationID, "acc0000000001", "d1")
	if err != nil {
		t.Fatalf("GetConversation legacy: %v", err)
	}
	if legacyConv.Settings == nil || legacyConv.Settings.UserInvitePolicy != domain.UserInvitePolicyOwnerOnly ||
		!legacyConv.Settings.AgentInviteEnabled || legacyConv.Settings.MaxMembers != 50 {
		t.Fatalf("旧群默认 settings 不符: %+v", legacyConv.Settings)
	}
}
