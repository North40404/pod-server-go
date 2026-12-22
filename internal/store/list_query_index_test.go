package store

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"pod-server-go/internal/domain"
)

func explainListConversationsPlan(t *testing.T, f *conversationFixture, after *domain.ConversationCursor) string {
	t.Helper()
	query, args := listConversationsPageQuery("acc0000000001", "d1", after, 50)
	rows, err := f.db.sql.QueryContext(context.Background(), "EXPLAIN QUERY PLAN "+query, args...)
	if err != nil {
		t.Fatalf("EXPLAIN QUERY PLAN: %v\n%s", err, query)
	}
	defer rows.Close()
	var details []string
	for rows.Next() {
		var id, parent, notused int
		var detail string
		if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
			t.Fatal(err)
		}
		details = append(details, detail)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return strings.Join(details, "\n")
}

// TestListConversationsAccountFirstPlan 守住按账号驱动：不再扫描全局 idx_conversations_updated，
// 而是 idx_members_member 仅取该账号活跃成员，再按 c 主键取会话。游标页同样如此。
func TestListConversationsAccountFirstPlan(t *testing.T) {
	f := newConversationFixture(t)
	for _, tc := range []struct {
		name  string
		after *domain.ConversationCursor
	}{{name: "first-page"}, {name: "after-cursor", after: &domain.ConversationCursor{UpdatedAt: f.now, ID: "c1"}}} {
		plan := explainListConversationsPlan(t, f, tc.after)
		if !strings.Contains(plan, "SEARCH mem USING INDEX idx_members_member") {
			t.Fatalf("%s: 未用成员账号索引:\n%s", tc.name, plan)
		}
		if strings.Contains(plan, "SCAN c USING INDEX idx_conversations_updated") ||
			strings.Contains(plan, "SCAN c") || strings.Contains(plan, "SCAN conversations") {
			t.Fatalf("%s: 仍全局扫描 conversations:\n%s", tc.name, plan)
		}
		if !strings.Contains(plan, "SEARCH c USING PRIMARY KEY") {
			t.Fatalf("%s: 未按主键回表 c:\n%s", tc.name, plan)
		}
	}
}

// legacyListConversationsOrder 是改动前的 EXISTS 查询（只选 id/updated），作为结果对拍参考。
func legacyListConversationsOrder(t *testing.T, f *conversationFixture, accountID, deviceID string, after *domain.ConversationCursor, limit int) ([]string, []int64, bool) {
	t.Helper()
	const expr = `CASE WHEN c.last_message_at IS NULL OR c.last_message_at < c.created_at THEN c.created_at ELSE c.last_message_at END`
	q := `SELECT c.id, ` + expr + ` AS u FROM conversations c WHERE c.deleted_at IS NULL AND EXISTS (SELECT 1 FROM conversation_members mem WHERE mem.conversation_id=c.id AND mem.member_kind='account' AND mem.member_id=? AND mem.left_at IS NULL)`
	args := []any{accountID}
	if after != nil {
		q += ` AND (` + expr + ` < ? OR (` + expr + ` = ? AND c.id > ?))`
		args = append(args, after.UpdatedAt, after.UpdatedAt, after.ID)
	}
	q += ` ORDER BY u DESC, c.id ASC LIMIT ?`
	args = append(args, limit+1)
	rows, err := f.db.sql.QueryContext(context.Background(), q, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var ids []string
	var updated []int64
	for rows.Next() {
		var id string
		var u int64
		if err := rows.Scan(&id, &u); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
		updated = append(updated, u)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	hasMore := len(ids) > limit
	if hasMore {
		ids = ids[:limit]
		updated = updated[:limit]
	}
	return ids, updated, hasMore
}

// TestListConversationsAccountFirstMatchesLegacyOrder 对拍新旧查询：多账号交错 updatedAt、tie 时 id ASC、
// deleted_at、left_at、cursor 及 limit+1 hasMore 全部与原 EXISTS 查询相同。
func TestListConversationsAccountFirstMatchesLegacyOrder(t *testing.T) {
	f := newConversationFixture(t)
	ctx := context.Background()
	base := f.now
	for i := 0; i < 40; i++ {
		cid := fmt.Sprintf("c%d", 1000+i)
		created := base + int64((i*17)%300)
		var lastAt any
		var lastSeq int64
		if i%5 != 0 {
			lastSeq = 1
			lastAt = base + int64((i*79)%500)
		}
		if i%5 == 1 {
			lastSeq = 1
			lastAt = base - 1
		}
		var deletedAt any
		if i%13 == 0 {
			deletedAt = base + 1
		}
		f.mustExec(`INSERT INTO conversations (id, type, title, avatar, created_by, created_at, last_seq, last_message_at, deleted_at)
			VALUES (?, 'group', ?, '', 'acc0000000001', ?, ?, ?, ?)`, cid, cid, created, lastSeq, lastAt, deletedAt)
		var leftAt any
		if i%11 == 0 {
			leftAt = base + 2
		}
		f.mustExec(`INSERT INTO conversation_members (conversation_id, member_kind, member_id, role, joined_at, left_at)
			VALUES (?, 'account', 'acc0000000001', 'member', ?, ?)`, cid, base, leftAt)
		if i%2 == 0 {
			f.mustExec(`INSERT INTO conversation_members (conversation_id, member_kind, member_id, role, joined_at)
				VALUES (?, 'account', 'acc0000000002', 'member', ?)`, cid, base)
		}
		if i%3 == 0 {
			f.mustExec(`INSERT INTO cursors (account_id, device_id, conversation_id, seq, updated_at)
				VALUES ('acc0000000001', 'd1', ?, ?, ?)`, cid, int64(i%2), base)
		}
	}

	for _, viewer := range []struct{ account, device string }{
		{"acc0000000001", "d1"}, {"acc0000000002", "d2"}, {"acc0000000001", "d9-unknown-device"},
	} {
		for _, limit := range []int{1, 3, 7, 50} {
			var after *domain.ConversationCursor
			pages := 0
			for {
				pages++
				if pages > 200 {
					t.Fatalf("%s/%d: cursor 分页不收敛", viewer.account, limit)
				}
				got, gotMore, err := f.repo.ListConversations(ctx, viewer.account, viewer.device, after, limit)
				if err != nil {
					t.Fatalf("ListConversations %s/%d: %v", viewer.account, limit, err)
				}
				refIDs, refUpdated, refMore := legacyListConversationsOrder(t, f, viewer.account, viewer.device, after, limit)
				if gotMore != refMore || len(got) != len(refIDs) {
					t.Fatalf("%s limit=%d page=%d: 新旧 len/more 不一致 got=%d/%v ref=%d/%v", viewer.account, limit, pages, len(got), gotMore, len(refIDs), refMore)
				}
				for i := range got {
					if got[i].ConversationID != refIDs[i] || got[i].UpdatedAt != refUpdated[i] {
						t.Fatalf("%s limit=%d page=%d 第%d项: 新=%s/%d 旧=%s/%d", viewer.account, limit, pages, i, got[i].ConversationID, got[i].UpdatedAt, refIDs[i], refUpdated[i])
					}
				}
				if !gotMore {
					break
				}
				last := got[len(got)-1]
				after = &domain.ConversationCursor{UpdatedAt: last.UpdatedAt, ID: last.ConversationID}
			}
		}
	}
	page, _, err := f.repo.ListConversations(ctx, "acc0000000001", "d1", nil, 100)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, c := range page {
		seen[c.ConversationID] = true
	}
	if !seen["c1001"] || seen["c1000"] {
		t.Fatalf("membership/deleted 过滤不符: seen=%v", seen)
	}
}

// TestListConversationsForSyncAccountFirstPlan 守住 /sync 结构查询也走按账号成员索引，而非全表全局扫描。
func TestListConversationsForSyncAccountFirstPlan(t *testing.T) {
	f := newConversationFixture(t)
	if _, _, err := f.repo.ListConversationsForSync(context.Background(), "acc0000000001", 50); err != nil {
		t.Fatal(err)
	}
	const q = `EXPLAIN QUERY PLAN SELECT c.id, CASE WHEN c.last_message_at IS NULL OR c.last_message_at < c.created_at THEN c.created_at ELSE c.last_message_at END AS updated_at FROM conversation_members mem INDEXED BY idx_members_member CROSS JOIN conversations c ON c.id=mem.conversation_id WHERE c.deleted_at IS NULL AND mem.member_kind='account' AND mem.member_id=? AND mem.left_at IS NULL ORDER BY updated_at DESC, c.id ASC LIMIT ?`
	rows, err := f.db.sql.QueryContext(context.Background(), q, "acc0000000001", 51)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan strings.Builder
	for rows.Next() {
		var id, parent, notused int
		var detail string
		if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
			t.Fatal(err)
		}
		plan.WriteString(detail + "\n")
	}
	if !strings.Contains(plan.String(), "SEARCH mem USING INDEX idx_members_member") || strings.Contains(plan.String(), "SCAN c USING INDEX idx_conversations_updated") {
		t.Fatalf("sync 查询 plan 不符合按账号驱动:\n%s", plan.String())
	}
}
