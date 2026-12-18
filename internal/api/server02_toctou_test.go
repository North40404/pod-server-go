package api

// SERVER-02 隔离 TOCTOU 回归（真实 SQLite）：files.Sweep 的 ExpiredPending 选出过期 pending
// 之后、它对该行 MarkDeleted 之前，另一事务通过真实 AppendMessage 把该附件绑定成 permanent。
// Sweep 必须重新校验事务内当前行状态，不能把已绑定附件标删/删 blob。

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"pod-server-go/internal/domain"
	"pod-server-go/internal/files"
	"pod-server-go/internal/store"
)

type sweepInterleaveRepo struct {
	*store.FilesRepo
	once sync.Once
	hook func()
}

func (r *sweepInterleaveRepo) ExpiredPending(ctx context.Context, now int64, limit int) ([]*files.Attachment, error) {
	batch, err := r.FilesRepo.ExpiredPending(ctx, now, limit)
	if err == nil && len(batch) > 0 && r.hook != nil {
		r.once.Do(r.hook)
	}
	return batch, err
}

func TestSweepDoesNotDeleteAttachmentBoundAfterExpiredSelection(t *testing.T) {
	env := newM4APITestEnv(t)
	acct := env.registerAccount(t, "sweep")
	ctx := context.Background()
	convID := readInitSeedConversation(t, env, acct.AccountID, 0)

	nowVal := time.Now().UnixMilli()
	filesRepo := store.NewFilesRepo(env.db)
	raceRepo := &sweepInterleaveRepo{FilesRepo: filesRepo}
	dataDir := t.TempDir()
	svc, err := files.NewService(files.Config{
		DataDir:    dataDir,
		PendingTTL: time.Millisecond,
		Now:        func() time.Time { return time.UnixMilli(nowVal) },
	}, raceRepo)
	if err != nil {
		t.Fatalf("files.NewService: %v", err)
	}
	body := []byte("bound-before-sweep")
	att, _, err := svc.Upload(ctx, files.UploadInput{
		OwnerAccountID: acct.AccountID, RawFileName: "race.txt",
		ContentLength: int64(len(body)), Body: bytes.NewReader(body),
	})
	if err != nil {
		t.Fatalf("Upload: %v", err)
	}
	if att.ExpiresAt == nil {
		t.Fatal("pending 附件应有 expiresAt")
	}
	nowVal = *att.ExpiresAt + 10

	// 模拟 Sweep 已 SELECT 出过期批次的同一交错点：真实的 AppendMessage 事务把附件
	// pending → permanent、expires_at=NULL、ref_count+1，并插入 message_attachments。
	var hookErr error
	raceRepo.hook = func() {
		_, hookErr = store.NewRepo(env.db).AppendMessage(ctx, domain.AppendMessageCommand{
			ConversationID: convID,
			ClientMsgID:    "sweep-race-bind-1",
			PrincipalKind:  domain.KindAccount,
			PrincipalID:    acct.AccountID,
			AccountID:      acct.AccountID,
			SenderKind:     domain.KindAgent,
			SenderID:       "a1",
			SenderName:     "助手",
			Text:           "attached after selection, before sweep tx",
			Attachments: []domain.MessageAttachment{{
				Kind: domain.AttachmentKindChat, ID: att.ID, Name: att.Name, Size: att.Size, Mime: att.MIME,
			}},
			BodyHash:  strings.Repeat("b", 64),
			Now:       nowVal,
			ExpiresAt: nowVal + 600_000,
		})
	}

	result, err := svc.Sweep(ctx)
	if err != nil {
		t.Fatalf("Sweep: %v", err)
	}
	if hookErr != nil {
		t.Fatalf("竞态绑定 AppendMessage: %v", hookErr)
	}
	row, err := filesRepo.LoadAttachment(ctx, att.ID)
	if err != nil {
		t.Fatalf("LoadAttachment: %v", err)
	}
	if row == nil {
		t.Fatal("附件行丢失")
	}
	if row.Status != files.StatusAttached || row.DeletedAt != nil {
		t.Fatalf("已绑定附件被 Sweep 误删: status=%s deletedAt=%v（应 attached 且 deletedAt=nil）", row.Status, row.DeletedAt)
	}
	if _, statErr := os.Stat(filepath.Join(dataDir, "files", att.ID)); statErr != nil {
		t.Fatalf("已绑定附件 blob 被 Sweep 删除: %v", statErr)
	}
	if result.ExpiredAttachments != 0 {
		t.Fatalf("ExpiredAttachments = %d, want 0（已绑定 permanent 不算过期 pending）", result.ExpiredAttachments)
	}
	if _, dlErr := svc.Download(ctx, acct.AccountID, att.ID); dlErr != nil {
		t.Fatalf("绑定后 Sweep 不应使附件下载 404: %v", dlErr)
	}
}
