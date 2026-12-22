package files

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// TestPurgeDeletedBlobOnlyForMarkedRow 验证 retention 的提交后 blob 删除只删已标记 deleted_at 的行，
// 活的 attachment blob 绝不误删；文件不存在/已删视为幂等成功。
func TestPurgeDeletedBlobOnlyForMarkedRow(t *testing.T) {
	repo := newFakeRepo()
	service, _ := newTestService(t, repo)
	fileID := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	liveID := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	for _, id := range []string{fileID, liveID} {
		path := filepath.Join(service.DataDir(), "files", id)
		if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	deletedAt := int64(1000)
	repo.put(&Attachment{ID: fileID, OwnerAccountID: "acc0000000001", Name: "deleted.txt", Size: 1,
		MIME: "text/plain", Status: StatusAttached, CreatedAt: 1, DeletedAt: &deletedAt})
	repo.put(&Attachment{ID: liveID, OwnerAccountID: "acc0000000001", Name: "live.txt", Size: 1,
		MIME: "text/plain", Status: StatusAttached, CreatedAt: 1})
	if err := service.PurgeDeletedBlob(context.Background(), fileID); err != nil {
		t.Fatalf("PurgeDeletedBlob deleted row: %v", err)
	}
	if _, err := os.Stat(filepath.Join(service.DataDir(), "files", fileID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("已标记删除行的 blob 应被删: %v", err)
	}
	if err := service.PurgeDeletedBlob(context.Background(), liveID); err != nil {
		t.Fatalf("PurgeDeletedBlob live row: %v", err)
	}
	if _, err := os.Stat(filepath.Join(service.DataDir(), "files", liveID)); err != nil {
		t.Fatalf("活 attachment blob 被误删: %v", err)
	}
	if err := service.PurgeDeletedBlob(context.Background(), "cccccccccccccccccccccccccccccccc"); err != nil {
		t.Fatalf("不存在行应幂等成功: %v", err)
	}
}
