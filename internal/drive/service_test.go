// 本文件是 drive 包的单元测试：配额/超限/文件夹循环/游标分页/import 复制/分享下载授权。
// 持久化用内存 fake 实现 Repository+Tx；字节写真实临时目录；聊天附件源用 fake 注入。
package drive

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeClock 是可推进的测试时钟。
type fakeClock struct {
	now time.Time
}

// Now 返回当前测试时间。
func (c *fakeClock) Now() time.Time { return c.now }

// Advance 推进测试时间。
func (c *fakeClock) Advance(delta time.Duration) { c.now = c.now.Add(delta) }

// fakeMessageAttachment 是 message_attachments 分享引用行的内存记录。
type fakeMessageAttachment struct {
	Kind           string
	FileID         string
	MessageID      string
	ConversationID string
	Position       int
}

// fakeSource 是 AttachmentOpener 的内存实现。
type fakeSource struct {
	mu          sync.Mutex
	attachments map[string]fakeSourceEntry
	failErr     error
}

// fakeSourceEntry 是一条聊天附件源记录。
type fakeSourceEntry struct {
	info ChatAttachment
	data []byte
}

// newFakeSource 构造空的聊天附件源。
func newFakeSource() *fakeSource {
	return &fakeSource{attachments: make(map[string]fakeSourceEntry)}
}

// put 写入一条源附件。
func (f *fakeSource) put(accountID string, info ChatAttachment, data []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attachments[accountID+"|"+info.ID] = fakeSourceEntry{info: info, data: data}
}

// OpenChatAttachment 实现 AttachmentOpener。
func (f *fakeSource) OpenChatAttachment(_ context.Context, accountID, attachmentID string) (ChatAttachment, io.ReadCloser, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failErr != nil {
		return ChatAttachment{}, nil, f.failErr
	}
	entry, ok := f.attachments[accountID+"|"+attachmentID]
	if !ok {
		return ChatAttachment{}, nil, ErrSourceNotFound
	}
	return entry.info, io.NopCloser(bytes.NewReader(entry.data)), nil
}

// fakeRepo 是 Repository+Tx 的内存实现。
type fakeRepo struct {
	mu       sync.Mutex
	files    map[string]*File
	folders  map[string]*Folder
	shares   map[string]bool
	refs     []fakeMessageAttachment
	txUsed   func() (int64, error)
	failFile error
}

// newFakeRepo 构造空内存仓储。
func newFakeRepo() *fakeRepo {
	return &fakeRepo{
		files:   make(map[string]*File),
		folders: make(map[string]*Folder),
		shares:  make(map[string]bool),
	}
}

// putFile 直接写入文件行（测试夹具）。
func (f *fakeRepo) putFile(file *File) {
	f.mu.Lock()
	defer f.mu.Unlock()
	copied := *file
	if file.FolderID != nil {
		folderID := *file.FolderID
		copied.FolderID = &folderID
	}
	f.files[file.ID] = &copied
}

// putFolder 直接写入文件夹行（测试夹具）。
func (f *fakeRepo) putFolder(folder *Folder) {
	f.mu.Lock()
	defer f.mu.Unlock()
	copied := *folder
	if folder.ParentID != nil {
		parentID := *folder.ParentID
		copied.ParentID = &parentID
	}
	f.folders[folder.ID] = &copied
}

// grantShare 允许 accountID 通过 fileID 的会话分享成员校验。
func (f *fakeRepo) grantShare(fileID, accountID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.shares[fileID+"|"+accountID] = true
}

// file 返回文件行副本。
func (f *fakeRepo) file(fileID string) *File {
	f.mu.Lock()
	defer f.mu.Unlock()
	row, ok := f.files[fileID]
	if !ok {
		return nil
	}
	copied := *row
	return &copied
}

// folder 返回文件夹行副本。
func (f *fakeRepo) folder(folderID string) *Folder {
	f.mu.Lock()
	defer f.mu.Unlock()
	row, ok := f.folders[folderID]
	if !ok {
		return nil
	}
	copied := *row
	return &copied
}

// refsOf 返回全部分享引用行。
func (f *fakeRepo) refsOf() []fakeMessageAttachment {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]fakeMessageAttachment, len(f.refs))
	copy(out, f.refs)
	return out
}

// usageLocked 计算账号用量（调用方需持锁）。
func (f *fakeRepo) usageLocked(accountID string) Usage {
	var usage Usage
	for _, file := range f.files {
		if file.AccountID != accountID {
			continue
		}
		usage.UsedBytes += file.Size
		usage.FileCount++
	}
	return usage
}

// Usage 实现 Repository。
func (f *fakeRepo) Usage(_ context.Context, accountID string) (Usage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.usageLocked(accountID), nil
}

// GetFolder 实现 Repository/Tx。
func (f *fakeRepo) GetFolder(_ context.Context, accountID, folderID string) (*Folder, error) {
	row := f.folder(folderID)
	if row == nil || row.AccountID != accountID {
		return nil, nil
	}
	return row, nil
}

// ListFolders 实现 Repository。
func (f *fakeRepo) ListFolders(_ context.Context, accountID string, parentID *string) ([]Folder, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]Folder, 0)
	for _, folder := range f.folders {
		if folder.AccountID != accountID || !sameOptional(folder.ParentID, parentID) {
			continue
		}
		out = append(out, *folder)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedAt != out[j].CreatedAt {
			return out[i].CreatedAt < out[j].CreatedAt
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

// FolderFileCounts 实现 Repository。
func (f *fakeRepo) FolderFileCounts(_ context.Context, accountID string, folderIDs []string) (map[string]int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	wanted := make(map[string]struct{}, len(folderIDs))
	for _, folderID := range folderIDs {
		wanted[folderID] = struct{}{}
	}
	counts := make(map[string]int64, len(folderIDs))
	for _, file := range f.files {
		if file.AccountID != accountID || file.FolderID == nil {
			continue
		}
		if _, ok := wanted[*file.FolderID]; ok {
			counts[*file.FolderID]++
		}
	}
	return counts, nil
}

// ListFiles 实现 Repository（排序 createdAt DESC, id DESC + 游标续页）。
func (f *fakeRepo) ListFiles(_ context.Context, query ListQuery, after *Cursor) ([]File, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	limit := query.Limit
	if limit <= 0 {
		limit = DefaultListLimit
	}
	matches := make([]File, 0, len(f.files))
	for _, file := range f.files {
		if file.AccountID != query.AccountID {
			continue
		}
		if query.Query != "" {
			if !strings.Contains(file.Name, query.Query) {
				continue
			}
		} else if !sameOptional(file.FolderID, query.FolderID) {
			continue
		}
		matches = append(matches, *file)
	}
	sort.Slice(matches, func(i, j int) bool {
		if matches[i].CreatedAt != matches[j].CreatedAt {
			return matches[i].CreatedAt > matches[j].CreatedAt
		}
		return matches[i].ID > matches[j].ID
	})
	if after != nil {
		filtered := make([]File, 0, len(matches))
		for _, file := range matches {
			if file.CreatedAt < after.CreatedAt {
				filtered = append(filtered, file)
				continue
			}
			if file.CreatedAt == after.CreatedAt && file.ID < after.ID {
				filtered = append(filtered, file)
			}
		}
		matches = filtered
	}
	if len(matches) > limit {
		matches = matches[:limit]
	}
	return matches, nil
}

// GetFile 实现 Repository/Tx。
func (f *fakeRepo) GetFile(_ context.Context, accountID, fileID string) (*File, error) {
	row := f.file(fileID)
	if row == nil || row.AccountID != accountID {
		return nil, nil
	}
	return row, nil
}

// GetFileByID 实现 Repository。
func (f *fakeRepo) GetFileByID(_ context.Context, fileID string) (*File, error) {
	return f.file(fileID), nil
}

// AccountFiles 实现 Repository（账号注销字节清理）。
func (f *fakeRepo) AccountFiles(_ context.Context, accountID string) ([]File, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]File, 0, len(f.files))
	for _, file := range f.files {
		if file.AccountID == accountID {
			out = append(out, *file)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedAt != out[j].CreatedAt {
			return out[i].CreatedAt > out[j].CreatedAt
		}
		return out[i].ID > out[j].ID
	})
	return out, nil
}

// SharedConversationMember 实现 Repository。
func (f *fakeRepo) SharedConversationMember(_ context.Context, fileID, accountID string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.shares[fileID+"|"+accountID], nil
}

// WithinTx 实现 Repository（内存 fake 不做真实回滚）。
func (f *fakeRepo) WithinTx(_ context.Context, fn func(tx Tx) error) error {
	return fn(f)
}

// InsertFile 实现 Tx。
func (f *fakeRepo) InsertFile(_ context.Context, file *File) error {
	if f.failFile != nil {
		return f.failFile
	}
	f.putFile(file)
	return nil
}

// UpdateFile 实现 Tx。
func (f *fakeRepo) UpdateFile(
	_ context.Context, accountID, fileID string, patch FilePatch, updatedAt int64,
) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	file, ok := f.files[fileID]
	if !ok || file.AccountID != accountID {
		return nil
	}
	if patch.Name != nil {
		file.Name = *patch.Name
	}
	if patch.FolderIDSet {
		file.FolderID = nil
		if patch.FolderID != nil {
			folderID := *patch.FolderID
			file.FolderID = &folderID
		}
	}
	file.UpdatedAt = updatedAt
	return nil
}

// DeleteFile 实现 Tx。
func (f *fakeRepo) DeleteFile(_ context.Context, accountID, fileID string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	file, ok := f.files[fileID]
	if !ok || file.AccountID != accountID {
		return false, nil
	}
	delete(f.files, fileID)
	return true, nil
}

// InsertFolder 实现 Tx。
func (f *fakeRepo) InsertFolder(_ context.Context, folder *Folder) error {
	f.putFolder(folder)
	return nil
}

// UpdateFolder 实现 Tx。
func (f *fakeRepo) UpdateFolder(_ context.Context, accountID, folderID string, patch FolderPatch) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	folder, ok := f.folders[folderID]
	if !ok || folder.AccountID != accountID {
		return nil
	}
	if patch.Name != nil {
		folder.Name = *patch.Name
	}
	if patch.ParentIDSet {
		folder.ParentID = nil
		if patch.ParentID != nil {
			parentID := *patch.ParentID
			folder.ParentID = &parentID
		}
	}
	return nil
}

// DeleteFolder 实现 Tx。
func (f *fakeRepo) DeleteFolder(_ context.Context, accountID, folderID string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	folder, ok := f.folders[folderID]
	if !ok || folder.AccountID != accountID {
		return false, nil
	}
	delete(f.folders, folderID)
	return true, nil
}

// UsedBytes 实现 Tx。
func (f *fakeRepo) UsedBytes(_ context.Context, accountID string) (int64, error) {
	if f.txUsed != nil {
		return f.txUsed()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.usageLocked(accountID).UsedBytes, nil
}

// MoveFolderFilesToRoot 实现 Tx。
func (f *fakeRepo) MoveFolderFilesToRoot(_ context.Context, accountID, folderID string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var moved int64
	for _, file := range f.files {
		if file.AccountID != accountID || file.FolderID == nil || *file.FolderID != folderID {
			continue
		}
		file.FolderID = nil
		moved++
	}
	return moved, nil
}

// ReparentChildFolders 实现 Tx。
func (f *fakeRepo) ReparentChildFolders(
	_ context.Context, accountID, folderID string, newParentID *string,
) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var moved int64
	for _, folder := range f.folders {
		if folder.AccountID != accountID || folder.ParentID == nil || *folder.ParentID != folderID {
			continue
		}
		folder.ParentID = nil
		if newParentID != nil {
			parentID := *newParentID
			folder.ParentID = &parentID
		}
		moved++
	}
	return moved, nil
}

// SubtreeFolderIDs 实现 Tx。
func (f *fakeRepo) SubtreeFolderIDs(_ context.Context, accountID, rootID string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	seen := map[string]struct{}{rootID: {}}
	queue := []string{rootID}
	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		for _, folder := range f.folders {
			if folder.AccountID != accountID || folder.ParentID == nil || *folder.ParentID != current {
				continue
			}
			if _, ok := seen[folder.ID]; ok {
				continue
			}
			seen[folder.ID] = struct{}{}
			queue = append(queue, folder.ID)
		}
	}
	ids := make([]string, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	// 深的孩子排前面（模拟 FK RESTRICT 的自底向上删除顺序）。
	sort.Slice(ids, func(i, j int) bool { return depthOfLocked(f.folders, ids[i]) > depthOfLocked(f.folders, ids[j]) })
	return ids, nil
}

// SubtreeFiles 实现 Tx。
func (f *fakeRepo) SubtreeFiles(_ context.Context, accountID, rootID string) ([]File, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	subtree := make(map[string]struct{})
	queue := []string{rootID}
	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		if _, ok := subtree[current]; ok {
			continue
		}
		subtree[current] = struct{}{}
		for _, folder := range f.folders {
			if folder.AccountID == accountID && folder.ParentID != nil && *folder.ParentID == current {
				queue = append(queue, folder.ID)
			}
		}
	}
	out := make([]File, 0)
	for _, file := range f.files {
		if file.AccountID != accountID || file.FolderID == nil {
			continue
		}
		if _, ok := subtree[*file.FolderID]; ok {
			out = append(out, *file)
		}
	}
	return out, nil
}

// DeleteFilesByIDs 实现 Tx。
func (f *fakeRepo) DeleteFilesByIDs(_ context.Context, accountID string, fileIDs []string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var deleted int64
	for _, fileID := range fileIDs {
		file, ok := f.files[fileID]
		if !ok || file.AccountID != accountID {
			continue
		}
		delete(f.files, fileID)
		deleted++
	}
	return deleted, nil
}

// DeleteFoldersByIDs 实现 Tx。
func (f *fakeRepo) DeleteFoldersByIDs(_ context.Context, accountID string, folderIDs []string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var deleted int64
	for _, folderID := range folderIDs {
		folder, ok := f.folders[folderID]
		if !ok || folder.AccountID != accountID {
			continue
		}
		delete(f.folders, folderID)
		deleted++
	}
	return deleted, nil
}

// InsertMessageAttachment 实现 Tx。
func (f *fakeRepo) InsertMessageAttachment(
	_ context.Context, kind, fileID, messageID, conversationID string, position int,
) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refs = append(f.refs, fakeMessageAttachment{
		Kind: kind, FileID: fileID, MessageID: messageID, ConversationID: conversationID, Position: position,
	})
	return nil
}

// depthOfLocked 返回文件夹在树中的深度（调用方需持锁）。
func depthOfLocked(folders map[string]*Folder, folderID string) int {
	depth := 0
	current, ok := folders[folderID]
	for ok && current.ParentID != nil && depth < 1000 {
		depth++
		current, ok = folders[*current.ParentID]
	}
	return depth
}

// sameOptional 比较两个可选字符串是否相等（nil 只等于 nil）。
func sameOptional(left, right *string) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}

// testBaseMS 是测试固定时间（毫秒）。
const testBaseMS int64 = 1765000000000

// driveTestEnv 是一组测试依赖。
type driveTestEnv struct {
	service *Service
	repo    *fakeRepo
	source  *fakeSource
	clock   *fakeClock
}

// newDriveTestEnv 构造服务（单文件 1 KiB、配额 4 KiB、列表 50/200）。
func newDriveTestEnv(t *testing.T, mutate func(cfg *Config)) *driveTestEnv {
	t.Helper()
	repo := newFakeRepo()
	source := newFakeSource()
	clock := &fakeClock{now: time.UnixMilli(testBaseMS).UTC()}
	cfg := Config{
		DataDir:          t.TempDir(),
		FileMaxBytes:     1024,
		QuotaBytes:       4096,
		DefaultListLimit: 50,
		MaxListLimit:     200,
		Logger:           slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now:              clock.Now,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	service, err := NewService(cfg, repo, source)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	return &driveTestEnv{service: service, repo: repo, source: source, clock: clock}
}

// id 生成确定性的 32 位 hex 测试 id（避免测试依赖随机数）。
func testID(label string) string {
	if len(label) >= 32 {
		return label[:32]
	}
	return label + strings.Repeat("0", 32-len(label))
}

// uploadDriveFile 是测试用上传便捷封装。
func uploadDriveFile(t *testing.T, service *Service, accountID, name string, folderID *string, body []byte) *File {
	t.Helper()
	file, _, err := service.Upload(context.Background(), UploadInput{
		AccountID:     accountID,
		RawFileName:   name,
		FolderID:      folderID,
		ContentLength: int64(len(body)),
		Body:          bytes.NewReader(body),
		UploaderRole:  UploaderRoleApp,
	})
	if err != nil {
		t.Fatalf("Upload(%s): %v", name, err)
	}
	return file
}

// stringPtr 返回字符串指针。
func stringPtr(value string) *string { return &value }

// TestUploadAndDownload 覆盖上传落盘/元数据/用量与属主下载。
func TestUploadAndDownload(t *testing.T) {
	env := newDriveTestEnv(t, nil)
	ctx := context.Background()

	body := []byte("quarterly report")
	file := uploadDriveFile(t, env.service, "acc0000000001", "quarter%20report.pdf", nil, body)

	if file.AccountID != "acc0000000001" || file.Size != int64(len(body)) {
		t.Fatalf("file = %+v", file)
	}
	if file.Name != "quarter report.pdf" || file.MIME != "application/pdf" {
		t.Fatalf("name/mime = %q/%q", file.Name, file.MIME)
	}
	if file.Uploader != "acc0000000001" || file.UploaderRole != UploaderRoleApp {
		t.Fatalf("uploader = %q/%q", file.Uploader, file.UploaderRole)
	}
	blobPath := filepath.Join(env.service.DataDir(), "drive", "acc0000000001", file.ID)
	content, err := os.ReadFile(blobPath)
	if err != nil || !bytes.Equal(content, body) {
		t.Fatalf("blob = %q (err=%v)", content, err)
	}
	parts, err := filepath.Glob(filepath.Join(env.service.DataDir(), "buffer", "*.part"))
	if err != nil || len(parts) != 0 {
		t.Fatalf("buffer 残留 = %v (err=%v)", parts, err)
	}

	usage, err := env.service.Usage(ctx, "acc0000000001")
	if err != nil || usage.UsedBytes != int64(len(body)) || usage.FileCount != 1 || usage.QuotaBytes != 4096 {
		t.Fatalf("usage = %+v (err=%v)", usage, err)
	}

	download, err := env.service.Download(ctx, "acc0000000001", file.ID)
	if err != nil {
		t.Fatalf("Download owner: %v", err)
	}
	if download.Size != int64(len(body)) || download.Path != blobPath {
		t.Fatalf("download = %+v", download)
	}
	if _, err := env.service.Download(ctx, "acc0000000002", file.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("非属主下载 err = %v, want ErrNotFound", err)
	}
	if _, err := env.service.Download(ctx, "acc0000000001", "../etc/passwd"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("非法 id 下载 err = %v, want ErrNotFound", err)
	}
}

// TestUploadLimits 覆盖单文件上限、配额快路径与事务内复查。
func TestUploadLimits(t *testing.T) {
	ctx := context.Background()

	t.Run("单文件超限不读 body", func(t *testing.T) {
		env := newDriveTestEnv(t, nil)
		_, _, err := env.service.Upload(ctx, UploadInput{
			AccountID: "acc0000000001", RawFileName: "big.bin", ContentLength: 2048,
			Body: bytes.NewReader(make([]byte, 2048)),
		})
		var tooLarge *TooLargeError
		if !errors.As(err, &tooLarge) || tooLarge.LimitBytes != 1024 {
			t.Fatalf("err = %v, want TooLargeError(1024)", err)
		}
	})

	t.Run("配额快路径拒绝", func(t *testing.T) {
		env := newDriveTestEnv(t, nil)
		env.repo.putFile(&File{ID: testID("a"), AccountID: "acc0000000001", Name: "old", Size: 4096, CreatedAt: testBaseMS})
		_, _, err := env.service.Upload(ctx, UploadInput{
			AccountID: "acc0000000001", RawFileName: "a.txt", ContentLength: 10,
			Body: bytes.NewReader([]byte("0123456789")),
		})
		var quota *QuotaError
		if !errors.As(err, &quota) || quota.Scope != ScopeDrive || quota.QuotaBytes != 4096 {
			t.Fatalf("err = %v, want QuotaError", err)
		}
	})

	t.Run("事务内复查超配额删 blob", func(t *testing.T) {
		env := newDriveTestEnv(t, nil)
		env.repo.txUsed = func() (int64, error) { return 4096, nil }
		_, _, err := env.service.Upload(ctx, UploadInput{
			AccountID: "acc0000000001", RawFileName: "a.txt", ContentLength: 10,
			Body: bytes.NewReader([]byte("0123456789")),
		})
		var quota *QuotaError
		if !errors.As(err, &quota) {
			t.Fatalf("err = %v, want QuotaError", err)
		}
		assertNoDriveBlobs(t, env.service.DataDir(), "acc0000000001")
	})

	t.Run("缺文件名/缺长度", func(t *testing.T) {
		env := newDriveTestEnv(t, nil)
		if _, _, err := env.service.Upload(ctx, UploadInput{
			AccountID: "acc0000000001", RawFileName: "  ", ContentLength: 1, Body: bytes.NewReader([]byte{1}),
		}); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("缺文件名 err = %v", err)
		}
		if _, _, err := env.service.Upload(ctx, UploadInput{
			AccountID: "acc0000000001", RawFileName: "a.txt", ContentLength: -1, Body: bytes.NewReader(nil),
		}); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("chunked err = %v", err)
		}
	})
}

// TestFolderCycle 覆盖文件夹防环与父存在性。
func TestFolderCycle(t *testing.T) {
	env := newDriveTestEnv(t, nil)
	ctx := context.Background()

	root, err := env.service.CreateFolder(ctx, "acc0000000001", "根", nil)
	if err != nil {
		t.Fatalf("CreateFolder root: %v", err)
	}
	child, err := env.service.CreateFolder(ctx, "acc0000000001", "子", &root.Folder.ID)
	if err != nil {
		t.Fatalf("CreateFolder child: %v", err)
	}
	grand, err := env.service.CreateFolder(ctx, "acc0000000001", "孙", &child.Folder.ID)
	if err != nil {
		t.Fatalf("CreateFolder grand: %v", err)
	}

	// 移入自己 → folder_cycle
	if _, err := env.service.UpdateFolder(ctx, "acc0000000001", root.Folder.ID, FolderPatch{
		ParentIDSet: true, ParentID: &root.Folder.ID,
	}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("移入自己 err = %v, want ErrInvalidRequest", err)
	}
	// 移入子孙 → folder_cycle
	_, err = env.service.UpdateFolder(ctx, "acc0000000001", root.Folder.ID, FolderPatch{
		ParentIDSet: true, ParentID: &grand.Folder.ID,
	})
	var invalid *InvalidRequestError
	if !errors.As(err, &invalid) || invalid.Reason != ReasonFolderCycle {
		t.Fatalf("移入子孙 err = %v, want folder_cycle", err)
	}
	// 移到根合法
	updated, err := env.service.UpdateFolder(ctx, "acc0000000001", child.Folder.ID, FolderPatch{
		ParentIDSet: true, ParentID: nil,
	})
	if err != nil || updated.Folder.ParentID != nil {
		t.Fatalf("移到根 = %+v (err=%v)", updated, err)
	}
	// 改名
	renamed, err := env.service.UpdateFolder(ctx, "acc0000000001", child.Folder.ID, FolderPatch{Name: stringPtr("新名字")})
	if err != nil || renamed.Folder.Name != "新名字" {
		t.Fatalf("改名 = %+v (err=%v)", renamed, err)
	}
	// 父不存在 → 404
	missing := testID("missing")
	if _, err := env.service.CreateFolder(ctx, "acc0000000001", "孤儿", &missing); !errors.Is(err, ErrNotFound) {
		t.Fatalf("父不存在 err = %v, want ErrNotFound", err)
	}
	// 文件夹名非法
	if _, err := env.service.CreateFolder(ctx, "acc0000000001", "  ", nil); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("空名 err = %v", err)
	}
	if _, err := env.service.CreateFolder(ctx, "acc0000000001", strings.Repeat("字", 101), nil); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("超长名 err = %v", err)
	}
	if _, err := env.service.CreateFolder(ctx, "acc0000000001", "控制\x01字符", nil); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("控制字符 err = %v", err)
	}
}

// TestDeleteFolderModes 覆盖 mode=move 与 mode=purge。
func TestDeleteFolderModes(t *testing.T) {
	env := newDriveTestEnv(t, nil)
	ctx := context.Background()

	folderA := &Folder{ID: testID("a"), AccountID: "acc0000000001", Name: "A", CreatedAt: testBaseMS}
	folderB := &Folder{ID: testID("b"), AccountID: "acc0000000001", Name: "B", ParentID: &folderA.ID, CreatedAt: testBaseMS + 1}
	env.repo.putFolder(folderA)
	env.repo.putFolder(folderB)

	fileA := &File{ID: testID("f1"), AccountID: "acc0000000001", FolderID: &folderA.ID, Name: "a.txt", Size: 1, CreatedAt: testBaseMS}
	fileB := &File{ID: testID("f2"), AccountID: "acc0000000001", FolderID: &folderB.ID, Name: "b.txt", Size: 1, CreatedAt: testBaseMS}
	env.repo.putFile(fileA)
	env.repo.putFile(fileB)
	writeDriveBlob(t, env.service, "acc0000000001", fileA.ID, []byte("a"))
	writeDriveBlob(t, env.service, "acc0000000001", fileB.ID, []byte("b"))

	// mode=move：直属文件移根、子文件夹挂上级、只删 A
	result, err := env.service.DeleteFolder(ctx, "acc0000000001", folderA.ID, ModeMove)
	if err != nil {
		t.Fatalf("DeleteFolder move: %v", err)
	}
	if result.MovedFiles != 1 || result.DeletedFiles != 0 {
		t.Fatalf("move result = %+v", result)
	}
	if env.repo.folder(folderA.ID) != nil {
		t.Fatal("A 未删除")
	}
	if moved := env.repo.file(fileA.ID); moved == nil || moved.FolderID != nil {
		t.Fatalf("f1 未移根: %+v", moved)
	}
	if reparented := env.repo.folder(folderB.ID); reparented == nil || reparented.ParentID != nil {
		t.Fatalf("B 未挂到上级: %+v", reparented)
	}

	// mode=purge：删 B 子树及文件、提交后删字节
	result, err = env.service.DeleteFolder(ctx, "acc0000000001", folderB.ID, ModePurge)
	if err != nil {
		t.Fatalf("DeleteFolder purge: %v", err)
	}
	if result.DeletedFiles != 1 {
		t.Fatalf("purge result = %+v", result)
	}
	if env.repo.file(fileB.ID) != nil || env.repo.folder(folderB.ID) != nil {
		t.Fatal("purge 未删行")
	}
	if _, statErr := os.Stat(filepath.Join(env.service.DataDir(), "drive", "acc0000000001", fileB.ID)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("purge 未删字节: %v", statErr)
	}

	// 非法 mode
	if _, err := env.service.DeleteFolder(ctx, "acc0000000001", folderA.ID, "bogus"); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("非法 mode err = %v", err)
	}
}

// TestListPaginationAndSearch 覆盖游标分页、查询域绑定与文件名搜索。
func TestListPaginationAndSearch(t *testing.T) {
	env := newDriveTestEnv(t, nil)
	ctx := context.Background()
	folderA := &Folder{ID: testID("a"), AccountID: "acc0000000001", Name: "A", CreatedAt: testBaseMS}
	env.repo.putFolder(folderA)

	// 5 个文件：created_at 两两相同，验证 id DESC 次序。
	for index := 0; index < 5; index++ {
		env.repo.putFile(&File{
			ID:        testID(string(rune('a' + index))),
			AccountID: "acc0000000001",
			Name:      "report-" + string(rune('a'+index)) + ".txt",
			Size:      1,
			CreatedAt: testBaseMS + int64(index/2),
		})
	}

	page1, err := env.service.List(ctx, ListQuery{AccountID: "acc0000000001", Limit: 2})
	if err != nil {
		t.Fatalf("List page1: %v", err)
	}
	if len(page1.Files) != 2 || page1.NextCursor == "" {
		t.Fatalf("page1 = %+v", page1)
	}
	page2, err := env.service.List(ctx, ListQuery{AccountID: "acc0000000001", Limit: 2, Cursor: page1.NextCursor})
	if err != nil {
		t.Fatalf("List page2: %v", err)
	}
	if len(page2.Files) != 2 || page2.NextCursor == "" {
		t.Fatalf("page2 = %+v", page2)
	}
	page3, err := env.service.List(ctx, ListQuery{AccountID: "acc0000000001", Limit: 2, Cursor: page2.NextCursor})
	if err != nil {
		t.Fatalf("List page3: %v", err)
	}
	if len(page3.Files) != 1 || page3.NextCursor != "" {
		t.Fatalf("page3 = %+v", page3)
	}
	seen := make(map[string]struct{}, 5)
	for _, page := range []*List{page1, page2, page3} {
		for _, file := range page.Files {
			if _, duplicated := seen[file.ID]; duplicated {
				t.Fatalf("分页重复文件 %s", file.ID)
			}
			seen[file.ID] = struct{}{}
		}
	}
	if len(seen) != 5 {
		t.Fatalf("分页共 %d 个文件，want 5", len(seen))
	}

	// 游标跨查询域（换 folder）→ 400 invalid_cursor
	if _, err := env.service.List(ctx, ListQuery{
		AccountID: "acc0000000001", FolderID: &folderA.ID, Cursor: page1.NextCursor,
	}); !errors.Is(err, ErrInvalidCursor) {
		t.Fatalf("跨域游标 err = %v, want ErrInvalidCursor", err)
	}
	// 不可解码游标 → invalid_cursor
	if _, err := env.service.List(ctx, ListQuery{AccountID: "acc0000000001", Cursor: "!!!"}); !errors.Is(err, ErrInvalidCursor) {
		t.Fatalf("坏游标 err = %v, want ErrInvalidCursor", err)
	}

	// 搜索：全盘按名匹配、folders 为空、folder 被忽略
	search, err := env.service.List(ctx, ListQuery{AccountID: "acc0000000001", Query: "report", FolderID: &folderA.ID, Limit: 10})
	if err != nil {
		t.Fatalf("List search: %v", err)
	}
	if len(search.Folders) != 0 || len(search.Files) != 5 {
		t.Fatalf("search = %+v", search)
	}

	// limit 越界 → invalid_limit
	if _, err := env.service.List(ctx, ListQuery{AccountID: "acc0000000001", Limit: 201}); !errors.Is(err, ErrInvalidLimit) {
		t.Fatalf("limit 越界 err = %v, want ErrInvalidLimit", err)
	}

	// folder 不存在 → 404 resource=folder
	missing := testID("missing")
	_, err = env.service.List(ctx, ListQuery{AccountID: "acc0000000001", FolderID: &missing})
	var notFoundErr *NotFoundError
	if !errors.As(err, &notFoundErr) || notFoundErr.Resource != ResourceFolder {
		t.Fatalf("folder 不存在 err = %v", err)
	}
}

// TestImportCopiesAttachment 覆盖聊天附件复制进网盘（新 id、字节一致、源生命周期不变）。
func TestImportCopiesAttachment(t *testing.T) {
	env := newDriveTestEnv(t, nil)
	ctx := context.Background()

	sourceID := testID("c1")
	payload := []byte("chat attachment payload")
	env.source.put("acc0000000001", ChatAttachment{
		ID: sourceID, Name: "src.txt", MIME: "text/plain; charset=utf-8",
		Size: int64(len(payload)), CreatedAt: testBaseMS,
	}, payload)

	file, usage, err := env.service.Import(ctx, ImportInput{
		AccountID: "acc0000000001", SourceAttachmentID: sourceID, UploaderRole: UploaderRoleApp,
	})
	if err != nil {
		t.Fatalf("Import: %v", err)
	}
	if file.ID == sourceID {
		t.Fatal("import 必须生成新网盘 id")
	}
	if file.Name != "src.txt" || file.MIME != "text/plain; charset=utf-8" || file.Size != int64(len(payload)) {
		t.Fatalf("file = %+v", file)
	}
	blob, err := os.ReadFile(filepath.Join(env.service.DataDir(), "drive", "acc0000000001", file.ID))
	if err != nil || !bytes.Equal(blob, payload) {
		t.Fatalf("复制字节 = %q (err=%v)", blob, err)
	}
	if usage.UsedBytes != int64(len(payload)) || usage.FileCount != 1 {
		t.Fatalf("usage = %+v", usage)
	}

	// 源不存在 → 404 attachment
	if _, _, err := env.service.Import(ctx, ImportInput{
		AccountID: "acc0000000001", SourceAttachmentID: testID("missing"),
	}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("源不存在 err = %v, want ErrNotFound", err)
	}
	// 源超过单文件上限 → 413 too_large
	env.source.put("acc0000000001", ChatAttachment{ID: testID("c2"), Name: "big.bin", Size: 2048}, []byte("x"))
	if _, _, err := env.service.Import(ctx, ImportInput{
		AccountID: "acc0000000001", SourceAttachmentID: testID("c2"),
	}); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("源超限 err = %v, want ErrTooLarge", err)
	}
}

// TestDownloadShareAuthorization 覆盖分享到会话后的接收方下载授权。
func TestDownloadShareAuthorization(t *testing.T) {
	env := newDriveTestEnv(t, nil)
	ctx := context.Background()

	file := uploadDriveFile(t, env.service, "acc0000000001", "shared.txt", nil, []byte("shared"))
	if _, err := env.service.Download(ctx, "acc0000000002", file.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("未分享时 acc0000000002 下载 err = %v, want ErrNotFound", err)
	}
	env.repo.grantShare(file.ID, "acc0000000002")
	if _, err := env.service.Download(ctx, "acc0000000002", file.ID); err != nil {
		t.Fatalf("分享后 acc0000000002 下载: %v", err)
	}

	if err := env.service.DeleteFile(ctx, "acc0000000001", file.ID); err != nil {
		t.Fatalf("DeleteFile: %v", err)
	}
	if env.repo.file(file.ID) != nil {
		t.Fatal("删除后行仍存在")
	}
	if _, statErr := os.Stat(filepath.Join(env.service.DataDir(), "drive", "acc0000000001", file.ID)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("删除后 blob 仍存在: %v", statErr)
	}
	_, err := env.service.Download(ctx, "acc0000000002", file.ID)
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("删除后接收方下载 err = %v, want ErrNotFound", err)
	}
}

// TestUpdateAndDeleteFile 覆盖改名/移动与非法文件名。
func TestUpdateAndDeleteFile(t *testing.T) {
	env := newDriveTestEnv(t, nil)
	ctx := context.Background()
	folderA := &Folder{ID: testID("a"), AccountID: "acc0000000001", Name: "A", CreatedAt: testBaseMS}
	env.repo.putFolder(folderA)

	file := uploadDriveFile(t, env.service, "acc0000000001", "old.txt", nil, []byte("data"))
	renamed, err := env.service.UpdateFile(ctx, "acc0000000001", file.ID, FilePatch{Name: stringPtr("new.txt")})
	if err != nil || renamed.Name != "new.txt" || renamed.UpdatedAt < file.UpdatedAt {
		t.Fatalf("改名 = %+v (err=%v)", renamed, err)
	}
	moved, err := env.service.UpdateFile(ctx, "acc0000000001", file.ID, FilePatch{
		FolderIDSet: true, FolderID: &folderA.ID,
	})
	if err != nil || moved.FolderID == nil || *moved.FolderID != folderA.ID {
		t.Fatalf("移动 = %+v (err=%v)", moved, err)
	}
	// folderId:null → 根
	toRoot, err := env.service.UpdateFile(ctx, "acc0000000001", file.ID, FilePatch{FolderIDSet: true, FolderID: nil})
	if err != nil || toRoot.FolderID != nil {
		t.Fatalf("移根 = %+v (err=%v)", toRoot, err)
	}
	// 空文件名 → 400
	if _, err := env.service.UpdateFile(ctx, "acc0000000001", file.ID, FilePatch{Name: stringPtr("   ")}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("空文件名 err = %v", err)
	}
	// 不存在的文件 → 404
	if _, err := env.service.UpdateFile(ctx, "acc0000000001", testID("missing"), FilePatch{Name: stringPtr("x.txt")}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("不存在文件 err = %v", err)
	}
}

// TestBindDrive 覆盖分享引用行写入与属主校验。
func TestBindDrive(t *testing.T) {
	env := newDriveTestEnv(t, nil)
	ctx := context.Background()

	file := uploadDriveFile(t, env.service, "acc0000000001", "share.txt", nil, []byte("share"))
	var bound *File
	err := env.repo.WithinTx(ctx, func(tx Tx) error {
		result, bindErr := env.service.BindDrive(ctx, tx, "acc0000000001", file.ID, "m1", "c1", 0)
		if bindErr != nil {
			return bindErr
		}
		bound = result
		return nil
	})
	if err != nil {
		t.Fatalf("BindDrive: %v", err)
	}
	if bound.ID != file.ID {
		t.Fatalf("bound = %+v", bound)
	}
	refs := env.repo.refsOf()
	if len(refs) != 1 || refs[0].Kind != KindDrive || refs[0].MessageID != "m1" || refs[0].Position != 0 {
		t.Fatalf("refs = %+v", refs)
	}

	// 非属主 → 404
	if err := env.repo.WithinTx(ctx, func(tx Tx) error {
		_, bindErr := env.service.BindDrive(ctx, tx, "acc0000000002", file.ID, "m2", "c1", 1)
		return bindErr
	}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("非属主绑定 err = %v, want ErrNotFound", err)
	}
	// position 非法 → 400
	if err := env.repo.WithinTx(ctx, func(tx Tx) error {
		_, bindErr := env.service.BindDrive(ctx, tx, "acc0000000001", file.ID, "m3", "c1", 10)
		return bindErr
	}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("position 非法 err = %v, want ErrInvalidRequest", err)
	}
}

// TestPurgeAccount 覆盖账号注销网盘字节清理（先删行 → 删字节，S5 §4.3）。
func TestPurgeAccount(t *testing.T) {
	env := newDriveTestEnv(t, nil)
	ctx := context.Background()

	keep := uploadDriveFile(t, env.service, "acc0000000002", "keep.txt", nil, []byte("keep"))
	fileA := uploadDriveFile(t, env.service, "acc0000000001", "a.txt", nil, []byte("aaa"))
	fileB := uploadDriveFile(t, env.service, "acc0000000001", "b.txt", nil, []byte("bb"))

	result, err := env.service.PurgeAccount(ctx, "acc0000000001")
	if err != nil {
		t.Fatalf("PurgeAccount: %v", err)
	}
	if result.Files != 2 || result.RemovedBlobs != 2 {
		t.Fatalf("purge result = %+v", result)
	}
	if env.repo.file(fileA.ID) != nil || env.repo.file(fileB.ID) != nil {
		t.Fatal("注销后网盘行仍存在")
	}
	assertNoDriveBlobs(t, env.service.DataDir(), "acc0000000001")
	if env.repo.file(keep.ID) == nil {
		t.Fatal("其它账号文件行被误删")
	}
	if _, statErr := os.Stat(filepath.Join(env.service.DataDir(), "drive", "acc0000000002", keep.ID)); statErr != nil {
		t.Fatalf("其它账号字节被误删: %v", statErr)
	}
}

// writeDriveBlob 在 testing.TempDir 的 drive/<acc>/ 下写入测试字节。
func writeDriveBlob(t *testing.T, service *Service, accountID, fileID string, payload []byte) {
	t.Helper()
	dir := filepath.Join(service.DataDir(), "drive", accountID)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, fileID), payload, 0o600); err != nil {
		t.Fatalf("写入网盘 blob: %v", err)
	}
}

// assertNoDriveBlobs 断言账号目录不存在或为空。
func assertNoDriveBlobs(t *testing.T, dataDir, accountID string) {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(dataDir, "drive", accountID))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return
		}
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("账号目录残留 %d 个文件", len(entries))
	}
}
