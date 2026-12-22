// 本文件是 files 包的单元测试：配额/超限/TTL 清扫/下载授权/绑定/对账。
// 持久化用内存 fake 实现 Repository+Tx（domain 只依赖接口，S1 §7）；字节写真实临时目录。
package files

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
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

// fakeMessageAttachment 是 message_attachments 引用行的内存记录。
type fakeMessageAttachment struct {
	Kind           string
	FileID         string
	MessageID      string
	ConversationID string
	Position       int
}

// fakeRepo 是 Repository+Tx 的内存实现。
type fakeRepo struct {
	mu      sync.Mutex
	rows    map[string]*Attachment
	members map[string]bool
	refs    []fakeMessageAttachment

	// usageOverride 可覆盖 Usage（用于模拟配额快路径/事务复查不同结果）。
	usageOverride func(call int) (Usage, error)
	usageCalls    int
	failInsert    error
}

// newFakeRepo 构造空内存仓储。
func newFakeRepo() *fakeRepo {
	return &fakeRepo{rows: make(map[string]*Attachment), members: make(map[string]bool)}
}

// put 直接写入一行（测试夹具用；行内容按值拷贝）。
func (f *fakeRepo) put(attachment *Attachment) {
	f.mu.Lock()
	defer f.mu.Unlock()
	copied := *attachment
	f.rows[attachment.ID] = &copied
}

// get 读取一行副本（不存在返回 nil）。
func (f *fakeRepo) get(fileID string) *Attachment {
	f.mu.Lock()
	defer f.mu.Unlock()
	row, ok := f.rows[fileID]
	if !ok {
		return nil
	}
	copied := *row
	return &copied
}

// grantMember 允许 accountID 通过附件 fileID 的引用会话成员校验。
func (f *fakeRepo) grantMember(fileID, accountID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.members[fileID+"|"+accountID] = true
}

// refsOf 返回全部 message_attachments 引用行副本。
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
	for _, row := range f.rows {
		if row.OwnerAccountID != accountID || row.DeletedAt != nil {
			continue
		}
		usage.UsedBytes += row.Size
		usage.FileCount++
	}
	return usage
}

// LoadAttachment 实现 Repository。
func (f *fakeRepo) LoadAttachment(_ context.Context, fileID string) (*Attachment, error) {
	return f.get(fileID), nil
}

// LookupUpload 实现 Repository。
func (f *fakeRepo) LookupUpload(_ context.Context, ownerAccountID, uploadID string) (*Attachment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, row := range f.rows {
		if row.OwnerAccountID == ownerAccountID && uploadID != "" && row.UploadID == uploadID {
			copied := *row
			return &copied, nil
		}
	}
	return nil, nil
}

// CleanupStats 实现 Repository。
func (f *fakeRepo) CleanupStats(_ context.Context, accountID string, cutoffAt int64) (CleanupStats, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var stats CleanupStats
	for _, row := range f.rows {
		if row.OwnerAccountID != accountID || row.DeletedAt != nil {
			continue
		}
		stats.UsageUsedBytes += row.Size
		stats.UsageFileCount++
		if row.Status != StatusAttached {
			continue
		}
		if row.CreatedAt < cutoffAt {
			stats.OlderFileCount++
			stats.OlderBytes += row.Size
		} else {
			stats.WithinFileCount++
			stats.WithinBytes += row.Size
		}
	}
	return stats, nil
}

// ListCleanupCandidates 实现 Tx。
func (f *fakeRepo) ListCleanupCandidates(_ context.Context, ownerAccountID, scope string, cutoffAt int64) ([]*Attachment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*Attachment, 0, 8)
	for _, row := range f.rows {
		if row.OwnerAccountID != ownerAccountID || row.DeletedAt != nil || row.Status != StatusAttached {
			continue
		}
		switch scope {
		case CleanupScopeOlderThan7d:
			if row.CreatedAt >= cutoffAt {
				continue
			}
		case CleanupScopeWithin7d:
			if row.CreatedAt < cutoffAt {
				continue
			}
		case CleanupScopeAll:
		default:
			return nil, fmt.Errorf("files: 未知清理 scope %q", scope)
		}
		copied := *row
		out = append(out, &copied)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedAt != out[j].CreatedAt {
			return out[i].CreatedAt < out[j].CreatedAt
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

// Usage 实现 Repository。
func (f *fakeRepo) Usage(_ context.Context, accountID string) (Usage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.usageCalls++
	if f.usageOverride != nil {
		return f.usageOverride(f.usageCalls)
	}
	return f.usageLocked(accountID), nil
}

// ReferencedConversationMember 实现 Repository。
func (f *fakeRepo) ReferencedConversationMember(_ context.Context, fileID, accountID string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.members[fileID+"|"+accountID], nil
}

// ExpiredPending 实现 Repository。
func (f *fakeRepo) ExpiredPending(_ context.Context, now int64, limit int) ([]*Attachment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var expired []*Attachment
	for _, row := range f.rows {
		if row.DeletedAt != nil || row.Status != StatusPending || row.ExpiresAt == nil {
			continue
		}
		if *row.ExpiresAt >= now {
			continue
		}
		copied := *row
		expired = append(expired, &copied)
	}
	sort.Slice(expired, func(i, j int) bool { return expired[i].ID < expired[j].ID })
	if len(expired) > limit {
		expired = expired[:limit]
	}
	return expired, nil
}

// LiveAttachments 实现 Repository。
func (f *fakeRepo) LiveAttachments(_ context.Context, afterID string, limit int) ([]*Attachment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ids := make([]string, 0, len(f.rows))
	for id, row := range f.rows {
		if row.DeletedAt != nil || id <= afterID {
			continue
		}
		ids = append(ids, id)
	}
	sort.Strings(ids)
	if len(ids) > limit {
		ids = ids[:limit]
	}
	out := make([]*Attachment, 0, len(ids))
	for _, id := range ids {
		copied := *f.rows[id]
		out = append(out, &copied)
	}
	return out, nil
}

// WithinTx 实现 Repository（内存 fake 不做真实回滚）。
func (f *fakeRepo) WithinTx(_ context.Context, fn func(tx Tx) error) error {
	return fn(f)
}

// GetAttachment 实现 Tx。
func (f *fakeRepo) GetAttachment(ctx context.Context, fileID string) (*Attachment, error) {
	return f.LoadAttachment(ctx, fileID)
}

// AccountUsage 实现 Tx。
func (f *fakeRepo) AccountUsage(ctx context.Context, accountID string) (Usage, error) {
	return f.Usage(ctx, accountID)
}

// InsertAttachment 实现 Tx。
func (f *fakeRepo) InsertAttachment(_ context.Context, attachment *Attachment) error {
	if f.failInsert != nil {
		return f.failInsert
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	copied := *attachment
	f.rows[attachment.ID] = &copied
	return nil
}

// MarkAttached 实现 Tx。
func (f *fakeRepo) MarkAttached(_ context.Context, fileID string, _ int64) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	row, ok := f.rows[fileID]
	if !ok || row.DeletedAt != nil || row.Status != StatusPending {
		return false, nil
	}
	row.Status = StatusAttached
	row.ExpiresAt = nil
	return true, nil
}

// MarkDeleted 实现 Tx。
func (f *fakeRepo) MarkDeleted(_ context.Context, fileID string, nowMS int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	row, ok := f.rows[fileID]
	if !ok || row.DeletedAt != nil {
		return nil
	}
	deletedAt := nowMS
	row.DeletedAt = &deletedAt
	return nil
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

// countingReader 统计被读取的次数（用于断言超限时未读 body）。
type countingReader struct {
	data  []byte
	reads int
}

// Read 实现 io.Reader。
func (r *countingReader) Read(p []byte) (int, error) {
	r.reads++
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

// testBaseMS 是测试固定时间（毫秒）。
const testBaseMS int64 = 1765000000000

// newTestService 用零值以外的固定限制构造服务（单文件 1 KiB、配额 4 KiB、TTL 1h）。
func newTestService(t *testing.T, repo *fakeRepo) (*Service, *fakeClock) {
	t.Helper()
	clock := &fakeClock{now: time.UnixMilli(testBaseMS).UTC()}
	service, err := NewService(Config{
		DataDir:      t.TempDir(),
		FileMaxBytes: 1024,
		QuotaBytes:   4096,
		PendingTTL:   time.Hour,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now:          clock.Now,
	}, repo)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	return service, clock
}

// newTestServiceWithConfig 允许测试覆盖 Config。
func newTestServiceWithConfig(t *testing.T, repo *fakeRepo, mutate func(cfg *Config)) (*Service, *fakeClock) {
	t.Helper()
	clock := &fakeClock{now: time.UnixMilli(testBaseMS).UTC()}
	cfg := Config{
		DataDir:      t.TempDir(),
		FileMaxBytes: 1024,
		QuotaBytes:   4096,
		PendingTTL:   time.Hour,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now:          clock.Now,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	service, err := NewService(cfg, repo)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	return service, clock
}

// upload 是测试用上传便捷封装。
func upload(t *testing.T, service *Service, owner, name string, body []byte) (*Attachment, Usage) {
	t.Helper()
	attachment, usage, err := service.Upload(context.Background(), UploadInput{
		OwnerAccountID: owner,
		RawFileName:    name,
		ContentLength:  int64(len(body)),
		Body:           bytes.NewReader(body),
	})
	if err != nil {
		t.Fatalf("Upload(%s): %v", name, err)
	}
	return attachment, usage
}

// TestUploadWritesBlobAndPendingRow 覆盖正常上传：blob 落 files/<id>、无 .part 残留、pending+TTL。
func TestUploadWritesBlobAndPendingRow(t *testing.T) {
	repo := newFakeRepo()
	service, _ := newTestService(t, repo)

	body := []byte("hello attachment")
	attachment, usage := upload(t, service, "acc0000000001", "quarter%20report.pdf", body)

	if attachment.Status != StatusPending {
		t.Fatalf("status = %q, want pending", attachment.Status)
	}
	if attachment.Name != "quarter report.pdf" {
		t.Fatalf("name = %q, want 解码后的显示名", attachment.Name)
	}
	if attachment.MIME != "application/pdf" {
		t.Fatalf("mime = %q, want application/pdf", attachment.MIME)
	}
	if attachment.Size != int64(len(body)) {
		t.Fatalf("size = %d, want %d", attachment.Size, len(body))
	}
	if attachment.ExpiresAt == nil || *attachment.ExpiresAt != testBaseMS+time.Hour.Milliseconds() {
		t.Fatalf("expiresAt = %v, want createdAt+1h", attachment.ExpiresAt)
	}
	if usage.UsedBytes != int64(len(body)) || usage.FileCount != 1 || usage.QuotaBytes != 4096 {
		t.Fatalf("usage = %+v", usage)
	}

	blobPath := filepath.Join(service.DataDir(), "files", attachment.ID)
	content, err := os.ReadFile(blobPath)
	if err != nil {
		t.Fatalf("读取附件字节: %v", err)
	}
	if !bytes.Equal(content, body) {
		t.Fatalf("blob 内容 = %q, want %q", content, body)
	}
	parts, err := filepath.Glob(filepath.Join(service.DataDir(), "buffer", "*.part"))
	if err != nil || len(parts) != 0 {
		t.Fatalf("buffer 残留 = %v (err=%v)", parts, err)
	}
	if row := repo.get(attachment.ID); row == nil || row.CreatedAt != testBaseMS {
		t.Fatalf("元数据行 = %+v", row)
	}
}

// TestUploadTooLargeRejectedBeforeReadingBody 覆盖单文件上限预检：413 且不读 body、不落文件。
func TestUploadTooLargeRejectedBeforeReadingBody(t *testing.T) {
	repo := newFakeRepo()
	service, _ := newTestService(t, repo)

	reader := &countingReader{data: make([]byte, 2048)}
	_, _, err := service.Upload(context.Background(), UploadInput{
		OwnerAccountID: "acc0000000001",
		RawFileName:    "big.bin",
		ContentLength:  2048,
		Body:           reader,
	})
	var tooLarge *TooLargeError
	if !errors.As(err, &tooLarge) {
		t.Fatalf("err = %v, want TooLargeError", err)
	}
	if tooLarge.LimitBytes != 1024 {
		t.Fatalf("limitBytes = %d, want 1024", tooLarge.LimitBytes)
	}
	if reader.reads != 0 {
		t.Fatalf("超限时读取了 body %d 次，want 0", reader.reads)
	}
	assertDirEmpty(t, filepath.Join(service.DataDir(), "files"))
	assertDirEmpty(t, filepath.Join(service.DataDir(), "buffer"))
}

// TestUploadQuotaFastPath 覆盖配额快路径：收字节前拒绝，不产生 blob/行。
func TestUploadQuotaFastPath(t *testing.T) {
	repo := newFakeRepo()
	repo.usageOverride = func(int) (Usage, error) {
		return Usage{UsedBytes: 4096, FileCount: 10}, nil
	}
	service, _ := newTestService(t, repo)

	_, _, err := service.Upload(context.Background(), UploadInput{
		OwnerAccountID: "acc0000000001",
		RawFileName:    "x.txt",
		ContentLength:  10,
		Body:           bytes.NewReader([]byte("0123456789")),
	})
	var quota *QuotaError
	if !errors.As(err, &quota) {
		t.Fatalf("err = %v, want QuotaError", err)
	}
	if quota.Scope != ScopeAttachments || quota.UsedBytes != 4096 || quota.QuotaBytes != 4096 {
		t.Fatalf("quota = %+v", quota)
	}
	assertDirEmpty(t, filepath.Join(service.DataDir(), "files"))
}

// TestUploadQuotaRecheckDeletesBlob 覆盖事务内配额复查失败：已 rename 的 blob 必须删除。
func TestUploadQuotaRecheckDeletesBlob(t *testing.T) {
	repo := newFakeRepo()
	repo.usageOverride = func(call int) (Usage, error) {
		if call == 1 {
			return Usage{}, nil // 快路径通过
		}
		return Usage{UsedBytes: 4096, FileCount: 1}, fmt.Errorf("quota 复查数据")
	}
	service, _ := newTestService(t, repo)

	_, _, err := service.Upload(context.Background(), UploadInput{
		OwnerAccountID: "acc0000000001",
		RawFileName:    "x.txt",
		ContentLength:  10,
		Body:           bytes.NewReader([]byte("0123456789")),
	})
	if err == nil {
		t.Fatal("期望事务内配额复查失败")
	}
	// usageOverride 返回 error 时会被包装为基础设施错误；这里只验证 blob 已补偿删除。
	assertDirEmpty(t, filepath.Join(service.DataDir(), "files"))
}

// TestUploadQuotaRecheckExceeded 覆盖快路径通过、事务内 SUM 显示超配：返回 413 且删 blob。
func TestUploadQuotaRecheckExceeded(t *testing.T) {
	repo := newFakeRepo()
	repo.usageOverride = func(call int) (Usage, error) {
		if call == 1 {
			return Usage{}, nil
		}
		return Usage{UsedBytes: 4096, FileCount: 0}, nil
	}
	service, _ := newTestService(t, repo)

	_, _, err := service.Upload(context.Background(), UploadInput{
		OwnerAccountID: "acc0000000001",
		RawFileName:    "x.txt",
		ContentLength:  10,
		Body:           bytes.NewReader([]byte("0123456789")),
	})
	var quota *QuotaError
	if !errors.As(err, &quota) {
		t.Fatalf("err = %v, want QuotaError", err)
	}
	assertDirEmpty(t, filepath.Join(service.DataDir(), "files"))
	assertDirEmpty(t, filepath.Join(service.DataDir(), "buffer"))
	if len(repo.rows) != 0 {
		t.Fatalf("rows = %d, want 0（事务失败不留行）", len(repo.rows))
	}
}

// TestUploadContentLengthMismatch 覆盖实收字节与声明值不一致：400 且不留临时文件。
func TestUploadContentLengthMismatch(t *testing.T) {
	repo := newFakeRepo()
	service, _ := newTestService(t, repo)

	_, _, err := service.Upload(context.Background(), UploadInput{
		OwnerAccountID: "acc0000000001",
		RawFileName:    "short.txt",
		ContentLength:  10,
		Body:           bytes.NewReader([]byte("01234")),
	})
	var invalid *InvalidRequestError
	if !errors.As(err, &invalid) {
		t.Fatalf("err = %v, want InvalidRequestError", err)
	}
	if invalid.Reason != ReasonContentLengthMismatch {
		t.Fatalf("reason = %q, want %q", invalid.Reason, ReasonContentLengthMismatch)
	}
	assertDirEmpty(t, filepath.Join(service.DataDir(), "files"))
	assertDirEmpty(t, filepath.Join(service.DataDir(), "buffer"))
}

// TestUploadRequiresFileNameAndContentLength 覆盖缺文件名/缺长度（chunked）的 400。
func TestUploadRequiresFileNameAndContentLength(t *testing.T) {
	repo := newFakeRepo()
	service, _ := newTestService(t, repo)

	if _, _, err := service.Upload(context.Background(), UploadInput{
		OwnerAccountID: "acc0000000001", RawFileName: "   ", ContentLength: 1, Body: bytes.NewReader([]byte{1}),
	}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("缺文件名 err = %v, want ErrInvalidRequest", err)
	}

	if _, _, err := service.Upload(context.Background(), UploadInput{
		OwnerAccountID: "acc0000000001", RawFileName: "a.txt", ContentLength: -1, Body: bytes.NewReader(nil),
	}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("chunked err = %v, want ErrInvalidRequest", err)
	}
}

// TestSanitizeFileNameAndMIME 覆盖文件名清洗与 mime 白名单。
func TestSanitizeFileNameAndMIME(t *testing.T) {
	cases := []struct {
		raw  string
		name string
		mime string
	}{
		{raw: `C:\Users\me\报告 2026.pdf`, name: "报告 2026.pdf", mime: "application/pdf"},
		{raw: "../../etc/passwd", name: "passwd", mime: "application/octet-stream"},
		{raw: `bad:name?.txt`, name: "bad_name_.txt", mime: "text/plain; charset=utf-8"},
		{raw: "dir/", name: "dir", mime: "application/octet-stream"},
		{raw: "   ", name: "file", mime: "application/octet-stream"},
	}
	for _, testCase := range cases {
		if got := SanitizeFileName(testCase.raw); got != testCase.name {
			t.Fatalf("SanitizeFileName(%q) = %q, want %q", testCase.raw, got, testCase.name)
		}
		if got := MIMEOf(testCase.name); got != testCase.mime {
			t.Fatalf("MIMEOf(%q) = %q, want %q", testCase.name, got, testCase.mime)
		}
	}
	longName := ""
	for index := 0; index < 300; index++ {
		longName += "字"
	}
	if got := SanitizeFileName(longName); runeLen(got) > maxFileNameRunes {
		t.Fatalf("长文件名截断后 %d 字符，want ≤%d", runeLen(got), maxFileNameRunes)
	}
}

// TestValidateRefs 覆盖附件引用集合校验（重复/数量/kind/时长）。
func TestValidateRefs(t *testing.T) {
	valid := []Ref{{Kind: KindChat, ID: "0123456789abcdef0123456789abcdef"}}
	if err := ValidateRefs(valid, 10); err != nil {
		t.Fatalf("合法引用 err = %v", err)
	}
	if err := ValidateRefs([]Ref{
		{Kind: KindChat, ID: "0123456789abcdef0123456789abcdef"},
		{Kind: KindChat, ID: "0123456789abcdef0123456789abcdef"},
	}, 10); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("重复引用 err = %v, want ErrInvalidRequest", err)
	}
	tooMany := make([]Ref, 0, 11)
	for index := 0; index < 11; index++ {
		tooMany = append(tooMany, Ref{Kind: KindChat, ID: fmt.Sprintf("%032x", index+1)})
	}
	if err := ValidateRefs(tooMany, 10); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("数量超限 err = %v, want ErrInvalidRequest", err)
	}
	if err := ValidateRefs([]Ref{{Kind: "other", ID: valid[0].ID}}, 10); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("kind 非法 err = %v, want ErrInvalidRequest", err)
	}
	duration := int64(600001)
	if err := ValidateRefs([]Ref{{Kind: KindChat, ID: valid[0].ID, DurationMS: &duration}}, 10); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("duration 超限 err = %v, want ErrInvalidRequest", err)
	}
}

// TestSweepExpiresPending 覆盖 TTL 清扫：pending 到期标记删除并删 blob，attached 不动。
func TestSweepExpiresPending(t *testing.T) {
	repo := newFakeRepo()
	service, clock := newTestService(t, repo)

	expired, _ := upload(t, service, "acc0000000001", "old.txt", []byte("old"))
	alsoPending, _ := upload(t, service, "acc0000000001", "new.txt", []byte("new"))
	repo.put(&Attachment{
		ID: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", OwnerAccountID: "acc0000000001", Name: "attached.txt",
		Size: 4, MIME: "text/plain; charset=utf-8", Status: StatusAttached, CreatedAt: testBaseMS,
	})
	if err := os.WriteFile(filepath.Join(service.DataDir(), "files", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"), []byte("keep"), 0o600); err != nil {
		t.Fatalf("写入 attached blob: %v", err)
	}

	clock.Advance(2 * time.Hour)
	result, err := service.Sweep(context.Background())
	if err != nil {
		t.Fatalf("Sweep: %v", err)
	}
	if result.ExpiredAttachments != 2 {
		t.Fatalf("expired = %d, want 2", result.ExpiredAttachments)
	}
	if row := repo.get(expired.ID); row == nil || row.DeletedAt == nil {
		t.Fatalf("过期附件行未标记删除: %+v", row)
	}
	if row := repo.get(alsoPending.ID); row == nil || row.DeletedAt == nil {
		t.Fatalf("同批 pending 未按 TTL 清扫: %+v", row)
	}
	if _, statErr := os.Stat(filepath.Join(service.DataDir(), "files", expired.ID)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("过期 blob 仍存在: %v", statErr)
	}
	if _, statErr := os.Stat(filepath.Join(service.DataDir(), "files", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")); statErr != nil {
		t.Fatalf("attached blob 被误删: %v", statErr)
	}
	if usage, usageErr := service.Usage(context.Background(), "acc0000000001"); usageErr != nil || usage.UsedBytes != 4 {
		t.Fatalf("清扫后 usage = %+v (err=%v)", usage, usageErr)
	}
}

// TestSweepRemovesStalePart 覆盖 buffer/*.part 超时清理。
func TestSweepRemovesStalePart(t *testing.T) {
	repo := newFakeRepo()
	service, clock := newTestService(t, repo)

	partPath := filepath.Join(service.DataDir(), "buffer", "cccccccccccccccccccccccccccccccc.part")
	if err := os.WriteFile(partPath, []byte("partial"), 0o600); err != nil {
		t.Fatalf("写入 .part: %v", err)
	}
	oldTime := clock.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(partPath, oldTime, oldTime); err != nil {
		t.Fatalf("Chtimes: %v", err)
	}
	freshPath := filepath.Join(service.DataDir(), "buffer", "dddddddddddddddddddddddddddddddd.part")
	if err := os.WriteFile(freshPath, []byte("partial"), 0o600); err != nil {
		t.Fatalf("写入新 .part: %v", err)
	}

	result, err := service.Sweep(context.Background())
	if err != nil {
		t.Fatalf("Sweep: %v", err)
	}
	if result.RemovedPartFiles != 1 {
		t.Fatalf("removedParts = %d, want 1", result.RemovedPartFiles)
	}
	if _, statErr := os.Stat(partPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("过期 .part 未删除: %v", statErr)
	}
	if _, statErr := os.Stat(freshPath); statErr != nil {
		t.Fatalf("新 .part 被误删: %v", statErr)
	}
}

// TestDownloadAuthorization 覆盖下载授权矩阵（属主/引用会话成员/非成员/过期/删除/字节缺失）。
func TestDownloadAuthorization(t *testing.T) {
	ctx := context.Background()

	t.Run("属主可下载 pending", func(t *testing.T) {
		repo := newFakeRepo()
		service, _ := newTestService(t, repo)
		attachment, _ := upload(t, service, "acc0000000001", "a.txt", []byte("hello"))
		download, err := service.Download(ctx, "acc0000000001", attachment.ID)
		if err != nil {
			t.Fatalf("Download: %v", err)
		}
		if download.Size != 5 || download.Path != filepath.Join(service.DataDir(), "files", attachment.ID) {
			t.Fatalf("download = %+v", download)
		}
	})

	t.Run("跨账号 pending 按不存在", func(t *testing.T) {
		repo := newFakeRepo()
		service, _ := newTestService(t, repo)
		attachment, _ := upload(t, service, "acc0000000001", "a.txt", []byte("hello"))
		_, err := service.Download(ctx, "acc0000000002", attachment.ID)
		var notFoundErr *NotFoundError
		if !errors.As(err, &notFoundErr) || notFoundErr.Reason != ReasonMissing {
			t.Fatalf("err = %v, want NotFound(missing)", err)
		}
	})

	t.Run("attached 引用会话成员可下载", func(t *testing.T) {
		repo := newFakeRepo()
		service, _ := newTestService(t, repo)
		attachment, _ := upload(t, service, "acc0000000001", "a.txt", []byte("hello"))
		bindAttachment(t, service, repo, "acc0000000001", attachment.ID, "m1", "c1", 0)
		repo.grantMember(attachment.ID, "acc0000000002")
		if _, err := service.Download(ctx, "acc0000000002", attachment.ID); err != nil {
			t.Fatalf("成员下载: %v", err)
		}
	})

	t.Run("attached 非成员按不存在", func(t *testing.T) {
		repo := newFakeRepo()
		service, _ := newTestService(t, repo)
		attachment, _ := upload(t, service, "acc0000000001", "a.txt", []byte("hello"))
		bindAttachment(t, service, repo, "acc0000000001", attachment.ID, "m1", "c1", 0)
		_, err := service.Download(ctx, "acc0000000003", attachment.ID)
		var notFoundErr *NotFoundError
		if !errors.As(err, &notFoundErr) || notFoundErr.Reason != ReasonMissing {
			t.Fatalf("err = %v, want NotFound(missing)", err)
		}
	})

	t.Run("过期 pending 返回 expired", func(t *testing.T) {
		repo := newFakeRepo()
		service, clock := newTestService(t, repo)
		attachment, _ := upload(t, service, "acc0000000001", "a.txt", []byte("hello"))
		clock.Advance(2 * time.Hour)
		_, err := service.Download(ctx, "acc0000000001", attachment.ID)
		var notFoundErr *NotFoundError
		if !errors.As(err, &notFoundErr) || notFoundErr.Reason != ReasonExpired {
			t.Fatalf("err = %v, want NotFound(expired)", err)
		}
	})

	t.Run("已删除返回 deleted", func(t *testing.T) {
		repo := newFakeRepo()
		service, _ := newTestService(t, repo)
		attachment, _ := upload(t, service, "acc0000000001", "a.txt", []byte("hello"))
		repo.put(&Attachment{
			ID: attachment.ID, OwnerAccountID: "acc0000000001", Name: attachment.Name, Size: 5,
			MIME: attachment.MIME, Status: StatusPending, CreatedAt: attachment.CreatedAt,
			ExpiresAt: attachment.ExpiresAt, DeletedAt: int64Ptr(testBaseMS),
		})
		_, err := service.Download(ctx, "acc0000000001", attachment.ID)
		var notFoundErr *NotFoundError
		if !errors.As(err, &notFoundErr) || notFoundErr.Reason != ReasonDeleted {
			t.Fatalf("err = %v, want NotFound(deleted)", err)
		}
	})

	t.Run("行在字节丢自愈删除并 404", func(t *testing.T) {
		repo := newFakeRepo()
		service, _ := newTestService(t, repo)
		attachment, _ := upload(t, service, "acc0000000001", "a.txt", []byte("hello"))
		if err := os.Remove(filepath.Join(service.DataDir(), "files", attachment.ID)); err != nil {
			t.Fatalf("删除 blob: %v", err)
		}
		_, err := service.Download(ctx, "acc0000000001", attachment.ID)
		var notFoundErr *NotFoundError
		if !errors.As(err, &notFoundErr) {
			t.Fatalf("err = %v, want NotFound", err)
		}
		if row := repo.get(attachment.ID); row == nil || row.DeletedAt == nil {
			t.Fatalf("自愈未标记删除: %+v", row)
		}
	})

	t.Run("id 非法按不存在", func(t *testing.T) {
		repo := newFakeRepo()
		service, _ := newTestService(t, repo)
		if _, err := service.Download(ctx, "acc0000000001", "../etc/passwd"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("err = %v, want ErrNotFound", err)
		}
	})
}

// TestDeletePendingThenConflict 覆盖取消上传与 attached 409。
func TestDeletePendingThenConflict(t *testing.T) {
	ctx := context.Background()
	repo := newFakeRepo()
	service, _ := newTestService(t, repo)

	attachment, _ := upload(t, service, "acc0000000001", "a.txt", []byte("hello"))
	if err := service.Delete(ctx, "acc0000000001", attachment.ID); err != nil {
		t.Fatalf("Delete pending: %v", err)
	}
	if row := repo.get(attachment.ID); row == nil || row.DeletedAt == nil {
		t.Fatalf("删除后行 = %+v", row)
	}
	if _, statErr := os.Stat(filepath.Join(service.DataDir(), "files", attachment.ID)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("删除后 blob 仍存在: %v", statErr)
	}
	if err := service.Delete(ctx, "acc0000000001", attachment.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("重复删除 err = %v, want ErrNotFound", err)
	}

	other, _ := upload(t, service, "acc0000000001", "b.txt", []byte("world"))
	bindAttachment(t, service, repo, "acc0000000001", other.ID, "m2", "c1", 0)
	if err := service.Delete(ctx, "acc0000000001", other.ID); !errors.Is(err, ErrConflict) {
		t.Fatalf("删除 attached err = %v, want ErrConflict", err)
	}
	if err := service.Delete(ctx, "acc0000000002", other.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("跨账号删除 err = %v, want ErrNotFound", err)
	}
}

// TestBindChat 覆盖绑定：pending→attached、引用行、一次性与属主校验。
func TestBindChat(t *testing.T) {
	ctx := context.Background()
	repo := newFakeRepo()
	service, _ := newTestService(t, repo)

	attachment, _ := upload(t, service, "acc0000000001", "a.txt", []byte("hello"))
	bound := bindAttachment(t, service, repo, "acc0000000001", attachment.ID, "m1", "c1", 0)
	if bound.Kind != KindChat || bound.Name != "a.txt" || bound.Size != 5 {
		t.Fatalf("bound = %+v", bound)
	}
	if row := repo.get(attachment.ID); row == nil || row.Status != StatusAttached || row.ExpiresAt != nil {
		t.Fatalf("绑定后行 = %+v", row)
	}
	refs := repo.refsOf()
	if len(refs) != 1 || refs[0].FileID != attachment.ID || refs[0].ConversationID != "c1" || refs[0].Position != 0 {
		t.Fatalf("refs = %+v", refs)
	}

	// 二次绑定 → 409 conflict（一次性绑定）
	err := repo.WithinTx(ctx, func(tx Tx) error {
		_, bindErr := service.BindChat(ctx, tx, "acc0000000001", attachment.ID, "m2", "c1", 0)
		return bindErr
	})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("二次绑定 err = %v, want ErrConflict", err)
	}

	// 跨账号绑定 → 404（属主校验）
	pending, _ := upload(t, service, "acc0000000001", "b.txt", []byte("world"))
	if err := repo.WithinTx(ctx, func(tx Tx) error {
		_, bindErr := service.BindChat(ctx, tx, "acc0000000002", pending.ID, "m3", "c1", 1)
		return bindErr
	}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("跨账号绑定 err = %v, want ErrNotFound", err)
	}

	// 过期 pending → 404 expired
	expiring, _ := upload(t, service, "acc0000000001", "c.txt", []byte("hi"))
	repo.put(&Attachment{
		ID: expiring.ID, OwnerAccountID: "acc0000000001", Name: expiring.Name, Size: expiring.Size,
		MIME: expiring.MIME, Status: StatusPending, CreatedAt: expiring.CreatedAt,
		ExpiresAt: int64Ptr(testBaseMS - 1),
	})
	if err := repo.WithinTx(ctx, func(tx Tx) error {
		_, bindErr := service.BindChat(ctx, tx, "acc0000000001", expiring.ID, "m4", "c1", 2)
		return bindErr
	}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("过期绑定 err = %v, want ErrNotFound", err)
	}
}

// TestReconcile 覆盖对账：孤儿 blob 与幽灵行的 dry-run/fix 行为。
func TestReconcile(t *testing.T) {
	ctx := context.Background()
	repo := newFakeRepo()
	service, clock := newTestService(t, repo)

	// 幽灵行：行在 blob 丢，且行创建时间超过宽限期。
	ghost := &Attachment{
		ID: "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee", OwnerAccountID: "acc0000000001", Name: "ghost.txt",
		Size: 3, MIME: "text/plain; charset=utf-8", Status: StatusAttached, CreatedAt: testBaseMS - int64(2*time.Hour/time.Millisecond),
	}
	repo.put(ghost)
	// 孤儿 blob：无行、mtime 超宽限期。
	orphanPath := filepath.Join(service.DataDir(), "files", "ffffffffffffffffffffffffffffffff")
	if err := os.WriteFile(orphanPath, []byte("orphan"), 0o600); err != nil {
		t.Fatalf("写入孤儿 blob: %v", err)
	}
	clock.Advance(8 * 24 * time.Hour)
	oldTime := clock.Now().Add(-8 * 24 * time.Hour)
	if err := os.Chtimes(orphanPath, oldTime, oldTime); err != nil {
		t.Fatalf("Chtimes orphan: %v", err)
	}

	dryReport, err := service.Reconcile(ctx, ReconcileOptions{DryRun: true})
	if err != nil {
		t.Fatalf("Reconcile dry: %v", err)
	}
	if len(dryReport.OrphanBlobs) != 1 || len(dryReport.MissingBlobs) != 1 {
		t.Fatalf("dry report = %+v", dryReport)
	}
	if dryReport.DeletedBlobs != 0 || dryReport.DeletedRows != 0 {
		t.Fatalf("dry 报告不应删除: %+v", dryReport)
	}
	if _, statErr := os.Stat(orphanPath); statErr != nil {
		t.Fatalf("dry-run 删除了孤儿 blob: %v", statErr)
	}

	fixReport, err := service.Reconcile(ctx, ReconcileOptions{})
	if err != nil {
		t.Fatalf("Reconcile fix: %v", err)
	}
	if fixReport.DeletedBlobs != 1 || fixReport.DeletedRows != 1 {
		t.Fatalf("fix report = %+v", fixReport)
	}
	if _, statErr := os.Stat(orphanPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("孤儿 blob 未删除: %v", statErr)
	}
	if row := repo.get(ghost.ID); row == nil || row.DeletedAt == nil {
		t.Fatalf("幽灵行未自愈: %+v", row)
	}
}

// TestOpenChatAttachment 覆盖网盘 import 用的源附件读取（属主/过期/字节）。
func TestOpenChatAttachment(t *testing.T) {
	ctx := context.Background()
	repo := newFakeRepo()
	service, clock := newTestService(t, repo)

	attachment, _ := upload(t, service, "acc0000000001", "src.txt", []byte("source"))
	meta, reader, err := service.OpenChatAttachment(ctx, "acc0000000001", attachment.ID)
	if err != nil {
		t.Fatalf("OpenChatAttachment: %v", err)
	}
	content, readErr := io.ReadAll(reader)
	_ = reader.Close()
	if readErr != nil || !bytes.Equal(content, []byte("source")) {
		t.Fatalf("读出 = %q (err=%v)", content, readErr)
	}
	if meta.ID != attachment.ID {
		t.Fatalf("meta = %+v", meta)
	}

	if _, _, err := service.OpenChatAttachment(ctx, "acc0000000002", attachment.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("跨账号读取 err = %v, want ErrNotFound", err)
	}

	clock.Advance(2 * time.Hour)
	if _, _, err := service.OpenChatAttachment(ctx, "acc0000000001", attachment.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("过期读取 err = %v, want ErrNotFound", err)
	}
}

// TestPurgeAccount 覆盖账号注销附件字节清理（先标记行 → 删字节，S5 §4.3）。
func TestPurgeAccount(t *testing.T) {
	ctx := context.Background()
	repo := newFakeRepo()
	service, _ := newTestService(t, repo)

	ownA, _ := upload(t, service, "acc0000000001", "a.txt", []byte("aaa"))
	ownB, _ := upload(t, service, "acc0000000001", "b.txt", []byte("bb"))
	other, _ := upload(t, service, "acc0000000002", "c.txt", []byte("c"))

	result, err := service.PurgeAccount(ctx, "acc0000000001")
	if err != nil {
		t.Fatalf("PurgeAccount: %v", err)
	}
	if result.Attachments != 2 || result.RemovedBlobs != 2 {
		t.Fatalf("purge result = %+v", result)
	}
	for _, attachment := range []*Attachment{ownA, ownB} {
		if row := repo.get(attachment.ID); row == nil || row.DeletedAt == nil {
			t.Fatalf("注销后附件行未标记删除: %+v", row)
		}
		if _, statErr := os.Stat(filepath.Join(service.DataDir(), "files", attachment.ID)); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("注销后字节仍存在: %v", statErr)
		}
	}
	if row := repo.get(other.ID); row == nil || row.DeletedAt != nil {
		t.Fatalf("其它账号附件被误删: %+v", row)
	}
	if _, statErr := os.Stat(filepath.Join(service.DataDir(), "files", other.ID)); statErr != nil {
		t.Fatalf("其它账号字节被误删: %v", statErr)
	}
}

// bindAttachment 在写事务内绑定附件并返回消息附件视图。
func bindAttachment(
	t *testing.T, service *Service, repo *fakeRepo,
	owner, fileID, messageID, conversationID string, position int,
) *MessageAttachment {
	t.Helper()
	var bound *MessageAttachment
	err := repo.WithinTx(context.Background(), func(tx Tx) error {
		result, bindErr := service.BindChat(context.Background(), tx, owner, fileID, messageID, conversationID, position)
		if bindErr != nil {
			return bindErr
		}
		bound = result
		return nil
	})
	if err != nil {
		t.Fatalf("BindChat: %v", err)
	}
	return bound
}

// int64Ptr 返回 int64 指针。
func int64Ptr(value int64) *int64 { return &value }

// assertDirEmpty 断言目录不存在或为空。
func assertDirEmpty(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return
		}
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	if len(entries) != 0 {
		names := make([]string, 0, len(entries))
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		t.Fatalf("目录 %s 残留 %v", dir, names)
	}
}

// sweepBindRaceRepo 是 Repository 的测试包装：模拟 Sweep 的 ExpiredPending 返回过期批次之后、
// 对它逐条 MarkDeleted 之前，另一 goroutine 已通过 MarkAttached 把附件绑定成 permanent 的
// TOCTOU（先不真正并发，以 hook 保证确定性）。This is SERVER-02 regression.
type sweepBindRaceRepo struct {
	*fakeRepo
	arm bool
}

// ExpiredPending 先取正常过期批次，再在返回前把该批次绑定为 attached。
func (r *sweepBindRaceRepo) ExpiredPending(ctx context.Context, now int64, limit int) ([]*Attachment, error) {
	batch, err := r.fakeRepo.ExpiredPending(ctx, now, limit)
	if err == nil && r.arm && len(batch) > 0 {
		r.arm = false
		for _, attachment := range batch {
			if _, markErr := r.fakeRepo.MarkAttached(ctx, attachment.ID, now); markErr != nil {
				return nil, markErr
			}
		}
	}
	return batch, err
}

// TestSweepSkipsAttachmentBoundAfterExpiredSelection：Sweep 选中过期 pending 之后、标删事务
// 之前，附件已被消息绑定（pending→permanent）；Sweep 必须重新校验当前状态，不能删行 / 删 blob。
func TestSweepSkipsAttachmentBoundAfterExpiredSelection(t *testing.T) {
	base := newFakeRepo()
	repo := &sweepBindRaceRepo{fakeRepo: base}
	clock := &fakeClock{now: time.UnixMilli(testBaseMS).UTC()}
	service, err := NewService(Config{
		DataDir:      t.TempDir(),
		FileMaxBytes: 1024,
		QuotaBytes:   4096,
		PendingTTL:   time.Hour,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now:          clock.Now,
	}, repo)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	attachment, _ := upload(t, service, "acc0000000001", "race.txt", []byte("keep me"))
	blobPath := filepath.Join(service.DataDir(), "files", attachment.ID)
	clock.Advance(2 * time.Hour)
	repo.arm = true

	result, sweepErr := service.Sweep(context.Background())
	if sweepErr != nil {
		t.Fatalf("Sweep: %v", sweepErr)
	}
	row := base.get(attachment.ID)
	if row == nil || row.DeletedAt != nil {
		t.Fatalf("已绑定 permanent 的附件被 Sweep 误标删: %+v", row)
	}
	if row.Status != StatusAttached {
		t.Fatalf("附件状态应为 attached，实际 %s", row.Status)
	}
	if _, statErr := os.Stat(blobPath); statErr != nil {
		t.Fatalf("已绑定附件的 blob 被 Sweep 删除: %v", statErr)
	}
	if result.ExpiredAttachments != 0 {
		t.Fatalf("ExpiredAttachments = %d, want 0", result.ExpiredAttachments)
	}
	if usage, usageErr := service.Usage(context.Background(), "acc0000000001"); usageErr != nil || usage.UsedBytes != int64(len("keep me")) {
		t.Fatalf("已绑定附件应仍计入 usage（%d 字节），实际 %+v err=%v", len("keep me"), usage, usageErr)
	}
}
