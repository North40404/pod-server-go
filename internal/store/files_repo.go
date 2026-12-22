// 本文件把 files 包的持久化端口（files.Repository / files.Tx）实现为 SQLite 读写。
// 对应 SQL 见 internal/files/repository.go 头部注释；SQL 只出现在 store 包（S1 §6.2）。
//
// 约定：
//   - 只读方法挂在 FilesRepo 上（自动提交），写方法挂在 WithinTx 回调给出的 filesTx 上；
//   - 未命中返回 (nil, nil)（与 files 端口约定一致：错误只代表基础设施故障）；
//   - 时间一律由调用方生成（UTC 毫秒），库端不取 now()；
//   - storage_area 与附件状态映射：buffer ↔ pending，permanent ↔ attached（S2 §4.4）。
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"pod-server-go/internal/files"
)

// 编译期断言：适配器必须实现 files 的全部持久化端口。
var (
	_ files.Repository = (*FilesRepo)(nil)
	_ files.Tx         = (*filesTx)(nil)
)

// filesColumns 是 files 表读取列（顺序与 scanFilesAttachment 一致）。
const filesColumns = `id, owner_account_id, name, size, mime, duration_ms, storage_area,
	created_at, expires_at, deleted_at, upload_id, upload_fingerprint`

// FilesRepo 是聊天附件的 store 适配器，持有主库连接池（并发安全）。
type FilesRepo struct {
	db *DB
}

// NewFilesRepo 在已迁移的 *DB 上构造聊天附件仓储实现。
func NewFilesRepo(db *DB) *FilesRepo { return &FilesRepo{db: db} }

// DB 返回底层连接句柄（装配层其它适配器复用同一连接池）。
func (r *FilesRepo) DB() *DB { return r.db }

// LoadAttachment 按主键读取附件行（含已逻辑删除行，由 Service 判定不可见）。
func (r *FilesRepo) LoadAttachment(ctx context.Context, fileID string) (*files.Attachment, error) {
	return loadFilesAttachment(ctx, r.db, fileID)
}

// LookupUpload 按 (owner_account_id, upload_id) 查找附件行（含已删/过期/已绑定行）。
func (r *FilesRepo) LookupUpload(ctx context.Context, ownerAccountID, uploadID string) (*files.Attachment, error) {
	return lookupFilesUpload(ctx, r.db, ownerAccountID, uploadID)
}

// Usage 返回账号 pending+attached 的字节数与文件数（deleted_at IS NULL）。
func (r *FilesRepo) Usage(ctx context.Context, accountID string) (files.Usage, error) {
	return filesUsage(ctx, r.db, accountID)
}

// CleanupStats 用单语句快照返回 cleanup preview 的三桶计数/字节与全部存活 usage。
// 三桶只算 eligible（owner + storage_area=permanent + deleted_at IS NULL）；usage 子查询包含 pending。
func (r *FilesRepo) CleanupStats(ctx context.Context, accountID string, cutoffAt int64) (files.CleanupStats, error) {
	var stats files.CleanupStats
	err := r.db.queryRowContext(ctx, `
SELECT
  COALESCE(SUM(CASE WHEN created_at < ? THEN 1 ELSE 0 END), 0),
  COALESCE(SUM(CASE WHEN created_at < ? THEN size ELSE 0 END), 0),
  COALESCE(SUM(CASE WHEN created_at >= ? THEN 1 ELSE 0 END), 0),
  COALESCE(SUM(CASE WHEN created_at >= ? THEN size ELSE 0 END), 0),
  (SELECT COALESCE(SUM(size), 0) FROM files WHERE owner_account_id = ? AND deleted_at IS NULL),
  (SELECT COUNT(*) FROM files WHERE owner_account_id = ? AND deleted_at IS NULL)
FROM files
WHERE owner_account_id = ? AND storage_area = 'permanent' AND deleted_at IS NULL`,
		cutoffAt, cutoffAt, cutoffAt, cutoffAt, accountID, accountID, accountID).Scan(
		&stats.OlderFileCount, &stats.OlderBytes, &stats.WithinFileCount, &stats.WithinBytes,
		&stats.UsageUsedBytes, &stats.UsageFileCount)
	if err != nil {
		return files.CleanupStats{}, fmt.Errorf("store: 统计附件清理预览: %w", err)
	}
	return stats, nil
}

// ReferencedConversationMember 判断 accountID 是否是「引用该附件的某条消息所在会话」的当前成员。
func (r *FilesRepo) ReferencedConversationMember(ctx context.Context, fileID, accountID string) (bool, error) {
	var found int
	err := r.db.queryRowContext(ctx, `
SELECT 1 FROM message_attachments ma
JOIN conversation_members cm
  ON cm.conversation_id = ma.conversation_id
 AND cm.member_kind = 'account' AND cm.member_id = ?
 AND cm.left_at IS NULL
WHERE ma.kind = 'chat' AND ma.file_id = ?
LIMIT 1`, accountID, fileID).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("store: 校验附件 %q 的会话成员资格: %w", fileID, err)
	}
	return true, nil
}

// ExpiredPending 返回 expires_at < now 的 pending 附件（按 expires_at 升序，最多 limit 条）。
func (r *FilesRepo) ExpiredPending(ctx context.Context, now int64, limit int) ([]*files.Attachment, error) {
	if limit <= 0 {
		limit = files.DefaultSweepBatch
	}
	rows, err := r.db.queryContext(ctx, `SELECT `+filesColumns+` FROM files
WHERE storage_area = 'buffer' AND deleted_at IS NULL
  AND expires_at IS NOT NULL AND expires_at < ?
ORDER BY expires_at LIMIT ?`, now, limit)
	if err != nil {
		return nil, fmt.Errorf("store: 查询过期 pending 附件: %w", err)
	}
	return scanFilesAttachmentRows(rows)
}

// LiveAttachments 按 id 升序分页返回存活附件行（对账用；afterID 为上一页最后一条 id）。
func (r *FilesRepo) LiveAttachments(ctx context.Context, afterID string, limit int) ([]*files.Attachment, error) {
	if limit <= 0 {
		limit = files.DefaultSweepBatch
	}
	rows, err := r.db.queryContext(ctx, `SELECT `+filesColumns+` FROM files
WHERE deleted_at IS NULL AND id > ?
ORDER BY id LIMIT ?`, afterID, limit)
	if err != nil {
		return nil, fmt.Errorf("store: 查询存活附件: %w", err)
	}
	return scanFilesAttachmentRows(rows)
}

// WithinTx 在 BEGIN IMMEDIATE 写事务内执行 fn（事务内只做 DB 操作，S2 §3.3）。
func (r *FilesRepo) WithinTx(ctx context.Context, fn func(tx files.Tx) error) error {
	return r.db.WithinTx(ctx, func(tx *Tx) error { return fn(&filesTx{tx: tx}) })
}

// filesTx 是 files.Tx 的事务内实现（同一笔 store.Tx）。
type filesTx struct {
	tx *Tx
}

// GetAttachment 在事务内按主键读取附件行（未命中 (nil, nil)）。
func (t *filesTx) GetAttachment(ctx context.Context, fileID string) (*files.Attachment, error) {
	return loadFilesAttachment(ctx, t.tx, fileID)
}

// LookupUpload 在事务内按 (owner_account_id, upload_id) 查找附件行。
func (t *filesTx) LookupUpload(ctx context.Context, ownerAccountID, uploadID string) (*files.Attachment, error) {
	return lookupFilesUpload(ctx, t.tx, ownerAccountID, uploadID)
}

// AccountUsage 在事务内读取账号用量（配额复检）。
func (t *filesTx) AccountUsage(ctx context.Context, accountID string) (files.Usage, error) {
	return filesUsage(ctx, t.tx, accountID)
}

// ListCleanupCandidates 在 cleanup 事务内按当前 cutoffAt/scope 选出 eligible 行。
// 只按 owner_account_id + storage_area=permanent + deleted_at IS NULL + created_at 筛选，不 JOIN 引用表。
func (t *filesTx) ListCleanupCandidates(ctx context.Context, ownerAccountID, scope string, cutoffAt int64) ([]*files.Attachment, error) {
	query := `SELECT ` + filesColumns + ` FROM files
WHERE owner_account_id = ? AND storage_area = 'permanent' AND deleted_at IS NULL`
	args := []any{ownerAccountID}
	switch scope {
	case files.CleanupScopeOlderThan7d:
		query += ` AND created_at < ?`
		args = append(args, cutoffAt)
	case files.CleanupScopeWithin7d:
		query += ` AND created_at >= ?`
		args = append(args, cutoffAt)
	case files.CleanupScopeAll:
	default:
		return nil, fmt.Errorf("store: 未知附件清理 scope %q", scope)
	}
	query += ` ORDER BY created_at ASC, id ASC`
	rows, err := t.tx.queryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("store: 查询待清理附件: %w", err)
	}
	return scanFilesAttachmentRows(rows)
}

// InsertAttachment 插入 pending 附件行（storage_area='buffer'、ref_count=0）。
func (t *filesTx) InsertAttachment(ctx context.Context, attachment *files.Attachment) error {
	if attachment == nil {
		return errors.New("store: InsertAttachment: attachment 不能为 nil")
	}
	var durationMS any
	if attachment.DurationMS != nil {
		durationMS = *attachment.DurationMS
	}
	var expiresAt any
	if attachment.ExpiresAt != nil {
		expiresAt = *attachment.ExpiresAt
	}
	var uploadID, uploadFingerprint any
	if attachment.UploadID != "" {
		uploadID = attachment.UploadID
		uploadFingerprint = attachment.UploadFingerprint
	}
	if _, err := t.tx.execContext(ctx, `
INSERT INTO files (id, owner_account_id, name, size, mime, duration_ms, storage_area,
                   ref_count, created_at, expires_at, upload_id, upload_fingerprint)
VALUES (?, ?, ?, ?, ?, ?, 'buffer', 0, ?, ?, ?, ?)`,
		attachment.ID, attachment.OwnerAccountID, attachment.Name, attachment.Size,
		attachment.MIME, durationMS, attachment.CreatedAt, expiresAt, uploadID, uploadFingerprint); err != nil {
		return fmt.Errorf("store: 写入附件 %q: %w", attachment.ID, err)
	}
	return nil
}

// MarkAttached 把 pending 附件一次性转为 attached（expires_at=NULL、ref_count+1）。
// 返回 false 表示行已不是 pending（并发绑定/已删除）。
func (t *filesTx) MarkAttached(ctx context.Context, fileID string, now int64) (bool, error) {
	res, err := t.tx.execContext(ctx, `
UPDATE files SET storage_area = 'permanent', expires_at = NULL, ref_count = ref_count + 1
WHERE id = ? AND storage_area = 'buffer' AND deleted_at IS NULL`, fileID)
	if err != nil {
		return false, fmt.Errorf("store: 绑定附件 %q: %w", fileID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("store: 读取附件 %q 绑定行数: %w", fileID, err)
	}
	return affected > 0, nil
}

// MarkDeleted 标记删除（deleted_at=now，可重入）；行不存在视为无操作。
func (t *filesTx) MarkDeleted(ctx context.Context, fileID string, now int64) error {
	if _, err := t.tx.execContext(ctx,
		`UPDATE files SET deleted_at = ? WHERE id = ? AND deleted_at IS NULL`, now, fileID); err != nil {
		return fmt.Errorf("store: 标记删除附件 %q: %w", fileID, err)
	}
	return nil
}

// InsertMessageAttachment 写「消息 → 聊天附件」引用行（与消息落库同一事务）。
func (t *filesTx) InsertMessageAttachment(ctx context.Context, kind, fileID, messageID, conversationID string, position int) error {
	if _, err := t.tx.execContext(ctx, `
INSERT INTO message_attachments (kind, file_id, message_id, conversation_id, position)
VALUES (?, ?, ?, ?, ?)`, kind, fileID, messageID, conversationID, position); err != nil {
		return fmt.Errorf("store: 写入消息附件引用（file=%q, message=%q）: %w", fileID, messageID, err)
	}
	return nil
}

// loadFilesAttachment 按主键读取一行附件；未命中返回 (nil, nil)。
func loadFilesAttachment(ctx context.Context, q Querier, fileID string) (*files.Attachment, error) {
	row := q.queryRowContext(ctx, `SELECT `+filesColumns+` FROM files WHERE id = ?`, fileID)
	attachment, err := scanFilesAttachment(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("store: 查询附件 %q: %w", fileID, err)
	}
	return &attachment, nil
}

// lookupFilesUpload 按 (owner_account_id, upload_id) 查找附件行；未命中返回 (nil, nil)。
func lookupFilesUpload(ctx context.Context, q Querier, ownerAccountID, uploadID string) (*files.Attachment, error) {
	if uploadID == "" {
		return nil, nil
	}
	row := q.queryRowContext(ctx, `SELECT `+filesColumns+` FROM files WHERE owner_account_id = ? AND upload_id = ?`, ownerAccountID, uploadID)
	attachment, err := scanFilesAttachment(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("store: 按 upload_id 查询附件: %w", err)
	}
	return &attachment, nil
}

// filesUsage 读取账号附件用量（deleted_at IS NULL）。
func filesUsage(ctx context.Context, q Querier, accountID string) (files.Usage, error) {
	var usage files.Usage
	err := q.queryRowContext(ctx, `
SELECT COALESCE(SUM(size), 0), COUNT(*) FROM files
WHERE owner_account_id = ? AND deleted_at IS NULL`, accountID).Scan(&usage.UsedBytes, &usage.FileCount)
	if err != nil {
		return files.Usage{}, fmt.Errorf("store: 统计账号 %q 附件用量: %w", accountID, err)
	}
	return usage, nil
}

// scanFilesAttachment 读取一行 files 表并映射为域视图（buffer → pending）。
func scanFilesAttachment(scanner rowScanner) (files.Attachment, error) {
	var (
		attachment                  files.Attachment
		durationMS                  sql.NullInt64
		storageArea                 string
		expiresAt, deletedAt        sql.NullInt64
		uploadID, uploadFingerprint sql.NullString
	)
	if err := scanner.Scan(&attachment.ID, &attachment.OwnerAccountID, &attachment.Name, &attachment.Size,
		&attachment.MIME, &durationMS, &storageArea, &attachment.CreatedAt, &expiresAt, &deletedAt,
		&uploadID, &uploadFingerprint); err != nil {
		return files.Attachment{}, err
	}
	attachment.DurationMS = nullInt64Ptr(durationMS)
	attachment.ExpiresAt = nullInt64Ptr(expiresAt)
	attachment.DeletedAt = nullInt64Ptr(deletedAt)
	attachment.UploadID = uploadID.String
	attachment.UploadFingerprint = uploadFingerprint.String
	if storageArea == "permanent" {
		attachment.Status = files.StatusAttached
	} else {
		attachment.Status = files.StatusPending
	}
	return attachment, nil
}

// scanFilesAttachmentRows 遍历 rows 并读完（调用方负责 rows.Close）。
func scanFilesAttachmentRows(rows *sql.Rows) ([]*files.Attachment, error) {
	defer func() { _ = rows.Close() }()
	attachments := make([]*files.Attachment, 0, 8)
	for rows.Next() {
		attachment, err := scanFilesAttachment(rows)
		if err != nil {
			return nil, fmt.Errorf("store: 读取附件行: %w", err)
		}
		copied := attachment
		attachments = append(attachments, &copied)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: 遍历附件行: %w", err)
	}
	return attachments, nil
}
