// 本文件把 drive 包的持久化端口（drive.Repository / drive.Tx）实现为 SQLite 读写。
// 对应 SQL 见 internal/drive/repository.go 头部注释；SQL 只出现在 store 包（S1 §6.2）。
//
// 约定：
//   - 只读方法挂在 DriveRepo 上（自动提交），写方法挂在 WithinTx 回调给出的 driveTx 上；
//   - 未命中返回 (nil, nil) / 空切片（与 drive 端口约定一致：错误只代表基础设施故障）；
//   - 查询一律按 account_id 收窄；文件分页键 (created_at DESC, id DESC)，游标为排他锚；
//   - folder_id/parent_id 用 `IS ?` 表达（NULL 表示根）。
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"pod-server-go/internal/drive"
)

// 编译期断言：适配器必须实现 drive 的全部持久化端口。
var (
	_ drive.Repository = (*DriveRepo)(nil)
	_ drive.Tx         = (*driveTx)(nil)
)

// driveFileColumns 是 drive_files 表读取列（顺序与 scanDriveFile 一致）。
const driveFileColumns = `id, account_id, folder_id, name, mime, size, uploader, uploader_role,
	created_at, updated_at`

// driveFolderColumns 是 drive_folders 表读取列（顺序与 scanDriveFolder 一致）。
const driveFolderColumns = `id, account_id, name, parent_id, created_at`

// driveBatchSize 是 IN (...) 查询的分段大小（S2 §5：按 500 一段）。
const driveBatchSize = 500

// likeEscaper 转义 LIKE 模式里的通配符（ESCASE '\\' 与查询配套）。
var likeEscaper = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

// DriveRepo 是网盘的 store 适配器，持有主库连接池（并发安全）。
type DriveRepo struct {
	db *DB
}

// NewDriveRepo 在已迁移的 *DB 上构造网盘仓储实现。
func NewDriveRepo(db *DB) *DriveRepo { return &DriveRepo{db: db} }

// DB 返回底层连接句柄。
func (r *DriveRepo) DB() *DB { return r.db }

// Usage 返回账号网盘已用字节与文件数。
func (r *DriveRepo) Usage(ctx context.Context, accountID string) (drive.Usage, error) {
	return driveUsage(ctx, r.db, accountID)
}

// GetFolder 按 (account_id, id) 读取文件夹；未命中 (nil, nil)。
func (r *DriveRepo) GetFolder(ctx context.Context, accountID, folderID string) (*drive.Folder, error) {
	return loadDriveFolder(ctx, r.db, accountID, folderID)
}

// ListFolders 返回某层的全部文件夹（parentID=nil 表示根；created_at ASC, id ASC）。
func (r *DriveRepo) ListFolders(ctx context.Context, accountID string, parentID *string) ([]drive.Folder, error) {
	rows, err := r.db.queryContext(ctx, `SELECT `+driveFolderColumns+` FROM drive_folders
WHERE account_id = ? AND parent_id IS ?
ORDER BY created_at ASC, id ASC`, accountID, nullableString(parentID))
	if err != nil {
		return nil, fmt.Errorf("store: 列出账号 %q 文件夹: %w", accountID, err)
	}
	defer func() { _ = rows.Close() }()

	folders := make([]drive.Folder, 0, 8)
	for rows.Next() {
		folder, scanErr := scanDriveFolder(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("store: 读取账号 %q 文件夹: %w", accountID, scanErr)
		}
		folders = append(folders, folder)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: 遍历账号 %q 文件夹: %w", accountID, err)
	}
	return folders, nil
}

// FolderFileCounts 返回指定文件夹的直属文件数（批量；每 500 个文件夹一段）。
func (r *DriveRepo) FolderFileCounts(ctx context.Context, accountID string, folderIDs []string) (map[string]int64, error) {
	counts := make(map[string]int64, len(folderIDs))
	for start := 0; start < len(folderIDs); start += driveBatchSize {
		end := start + driveBatchSize
		if end > len(folderIDs) {
			end = len(folderIDs)
		}
		batch := folderIDs[start:end]
		args := make([]any, 0, len(batch)+1)
		args = append(args, accountID)
		for _, folderID := range batch {
			args = append(args, folderID)
		}
		rows, err := r.db.queryContext(ctx, `
SELECT folder_id, COUNT(*) FROM drive_files
WHERE account_id = ? AND folder_id IN (`+placeholders(len(batch))+`)
GROUP BY folder_id`, args...)
		if err != nil {
			return nil, fmt.Errorf("store: 统计文件夹文件数: %w", err)
		}
		for rows.Next() {
			var (
				folderID string
				count    int64
			)
			if err := rows.Scan(&folderID, &count); err != nil {
				_ = rows.Close()
				return nil, fmt.Errorf("store: 读取文件夹文件数: %w", err)
			}
			counts[folderID] = count
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("store: 遍历文件夹文件数: %w", err)
		}
		_ = rows.Close()
	}
	return counts, nil
}

// ListFiles 返回一页文件（created_at DESC, id DESC）；Query 非空时全盘按名搜索（忽略 FolderID）。
//
// after 是上一页最后一条的 (created_at, id)，排他续页；Limit 由调用方传「本页条数+1」探测下一页。
func (r *DriveRepo) ListFiles(ctx context.Context, query drive.ListQuery, after *drive.Cursor) ([]drive.File, error) {
	limit := query.Limit
	if limit <= 0 {
		limit = drive.DefaultListLimit
	}
	var (
		where strings.Builder
		args  []any
	)
	where.WriteString(`SELECT ` + driveFileColumns + ` FROM drive_files WHERE account_id = ?`)
	args = append(args, query.AccountID)

	search := strings.TrimSpace(query.Query)
	if search != "" {
		where.WriteString(` AND name LIKE ? ESCAPE '\'`)
		args = append(args, "%"+likeEscaper.Replace(search)+"%")
	} else {
		where.WriteString(` AND folder_id IS ?`)
		args = append(args, nullableString(query.FolderID))
	}
	if after != nil {
		where.WriteString(` AND (created_at < ? OR (created_at = ? AND id < ?))`)
		args = append(args, after.CreatedAt, after.CreatedAt, after.ID)
	}
	where.WriteString(` ORDER BY created_at DESC, id DESC LIMIT ?`)
	args = append(args, limit)

	rows, err := r.db.queryContext(ctx, where.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("store: 查询账号 %q 网盘文件: %w", query.AccountID, err)
	}
	return scanDriveFileRows(rows)
}

// GetFile 按 (account_id, id) 读取网盘文件；未命中 (nil, nil)。
func (r *DriveRepo) GetFile(ctx context.Context, accountID, fileID string) (*drive.File, error) {
	return loadDriveFile(ctx, r.db, accountID, fileID)
}

// GetFileByID 只按 id 读取（分享下载授权用；账号归属由调用方校验）。
func (r *DriveRepo) GetFileByID(ctx context.Context, fileID string) (*drive.File, error) {
	row := r.db.queryRowContext(ctx, `SELECT `+driveFileColumns+` FROM drive_files WHERE id = ?`, fileID)
	file, err := scanDriveFile(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("store: 查询网盘文件 %q: %w", fileID, err)
	}
	return &file, nil
}

// AccountFiles 返回账号全部文件行（账号注销字节清理用；created_at DESC, id DESC）。
func (r *DriveRepo) AccountFiles(ctx context.Context, accountID string) ([]drive.File, error) {
	rows, err := r.db.queryContext(ctx, `SELECT `+driveFileColumns+` FROM drive_files
WHERE account_id = ? ORDER BY created_at DESC, id DESC`, accountID)
	if err != nil {
		return nil, fmt.Errorf("store: 列出账号 %q 网盘文件: %w", accountID, err)
	}
	return scanDriveFileRows(rows)
}

// SharedConversationMember 判断 accountID 是否是「引用该网盘文件的某条消息所在会话」的当前成员。
func (r *DriveRepo) SharedConversationMember(ctx context.Context, fileID, accountID string) (bool, error) {
	var found int
	err := r.db.queryRowContext(ctx, `
SELECT 1 FROM message_attachments ma
JOIN conversation_members cm
  ON cm.conversation_id = ma.conversation_id
 AND cm.member_kind = 'account' AND cm.member_id = ?
 AND cm.left_at IS NULL
WHERE ma.kind = 'drive' AND ma.file_id = ?
LIMIT 1`, accountID, fileID).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("store: 校验网盘文件 %q 的会话成员资格: %w", fileID, err)
	}
	return true, nil
}

// WithinTx 在 BEGIN IMMEDIATE 写事务内执行 fn（事务内只做 DB 操作，S2 §3.3）。
func (r *DriveRepo) WithinTx(ctx context.Context, fn func(tx drive.Tx) error) error {
	return r.db.WithinTx(ctx, func(tx *Tx) error { return fn(&driveTx{tx: tx}) })
}

// driveTx 是 drive.Tx 的事务内实现（同一笔 store.Tx）。
type driveTx struct {
	tx *Tx
}

// GetFolder 在事务内读取文件夹（未命中 (nil, nil)）。
func (t *driveTx) GetFolder(ctx context.Context, accountID, folderID string) (*drive.Folder, error) {
	return loadDriveFolder(ctx, t.tx, accountID, folderID)
}

// GetFile 在事务内读取文件（未命中 (nil, nil)）。
func (t *driveTx) GetFile(ctx context.Context, accountID, fileID string) (*drive.File, error) {
	return loadDriveFile(ctx, t.tx, accountID, fileID)
}

// InsertFile 插入网盘文件行。
func (t *driveTx) InsertFile(ctx context.Context, file *drive.File) error {
	if file == nil {
		return errors.New("store: InsertFile: file 不能为 nil")
	}
	if _, err := t.tx.execContext(ctx, `
INSERT INTO drive_files (id, account_id, folder_id, name, mime, size, uploader, uploader_role,
                         created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		file.ID, file.AccountID, nullableString(file.FolderID), file.Name, file.MIME, file.Size,
		file.Uploader, file.UploaderRole, file.CreatedAt, file.UpdatedAt); err != nil {
		return fmt.Errorf("store: 写入网盘文件 %q: %w", file.ID, err)
	}
	return nil
}

// UpdateFile 按 patch 只更新显式字段；updatedAt 同时写入 updated_at。
func (t *driveTx) UpdateFile(ctx context.Context, accountID, fileID string, patch drive.FilePatch, updatedAt int64) error {
	sets := make([]string, 0, 3)
	args := make([]any, 0, 5)
	if patch.Name != nil {
		sets = append(sets, "name = ?")
		args = append(args, *patch.Name)
	}
	if patch.FolderIDSet {
		sets = append(sets, "folder_id = ?")
		args = append(args, nullableString(patch.FolderID))
	}
	if len(sets) == 0 {
		return nil
	}
	sets = append(sets, "updated_at = ?")
	args = append(args, updatedAt, accountID, fileID)
	if _, err := t.tx.execContext(ctx,
		`UPDATE drive_files SET `+strings.Join(sets, ", ")+` WHERE account_id = ? AND id = ?`, args...); err != nil {
		return fmt.Errorf("store: 更新网盘文件 %q: %w", fileID, err)
	}
	return nil
}

// DeleteFile 删除文件行；返回是否删到了行。
func (t *driveTx) DeleteFile(ctx context.Context, accountID, fileID string) (bool, error) {
	return execDelete(t.tx, ctx, `DELETE FROM drive_files WHERE account_id = ? AND id = ?`, accountID, fileID)
}

// InsertFolder 插入文件夹行。
func (t *driveTx) InsertFolder(ctx context.Context, folder *drive.Folder) error {
	if folder == nil {
		return errors.New("store: InsertFolder: folder 不能为 nil")
	}
	if _, err := t.tx.execContext(ctx, `
INSERT INTO drive_folders (id, account_id, name, parent_id, created_at)
VALUES (?, ?, ?, ?, ?)`,
		folder.ID, folder.AccountID, folder.Name, nullableString(folder.ParentID), folder.CreatedAt); err != nil {
		return fmt.Errorf("store: 写入文件夹 %q: %w", folder.ID, err)
	}
	return nil
}

// UpdateFolder 按 patch 只更新显式字段。
func (t *driveTx) UpdateFolder(ctx context.Context, accountID, folderID string, patch drive.FolderPatch) error {
	sets := make([]string, 0, 2)
	args := make([]any, 0, 4)
	if patch.Name != nil {
		sets = append(sets, "name = ?")
		args = append(args, *patch.Name)
	}
	if patch.ParentIDSet {
		sets = append(sets, "parent_id = ?")
		args = append(args, nullableString(patch.ParentID))
	}
	if len(sets) == 0 {
		return nil
	}
	args = append(args, accountID, folderID)
	if _, err := t.tx.execContext(ctx,
		`UPDATE drive_folders SET `+strings.Join(sets, ", ")+` WHERE account_id = ? AND id = ?`, args...); err != nil {
		return fmt.Errorf("store: 更新文件夹 %q: %w", folderID, err)
	}
	return nil
}

// DeleteFolder 删除文件夹行；返回是否删到了行。
func (t *driveTx) DeleteFolder(ctx context.Context, accountID, folderID string) (bool, error) {
	return execDelete(t.tx, ctx, `DELETE FROM drive_folders WHERE account_id = ? AND id = ?`, accountID, folderID)
}

// UsedBytes 在事务内读取账号已用字节（配额复查）。
func (t *driveTx) UsedBytes(ctx context.Context, accountID string) (int64, error) {
	var used int64
	if err := t.tx.queryRowContext(ctx,
		`SELECT COALESCE(SUM(size), 0) FROM drive_files WHERE account_id = ?`, accountID).Scan(&used); err != nil {
		return 0, fmt.Errorf("store: 统计账号 %q 网盘用量: %w", accountID, err)
	}
	return used, nil
}

// MoveFolderFilesToRoot 把文件夹直属文件移到根，返回移动行数（mode=move）。
func (t *driveTx) MoveFolderFilesToRoot(ctx context.Context, accountID, folderID string) (int64, error) {
	res, err := t.tx.execContext(ctx,
		`UPDATE drive_files SET folder_id = NULL WHERE account_id = ? AND folder_id = ?`, accountID, folderID)
	return rowsAffected(res, err, "移根文件夹直属文件")
}

// ReparentChildFolders 把直接子文件夹挂到 newParentID（nil=根），返回行数。
func (t *driveTx) ReparentChildFolders(ctx context.Context, accountID, folderID string, newParentID *string) (int64, error) {
	res, err := t.tx.execContext(ctx,
		`UPDATE drive_folders SET parent_id = ? WHERE account_id = ? AND parent_id = ?`,
		nullableString(newParentID), accountID, folderID)
	return rowsAffected(res, err, "重挂子文件夹")
}

// SubtreeFolderIDs 返回以 rootID 为根的子树文件夹 id（含自身）。
func (t *driveTx) SubtreeFolderIDs(ctx context.Context, accountID, rootID string) ([]string, error) {
	rows, err := t.tx.queryContext(ctx, `
WITH RECURSIVE sub(id) AS (
  SELECT id FROM drive_folders WHERE account_id = ? AND id = ?
  UNION
  SELECT child.id FROM drive_folders child JOIN sub ON child.parent_id = sub.id
   WHERE child.account_id = ?
)
SELECT id FROM sub ORDER BY id`, accountID, rootID, accountID)
	if err != nil {
		return nil, fmt.Errorf("store: 查询文件夹子树: %w", err)
	}
	defer func() { _ = rows.Close() }()

	ids := make([]string, 0, 8)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("store: 读取文件夹子树: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: 遍历文件夹子树: %w", err)
	}
	return ids, nil
}

// SubtreeFiles 返回子树内全部文件行（mode=purge）。
func (t *driveTx) SubtreeFiles(ctx context.Context, accountID, rootID string) ([]drive.File, error) {
	rows, err := t.tx.queryContext(ctx, `
WITH RECURSIVE sub(id) AS (
  SELECT id FROM drive_folders WHERE account_id = ? AND id = ?
  UNION
  SELECT child.id FROM drive_folders child JOIN sub ON child.parent_id = sub.id
   WHERE child.account_id = ?
)
SELECT `+driveFileColumns+` FROM drive_files
WHERE account_id = ? AND folder_id IN (SELECT id FROM sub)
ORDER BY created_at DESC, id DESC`, accountID, rootID, accountID, accountID)
	if err != nil {
		return nil, fmt.Errorf("store: 查询子树文件: %w", err)
	}
	return scanDriveFileRows(rows)
}

// DeleteFilesByIDs 批量删除文件行（按 500 一段 IN），返回删除行数。
func (t *driveTx) DeleteFilesByIDs(ctx context.Context, accountID string, fileIDs []string) (int64, error) {
	var total int64
	for start := 0; start < len(fileIDs); start += driveBatchSize {
		end := start + driveBatchSize
		if end > len(fileIDs) {
			end = len(fileIDs)
		}
		batch := fileIDs[start:end]
		args := make([]any, 0, len(batch)+1)
		args = append(args, accountID)
		for _, fileID := range batch {
			args = append(args, fileID)
		}
		res, err := t.tx.execContext(ctx,
			`DELETE FROM drive_files WHERE account_id = ? AND id IN (`+placeholders(len(batch))+`)`, args...)
		affected, err := rowsAffected(res, err, "批量删除网盘文件")
		if err != nil {
			return total, err
		}
		total += affected
	}
	return total, nil
}

// DeleteFoldersByIDs 批量删除文件夹行（mode=purge）：按子树深度自底向上删（parent_id 是
// ON DELETE RESTRICT，先删父行会触发外键失败）。
func (t *driveTx) DeleteFoldersByIDs(ctx context.Context, accountID string, folderIDs []string) (int64, error) {
	if len(folderIDs) == 0 {
		return 0, nil
	}
	depths, err := t.folderDepths(ctx, accountID, folderIDs)
	if err != nil {
		return 0, err
	}
	// 深度降序：先删最深，父文件夹自然只剩根级。
	sorted := make([]string, 0, len(folderIDs))
	for _, folderID := range folderIDs {
		sorted = append(sorted, folderID)
	}
	sortByDepthDesc(sorted, depths)

	var total int64
	for start := 0; start < len(sorted); start += driveBatchSize {
		end := start + driveBatchSize
		if end > len(sorted) {
			end = len(sorted)
		}
		batch := sorted[start:end]
		args := make([]any, 0, len(batch)+1)
		args = append(args, accountID)
		for _, folderID := range batch {
			args = append(args, folderID)
		}
		res, err := t.tx.execContext(ctx,
			`DELETE FROM drive_folders WHERE account_id = ? AND id IN (`+placeholders(len(batch))+`)`, args...)
		affected, err := rowsAffected(res, err, "批量删除文件夹")
		if err != nil {
			return total, err
		}
		total += affected
	}
	return total, nil
}

// folderDepths 计算给定文件夹集合的父链深度（只沿本账号内的父链走，环/脏数据按上限截断）。
func (t *driveTx) folderDepths(ctx context.Context, accountID string, folderIDs []string) (map[string]int, error) {
	parents := make(map[string]string, len(folderIDs))
	for start := 0; start < len(folderIDs); start += driveBatchSize {
		end := start + driveBatchSize
		if end > len(folderIDs) {
			end = len(folderIDs)
		}
		batch := folderIDs[start:end]
		args := make([]any, 0, len(batch)+1)
		args = append(args, accountID)
		for _, folderID := range batch {
			args = append(args, folderID)
		}
		rows, err := t.tx.queryContext(ctx,
			`SELECT id, parent_id FROM drive_folders WHERE account_id = ? AND id IN (`+placeholders(len(batch))+`)`, args...)
		if err != nil {
			return nil, fmt.Errorf("store: 读取文件夹父链: %w", err)
		}
		for rows.Next() {
			var (
				id       string
				parentID sql.NullString
			)
			if err := rows.Scan(&id, &parentID); err != nil {
				_ = rows.Close()
				return nil, fmt.Errorf("store: 读取文件夹父链: %w", err)
			}
			if parentID.Valid {
				parents[id] = parentID.String
			}
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("store: 遍历文件夹父链: %w", err)
		}
		_ = rows.Close()
	}

	const maxFolderChain = 10000
	depths := make(map[string]int, len(folderIDs))
	for _, folderID := range folderIDs {
		depth := 0
		current := folderID
		for steps := 0; steps < maxFolderChain; steps++ {
			parent, ok := parents[current]
			if !ok {
				break
			}
			depth++
			current = parent
		}
		depths[folderID] = depth
	}
	return depths, nil
}

// InsertMessageAttachment 写「消息 → 网盘文件」分享引用行（与消息落库同一事务）。
func (t *driveTx) InsertMessageAttachment(ctx context.Context, kind, fileID, messageID, conversationID string, position int) error {
	if _, err := t.tx.execContext(ctx, `
INSERT INTO message_attachments (kind, file_id, message_id, conversation_id, position)
VALUES (?, ?, ?, ?, ?)`, kind, fileID, messageID, conversationID, position); err != nil {
		return fmt.Errorf("store: 写入网盘分享引用（file=%q, message=%q）: %w", fileID, messageID, err)
	}
	return nil
}

// sortByDepthDesc 按深度降序排序（稳定排序；同深度保持输入顺序）。
func sortByDepthDesc(folderIDs []string, depths map[string]int) {
	for index := 1; index < len(folderIDs); index++ {
		current := folderIDs[index]
		position := index - 1
		for position >= 0 && depths[folderIDs[position]] < depths[current] {
			folderIDs[position+1] = folderIDs[position]
			position--
		}
		folderIDs[position+1] = current
	}
}

// loadDriveFolder 按 (account_id, id) 读取文件夹；未命中 (nil, nil)。
func loadDriveFolder(ctx context.Context, q Querier, accountID, folderID string) (*drive.Folder, error) {
	row := q.queryRowContext(ctx,
		`SELECT `+driveFolderColumns+` FROM drive_folders WHERE account_id = ? AND id = ?`, accountID, folderID)
	folder, err := scanDriveFolder(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("store: 查询文件夹 %q: %w", folderID, err)
	}
	return &folder, nil
}

// loadDriveFile 按 (account_id, id) 读取文件；未命中 (nil, nil)。
func loadDriveFile(ctx context.Context, q Querier, accountID, fileID string) (*drive.File, error) {
	row := q.queryRowContext(ctx,
		`SELECT `+driveFileColumns+` FROM drive_files WHERE account_id = ? AND id = ?`, accountID, fileID)
	file, err := scanDriveFile(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("store: 查询网盘文件 %q: %w", fileID, err)
	}
	return &file, nil
}

// driveUsage 读取账号网盘用量。
func driveUsage(ctx context.Context, q Querier, accountID string) (drive.Usage, error) {
	var usage drive.Usage
	err := q.queryRowContext(ctx,
		`SELECT COALESCE(SUM(size), 0), COUNT(*) FROM drive_files WHERE account_id = ?`, accountID).
		Scan(&usage.UsedBytes, &usage.FileCount)
	if err != nil {
		return drive.Usage{}, fmt.Errorf("store: 统计账号 %q 网盘用量: %w", accountID, err)
	}
	return usage, nil
}

// scanDriveFile 读取一行 drive_files 并映射为域视图。
func scanDriveFile(scanner rowScanner) (drive.File, error) {
	var (
		file     drive.File
		folderID sql.NullString
	)
	if err := scanner.Scan(&file.ID, &file.AccountID, &folderID, &file.Name, &file.MIME, &file.Size,
		&file.Uploader, &file.UploaderRole, &file.CreatedAt, &file.UpdatedAt); err != nil {
		return drive.File{}, err
	}
	file.FolderID = nullStringPtr(folderID)
	return file, nil
}

// scanDriveFileRows 遍历 rows 并读完（调用方负责 rows.Close）。
func scanDriveFileRows(rows *sql.Rows) ([]drive.File, error) {
	defer func() { _ = rows.Close() }()
	files := make([]drive.File, 0, 8)
	for rows.Next() {
		file, err := scanDriveFile(rows)
		if err != nil {
			return nil, fmt.Errorf("store: 读取网盘文件行: %w", err)
		}
		files = append(files, file)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: 遍历网盘文件行: %w", err)
	}
	return files, nil
}

// scanDriveFolder 读取一行 drive_folders 并映射为域视图。
func scanDriveFolder(scanner rowScanner) (drive.Folder, error) {
	var (
		folder   drive.Folder
		parentID sql.NullString
	)
	if err := scanner.Scan(&folder.ID, &folder.AccountID, &folder.Name, &parentID, &folder.CreatedAt); err != nil {
		return drive.Folder{}, err
	}
	folder.ParentID = nullStringPtr(parentID)
	return folder, nil
}

// execDelete 执行 DELETE 并返回是否删到行。
func execDelete(q Querier, ctx context.Context, query string, args ...any) (bool, error) {
	res, err := q.execContext(ctx, query, args...)
	affected, err := rowsAffected(res, err, "删除行")
	return affected > 0, err
}

// rowsAffected 把 Exec 结果与错误转成受影响行数（错误统一包装）。
func rowsAffected(res sql.Result, err error, operation string) (int64, error) {
	if err != nil {
		return 0, fmt.Errorf("store: %s: %w", operation, err)
	}
	affected, affectedErr := res.RowsAffected()
	if affectedErr != nil {
		return 0, fmt.Errorf("store: %s（读取行数）: %w", operation, affectedErr)
	}
	return affected, nil
}

// nullableString 把 *string 转为可传给 SQL 的 any（nil → NULL）。
func nullableString(value *string) any {
	if value == nil {
		return nil
	}
	return *value
}
