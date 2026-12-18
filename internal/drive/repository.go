// 本文件是 drive 包的持久化端口（S1 §6.1/§7：domain 定义 repository 接口，store 实现）。
//
// 约定（与 internal/store 的自由函数风格对齐）：
//   - 只读方法挂在 Repository 上（自动提交）；写方法挂在 WithinTx 回调给出的 Tx 上；
//   - 查询未命中返回 (nil, nil) / 空切片，不用错误表达「不存在」；
//   - 所有查询按 account_id 收窄（磁盘目录与配额同源），分页走
//     idx_drive_files_folder(account_id, folder_id, created_at DESC, id)；
//   - ListFiles 的 limit 由调用方传「本页条数+1」用于探测 nextCursor；
//     Query 非空时忽略 FolderID（全盘按文件名搜索，S2 §5.3）。
//
// # 待集成点：store 侧适配（本批不写 internal/store）
//
// internal/store 需要提供实现本接口的适配器（建议 internal/store/drive.go：`DriveRepo` 持有
// *store.DB，`WithinTx` 直接委托 `db.WithinTx`，并用一个视图类型把 `*store.Tx` 包装成
// drive.Tx）。参考 SQL：
//
//	Usage:
//	  SELECT COALESCE(SUM(size),0), COUNT(*) FROM drive_files WHERE account_id = ?
//	GetFolder:
//	  SELECT id, account_id, name, parent_id, created_at FROM drive_folders
//	   WHERE account_id = ? AND id = ?
//	ListFolders:
//	  SELECT ... WHERE account_id = ? AND parent_id IS ? ORDER BY created_at ASC, id ASC
//	FolderFileCounts（按 500 一段 IN 查询）:
//	  SELECT folder_id, COUNT(*) FROM drive_files
//	   WHERE account_id = ? AND folder_id IN (...) GROUP BY folder_id
//	ListFiles:
//	  -- q 空：WHERE account_id=? AND folder_id IS ? [+ 游标 (created_at,id) < (?,?)]
//	  -- q 非空：WHERE account_id=? AND name LIKE ? ESCAPE '\' [+ 游标]
//	  ORDER BY created_at DESC, id DESC LIMIT ?
//	GetFile / GetFileByID: SELECT ... FROM drive_files WHERE [account_id=? AND] id = ?
//	AccountFiles（账号注销字节清理）:
//	  SELECT ... FROM drive_files WHERE account_id = ? ORDER BY created_at DESC, id DESC
//	SharedConversationMember（S2 §4.4/§5.5，下载授权扩展）:
//	  SELECT 1 FROM message_attachments ma
//	    JOIN conversation_members cm
//	      ON cm.conversation_id = ma.conversation_id
//	     AND cm.member_kind = 'account' AND cm.member_id = ?
//	     AND cm.left_at IS NULL
//	   WHERE ma.kind = 'drive' AND ma.file_id = ?
//	Tx.InsertFile:
//	  INSERT INTO drive_files (id, account_id, folder_id, name, mime, size,
//	                           uploader, uploader_role, created_at, updated_at)
//	  VALUES (?,?,?,?,?,?,?,?,?,?)
//	Tx.UpdateFile: UPDATE drive_files SET name=?, folder_id=?, updated_at=? WHERE account_id=? AND id=?
//	Tx.DeleteFile: DELETE FROM drive_files WHERE account_id = ? AND id = ?
//	Tx.InsertFolder: INSERT INTO drive_folders (id, account_id, name, parent_id, created_at) ...
//	Tx.UpdateFolder: UPDATE drive_folders SET name=?, parent_id=? WHERE account_id=? AND id=?
//	Tx.DeleteFolder: DELETE FROM drive_folders WHERE account_id = ? AND id = ?
//	Tx.UsedBytes: SELECT COALESCE(SUM(size),0) FROM drive_files WHERE account_id = ?
//	Tx.MoveFolderFilesToRoot:
//	  UPDATE drive_files SET folder_id = NULL WHERE account_id = ? AND folder_id = ?
//	Tx.ReparentChildFolders:
//	  UPDATE drive_folders SET parent_id = ? WHERE account_id = ? AND parent_id = ?
//	Tx.SubtreeFolderIDs / SubtreeFiles: WITH RECURSIVE 子树（同 v3 drive-db.js:288-310）
//	Tx.DeleteFilesByIDs / DeleteFoldersByIDs: 按 500 一段 IN 批量删
//	Tx.InsertMessageAttachment:
//	  INSERT INTO message_attachments (kind, file_id, message_id, conversation_id, position)
//	  VALUES ('drive', ?, ?, ?, ?)
package drive

import "context"

// Repository 是网盘持久化端口的只读面 + 事务入口，由 internal/store 实现。
type Repository interface {
	// Usage 返回账号网盘已用字节与文件数（全盘）。
	Usage(ctx context.Context, accountID string) (Usage, error)

	// GetFolder 按 (account_id, id) 读取文件夹；未命中返回 (nil, nil)。
	GetFolder(ctx context.Context, accountID, folderID string) (*Folder, error)

	// ListFolders 返回某层的全部文件夹（parentID=nil 表示根；按 created_at ASC, id ASC）。
	ListFolders(ctx context.Context, accountID string, parentID *string) ([]Folder, error)

	// FolderFileCounts 返回指定文件夹的直属文件数（批量；不存在的文件夹可不在 map 中）。
	FolderFileCounts(ctx context.Context, accountID string, folderIDs []string) (map[string]int64, error)

	// ListFiles 返回一页文件：Query 非空时全盘按名搜索（忽略 FolderID）；
	// after 非 nil 时按 (created_at,id) 倒序锚点续页；返回最多 query.Limit 条。
	ListFiles(ctx context.Context, query ListQuery, after *Cursor) ([]File, error)

	// GetFile 按 (account_id, id) 读取网盘文件；未命中返回 (nil, nil)。
	GetFile(ctx context.Context, accountID, fileID string) (*File, error)

	// GetFileByID 只按 id 读取（分享下载授权用；账号归属由调用方校验）。
	GetFileByID(ctx context.Context, fileID string) (*File, error)

	// AccountFiles 返回账号全部文件行（账号注销字节清理用；按 created_at DESC, id DESC）。
	AccountFiles(ctx context.Context, accountID string) ([]File, error)

	// SharedConversationMember 判断 accountID 是否是「引用该网盘文件的某条消息所在
	// 会话」的当前成员（S2 §5.5；分享下载授权依据）。
	SharedConversationMember(ctx context.Context, fileID, accountID string) (bool, error)

	// WithinTx 在 BEGIN IMMEDIATE 写事务内执行 fn（事务内只做 DB 操作，S2 §3.3）。
	WithinTx(ctx context.Context, fn func(tx Tx) error) error
}

// Tx 是写事务内可用的网盘仓储句柄。
type Tx interface {
	// GetFolder 在事务内读取文件夹（未命中 (nil, nil)）。
	GetFolder(ctx context.Context, accountID, folderID string) (*Folder, error)

	// GetFile 在事务内读取文件（未命中 (nil, nil)）。
	GetFile(ctx context.Context, accountID, fileID string) (*File, error)

	// InsertFile 插入网盘文件行。
	InsertFile(ctx context.Context, file *File) error

	// UpdateFile 按 patch 只更新显式字段；updatedAt 同时写入 updated_at。
	UpdateFile(ctx context.Context, accountID, fileID string, patch FilePatch, updatedAt int64) error

	// DeleteFile 删除文件行；返回是否删到了行。
	DeleteFile(ctx context.Context, accountID, fileID string) (bool, error)

	// InsertFolder 插入文件夹行。
	InsertFolder(ctx context.Context, folder *Folder) error

	// UpdateFolder 按 patch 只更新显式字段。
	UpdateFolder(ctx context.Context, accountID, folderID string, patch FolderPatch) error

	// DeleteFolder 删除文件夹行；返回是否删到了行。
	DeleteFolder(ctx context.Context, accountID, folderID string) (bool, error)

	// UsedBytes 在事务内读取账号已用字节（配额复查，S2 §6.7）。
	UsedBytes(ctx context.Context, accountID string) (int64, error)

	// MoveFolderFilesToRoot 把文件夹直属文件移到根，返回移动行数（mode=move）。
	MoveFolderFilesToRoot(ctx context.Context, accountID, folderID string) (int64, error)

	// ReparentChildFolders 把直接子文件夹挂到 newParentID（nil=根），返回行数。
	ReparentChildFolders(ctx context.Context, accountID, folderID string, newParentID *string) (int64, error)

	// SubtreeFolderIDs 返回以 rootID 为根的子树文件夹 id（含自身，mode=purge）。
	SubtreeFolderIDs(ctx context.Context, accountID, rootID string) ([]string, error)

	// SubtreeFiles 返回子树内全部文件行（mode=purge）。
	SubtreeFiles(ctx context.Context, accountID, rootID string) ([]File, error)

	// DeleteFilesByIDs 批量删除文件行（按 500 一段 IN），返回删除行数。
	DeleteFilesByIDs(ctx context.Context, accountID string, fileIDs []string) (int64, error)

	// DeleteFoldersByIDs 批量删除文件夹行（mode=purge），返回删除行数。
	// 实现必须按子树深度**自底向上**删除（drive_folders.parent_id 是 ON DELETE RESTRICT，
	// 先删父行会触发外键失败）；folderIDs 的集合由 SubtreeFolderIDs 提供。
	DeleteFoldersByIDs(ctx context.Context, accountID string, folderIDs []string) (int64, error)

	// InsertMessageAttachment 写「消息 → 网盘文件」分享引用行（与消息落库同一事务）。
	InsertMessageAttachment(ctx context.Context, kind, fileID, messageID, conversationID string, position int) error
}
