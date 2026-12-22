// 本文件是 files 包的持久化端口（S1 §6.1/§7：domain 定义 repository 接口，store 实现）。
//
// 约定（与 internal/store 的自由函数风格对齐，便于 store 侧适配）：
//   - 只读方法挂在 Repository 上（自动提交）；写方法挂在 WithinTx 回调给出的 Tx 上，
//     一个用例 = 一次写事务（S2 §3.3，BEGIN IMMEDIATE 由 store 的 WithinTx 负责）；
//   - 查询未命中返回 (nil, nil)，不用错误表达「不存在」：错误一律代表基础设施故障，
//     由 handler 映射 500 internal；不存在/过期/删除的协议映射在本包 Service 里做；
//   - 时间参数一律 UTC 毫秒 int64（S1 §3.8），由本包生成后传入，库端不取当前时间；
//   - 所有查询按账号/主键收窄，不做全表扫描（S2 §5）。
//
// # 待集成点：store 侧适配（本批不写 internal/store）
//
// internal/store 需要提供实现本接口的适配器（建议 internal/store/files.go：`FilesRepo` 持有
// *store.DB，`WithinTx` 直接委托 `db.WithinTx`，并用一个视图类型把 `*store.Tx` 包装成
// files.Tx）。参考 SQL：
//
//	LoadAttachment:
//	  SELECT id, owner_account_id, name, size, mime, duration_ms, storage_area,
//	         created_at, expires_at, deleted_at
//	    FROM files WHERE id = ?
//	  （storage_area='buffer' → StatusPending；'permanent' → StatusAttached）
//	Usage:  SELECT COALESCE(SUM(size),0), COUNT(*) FROM files
//	         WHERE owner_account_id = ? AND deleted_at IS NULL
//	ReferencedConversationMember（S2 §5.5）:
//	  SELECT 1 FROM files f WHERE f.id = ? AND f.deleted_at IS NULL
//	    AND EXISTS (SELECT 1 FROM message_attachments ma
//	                  JOIN conversation_members cm
//	                    ON cm.conversation_id = ma.conversation_id
//	                   AND cm.member_kind = 'account' AND cm.member_id = ?
//	                   AND cm.left_at IS NULL
//	                 WHERE ma.kind = 'chat' AND ma.file_id = f.id)
//	ExpiredPending:
//	  SELECT ... FROM files WHERE storage_area = 'buffer' AND deleted_at IS NULL
//	   AND expires_at IS NOT NULL AND expires_at < ? ORDER BY expires_at LIMIT ?
//	LiveAttachments:
//	  SELECT ... FROM files WHERE deleted_at IS NULL AND id > ? ORDER BY id LIMIT ?
//	Tx.InsertAttachment:
//	  INSERT INTO files (id, owner_account_id, name, size, mime, duration_ms,
//	                     storage_area, ref_count, created_at, expires_at)
//	  VALUES (?,?,?,?,?,?, 'buffer', 0, ?, ?)
//	Tx.AccountUsage: 同 Usage 的 SUM/COUNT（事务内复检配额）
//	Tx.MarkAttached:
//	  UPDATE files SET storage_area='permanent', expires_at=NULL, ref_count=ref_count+1
//	   WHERE id = ? AND storage_area = 'buffer' AND deleted_at IS NULL
//	  （rowsAffected=0 → 并发抢绑/已删除，domain 返回 409）
//	Tx.MarkDeleted:
//	  UPDATE files SET deleted_at = ? WHERE id = ? AND deleted_at IS NULL
//	Tx.InsertMessageAttachment:
//	  INSERT INTO message_attachments (kind, file_id, message_id, conversation_id, position)
//	  VALUES ('chat', ?, ?, ?, ?)
package files

import "context"

// Repository 是聊天附件持久化端口的只读面 + 事务入口，由 internal/store 实现。
type Repository interface {
	// LoadAttachment 按主键读取附件行（含 deleted_at 非空的行，由 Service 判定不可见）。
	LoadAttachment(ctx context.Context, fileID string) (*Attachment, error)

	// LookupUpload 按 (owner_account_id, upload_id) 查找附件行（含 deleted/expired/attached 行，
	// 由 Service 判定重放语义）；未命中返回 (nil,nil)。uploadID 为空返回 (nil,nil)。
	LookupUpload(ctx context.Context, ownerAccountID, uploadID string) (*Attachment, error)

	// Usage 返回账号 pending+attached 的字节数与文件数（deleted_at IS NULL）。
	Usage(ctx context.Context, accountID string) (Usage, error)

	// CleanupStats 用单语句快照返回 cleanup preview 的三桶计数/字节与全部存活 usage。
	// 三桶只算 owner+storage_area=permanent+deleted_at IS NULL；usage 含 buffer pending。
	CleanupStats(ctx context.Context, accountID string, cutoffAt int64) (CleanupStats, error)

	// ReferencedConversationMember 判断 accountID 是否是「引用该附件的某条消息所在会话」
	// 的当前成员（attached 附件的跨账号下载授权依据，S2 §5.5）。
	ReferencedConversationMember(ctx context.Context, fileID, accountID string) (bool, error)

	// ExpiredPending 返回 expires_at < now 的 pending 附件（按 expires_at 升序，最多 limit 条）。
	ExpiredPending(ctx context.Context, now int64, limit int) ([]*Attachment, error)

	// LiveAttachments 按 id 升序分页返回存活附件行（对账用；afterID 为空表示从头开始）。
	LiveAttachments(ctx context.Context, afterID string, limit int) ([]*Attachment, error)

	// WithinTx 在 BEGIN IMMEDIATE 写事务内执行 fn；fn 内只做 DB 操作（S2 §3.3：
	// 不放 blob IO / 网络 IO / SSE 推送——本包在提交后才删/写 blob）。
	WithinTx(ctx context.Context, fn func(tx Tx) error) error
}

// Tx 是写事务内可用的附件仓储句柄，由 store 用同一笔事务适配。
type Tx interface {
	// GetAttachment 在事务内按主键读取附件行（未命中返回 nil, nil）。
	GetAttachment(ctx context.Context, fileID string) (*Attachment, error)

	// LookupUpload 在事务内按 (owner_account_id, upload_id) 查找附件行（未命中 nil,nil）。
	LookupUpload(ctx context.Context, ownerAccountID, uploadID string) (*Attachment, error)

	// AccountUsage 在事务内读取账号用量（配额复检，S2 §6.7）。
	AccountUsage(ctx context.Context, accountID string) (Usage, error)

	// ListCleanupCandidates 在 cleanup 的 BEGIN IMMEDIATE 事务内按当前 cutoffAt/scope 选出 eligible 行：
	// owner_account_id + storage_area=permanent + deleted_at IS NULL，按 created_at 切桶（不 JOIN 引用表）。
	ListCleanupCandidates(ctx context.Context, ownerAccountID, scope string, cutoffAt int64) ([]*Attachment, error)

	// InsertAttachment 插入 pending 附件行（storage_area='buffer'，ref_count=0）。
	InsertAttachment(ctx context.Context, attachment *Attachment) error

	// MarkAttached 把 pending 附件一次性转为 attached（expires_at=NULL、ref_count+1）。
	// 返回 false 表示行已不是 pending（并发绑定/已删除），调用方应返回 409。
	MarkAttached(ctx context.Context, fileID string, now int64) (bool, error)

	// MarkDeleted 标记删除（deleted_at=now，可重入）；行不存在视为无操作。
	MarkDeleted(ctx context.Context, fileID string, now int64) error

	// InsertMessageAttachment 写「消息 → 聊天附件」引用行（与消息落库同一事务）。
	InsertMessageAttachment(ctx context.Context, kind, fileID, messageID, conversationID string, position int) error
}
