// 本文件是聊天附件域服务：上传管线、配额、下载授权、取消、绑定与用量查询
// （S5 §3、S2 §6.7、草案 §9.2）。
//
// 事务边界（S2 §3.3）：blob IO 全部在 WithinTx 之外；事务内只做 SUM/INSERT/UPDATE。
// 写入顺序：先字节（.part → fsync → rename）→ 再提交行；失败删除已落盘 blob。
package files

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"
)

// 默认限制（与 config.Default* 一致；Service 在 config 传入零值时用这些兜底，便于单测）。
const (
	// DefaultFileMaxBytes 是聊天附件单文件上限默认值 100 MiB（草案 §9.4）。
	DefaultFileMaxBytes int64 = 100 << 20
	// DefaultQuotaBytes 是账号聊天附件配额默认值 1 GiB（草案 §9.4）。
	DefaultQuotaBytes int64 = 1 << 30
	// DefaultPendingTTL 是 pending 附件 TTL 默认值 60 min（草案 §9.4）。
	DefaultPendingTTL = 60 * time.Minute
)

// Config 是 Service 的构造参数（由 main 从 config.Config 映射，测试直接传最小字段）。
type Config struct {
	// DataDir 是数据目录（字节区在其下，S5 §2）。
	DataDir string
	// FileMaxBytes 是单文件上限字节；≤0 用 DefaultFileMaxBytes。
	FileMaxBytes int64
	// QuotaBytes 是账号配额字节；≤0 用 DefaultQuotaBytes。
	QuotaBytes int64
	// PendingTTL 是 pending 附件 TTL；≤0 用 DefaultPendingTTL。
	PendingTTL time.Duration
	// Logger 是结构化日志；nil 用 slog.Default()。
	Logger *slog.Logger
	// Now 是时钟注入点；nil 用 time.Now。
	Now func() time.Time
}

// Service 是聊天附件的域服务；并发安全（不含可变内存状态，状态全在 Repository/磁盘）。
type Service struct {
	cfg  Config
	repo Repository
	dirs paths
	log  *slog.Logger
	now  func() time.Time
}

// NewService 构造附件服务并创建字节目录（dataDir/files、dataDir/buffer）。
func NewService(cfg Config, repo Repository) (*Service, error) {
	if repo == nil {
		return nil, errors.New("files: Repository 不能为空")
	}
	if strings.TrimSpace(cfg.DataDir) == "" {
		return nil, errors.New("files: DataDir 不能为空")
	}
	if cfg.FileMaxBytes <= 0 {
		cfg.FileMaxBytes = DefaultFileMaxBytes
	}
	if cfg.QuotaBytes <= 0 {
		cfg.QuotaBytes = DefaultQuotaBytes
	}
	if cfg.PendingTTL <= 0 {
		cfg.PendingTTL = DefaultPendingTTL
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}

	dirs := newPaths(cfg.DataDir)
	if err := dirs.ensure(); err != nil {
		return nil, err
	}
	return &Service{cfg: cfg, repo: repo, dirs: dirs, log: cfg.Logger, now: cfg.Now}, nil
}

// Limits 返回生效的单文件上限/配额/TTL（供 handler 与 /info 对拍；只读）。
func (s *Service) Limits() (fileMaxBytes, quotaBytes int64, pendingTTL time.Duration) {
	return s.cfg.FileMaxBytes, s.cfg.QuotaBytes, s.cfg.PendingTTL
}

// DataDir 返回数据目录（集成/测试用）。
func (s *Service) DataDir() string {
	return s.cfg.DataDir
}

// Upload 执行一次聊天附件上传（S5 §3.1 流水线）：
//
//  1. 校验属主/文件名/Content-Length，解码并清洗文件名、推导 mime；
//  2. 单文件上限预检（不读 body）；
//  3. 配额快路径预检（不读 body）；
//  4. 写 buffer/<id>.part（边收边计数，超出/不足声明值即删除并 400）；
//  5. fsync → rename 到 files/<id>；
//  6. WithinTx 内 SUM(size) 复检配额 + INSERT files 行；失败删 blob 补偿；
//  7. 返回 pending 附件（expiresAt=now+TTL）与最新 usage。
//
// 可选 UploadID（X-Upload-Id）非空时：先按 (属主, uploadID) 幂等查重；命中则返回同一 pending 附件与
// 当前 usage（不重新计 quota）；同 key 请求指纹（decoded filename + ContentLength + body sha256）不同 → 409
// upload_id_reuse；过期/删除 → 404；已 attached → 409。并发同 key 在事务内二次查重 + 唯一索引兜底。
func (s *Service) Upload(ctx context.Context, in UploadInput) (*Attachment, Usage, error) {
	owner := strings.TrimSpace(in.OwnerAccountID)
	if owner == "" {
		return nil, Usage{}, &InvalidRequestError{Field: "Authorization", Reason: ReasonMissingOwner}
	}
	if in.Body == nil {
		return nil, Usage{}, &InvalidRequestError{Field: "body", Reason: ReasonContentLengthMismatch}
	}
	uploadID := strings.TrimSpace(in.UploadID)
	if uploadID != "" && !ValidUploadID(uploadID) {
		return nil, Usage{}, &InvalidRequestError{Field: "X-Upload-Id", Reason: ReasonInvalidUploadID}
	}

	rawName := DecodeFileName(in.RawFileName)
	if strings.TrimSpace(rawName) == "" {
		return nil, Usage{}, &InvalidRequestError{Field: "X-File-Name", Reason: ReasonMissingFileName}
	}
	if len(in.RawFileName) > 2048 {
		return nil, Usage{}, &InvalidRequestError{Field: "X-File-Name", Reason: ReasonHeaderTooLong}
	}
	name := SanitizeFileName(rawName)

	declared := in.ContentLength
	if declared < 0 {
		return nil, Usage{}, &InvalidRequestError{Field: "Content-Length", Reason: ReasonContentLengthRequired}
	}
	if declared > s.cfg.FileMaxBytes {
		return nil, Usage{}, &TooLargeError{LimitBytes: s.cfg.FileMaxBytes}
	}

	// 幂等快路径（X-Upload-Id 可选）：命中已有 pending 且请求内容一致 → 原样返回同一 file/当前 usage，
	// 不读幂等配额、不新增 file 行。并发同 key 的竞态在下面事务内再查一次并用唯一索引兜底。
	if uploadID != "" {
		existing, err := s.repo.LookupUpload(ctx, owner, uploadID)
		if err != nil {
			return nil, Usage{}, fmt.Errorf("files: 按 upload_id 查找附件: %w", err)
		}
		if existing != nil {
			return s.replayExistingUpload(ctx, existing, rawName, name, declared, in.Body)
		}
	}

	// 配额快路径：在收字节前尽量拒绝，避免先收 100 MiB 再报配额不足（S5 §3.1 步 5）。
	fastUsage, err := s.repo.Usage(ctx, owner)
	if err != nil {
		return nil, Usage{}, fmt.Errorf("files: 读取附件用量: %w", err)
	}
	if fastUsage.UsedBytes+declared > s.cfg.QuotaBytes {
		// 与同 key 的另一个请求交错时：LOOKUP 可能发生在对方提交之前，而用量读取已看到对方的新行。
		// 配额快路径拒绝前再查一次 upload_id；若这时已命中，就按幂等重放返回（不能再误报 413）。
		if uploadID != "" {
			existing, lookupErr := s.repo.LookupUpload(ctx, owner, uploadID)
			if lookupErr != nil {
				return nil, Usage{}, fmt.Errorf("files: 配额拒绝前重查 upload_id: %w", lookupErr)
			}
			if existing != nil {
				return s.replayExistingUpload(ctx, existing, rawName, name, declared, in.Body)
			}
		}
		return nil, Usage{}, &QuotaError{
			Scope:      ScopeAttachments,
			UsedBytes:  fastUsage.UsedBytes,
			QuotaBytes: s.cfg.QuotaBytes,
		}
	}

	id, err := NewID()
	if err != nil {
		return nil, Usage{}, err
	}
	partPath := s.dirs.partPath(id)
	var (
		bodyReader io.Reader = in.Body
		hasher     hash.Hash
	)
	if uploadID != "" {
		hasher = sha256.New()
		bodyReader = io.TeeReader(in.Body, hasher)
	}
	actual, err := writePart(partPath, bodyReader, declared)
	if err != nil {
		return nil, Usage{}, err
	}
	fingerprint := ""
	if hasher != nil {
		fingerprint = uploadFingerprint(rawName, declared, hasher.Sum(nil))
	}

	finalPath := s.dirs.attachmentPath(id)
	if err := commitPart(partPath, finalPath); err != nil {
		return nil, Usage{}, err
	}

	nowMS := s.now().UnixMilli()
	expiresAt := nowMS + s.cfg.PendingTTL.Milliseconds()
	attachment := &Attachment{
		ID:                id,
		OwnerAccountID:    owner,
		Name:              name,
		Size:              actual,
		MIME:              MIMEOf(name),
		Status:            StatusPending,
		CreatedAt:         nowMS,
		ExpiresAt:         &expiresAt,
		UploadID:          uploadID,
		UploadFingerprint: fingerprint,
	}

	usage := Usage{QuotaBytes: s.cfg.QuotaBytes}
	var reused *Attachment
	err = s.repo.WithinTx(ctx, func(tx Tx) error {
		// 事务内二次查 upload_id：并发同 key 的另一个请求可能已在本次写盘期间提交；
		// 此时不再计配额/不 INSERT，提交后删掉本次临时 blob 并返回已存在的那一份。
		if uploadID != "" {
			existing, lookupErr := tx.LookupUpload(ctx, owner, uploadID)
			if lookupErr != nil {
				return fmt.Errorf("files: 事务内按 upload_id 查找附件: %w", lookupErr)
			}
			if existing != nil {
				if stateErr := uploadReplayState(existing, s.now().UnixMilli()); stateErr != nil {
					return stateErr
				}
				if existing.Name != name || existing.Size != declared || existing.UploadFingerprint != fingerprint {
					return &ConflictError{Reason: ReasonUploadIDReuse}
				}
				reused = existing
				return nil
			}
		}
		txUsage, err := tx.AccountUsage(ctx, owner)
		if err != nil {
			return fmt.Errorf("files: 事务内读取附件用量: %w", err)
		}
		if txUsage.UsedBytes+actual > s.cfg.QuotaBytes {
			return &QuotaError{
				Scope:      ScopeAttachments,
				UsedBytes:  txUsage.UsedBytes,
				QuotaBytes: s.cfg.QuotaBytes,
			}
		}
		if err := tx.InsertAttachment(ctx, attachment); err != nil {
			return fmt.Errorf("files: 写入附件元数据: %w", err)
		}
		txUsage.UsedBytes += actual
		txUsage.FileCount++
		txUsage.QuotaBytes = s.cfg.QuotaBytes
		usage = txUsage
		return nil
	})
	if err != nil {
		// 先字节后行：提交失败必须删 blob 补偿，否则留下无行孤儿（S2 §6.7）。
		if removeErr := removeFile(finalPath); removeErr != nil {
			s.log.Warn("附件补偿删除失败（留待对账回收）", "file_id", id, "err", removeErr)
		}
		return nil, Usage{}, err
	}
	if reused != nil {
		if removeErr := removeFile(finalPath); removeErr != nil {
			s.log.Warn("幂等重放后删除冗余 blob 失败（留待对账回收）", "file_id", id, "err", removeErr)
		}
		usage, err = s.Usage(ctx, owner)
		if err != nil {
			return nil, Usage{}, err
		}
		return reused, usage, nil
	}
	return attachment, usage, nil
}

// replayExistingUpload 处理 X-Upload-Id 命中的已有上传：状态（404/409）→请求内容指纹（409）→
// 当前 usage 原样返回；不新增 file 行、不重复计配额。调用方负责不得再写本次请求的 blob/行。
func (s *Service) replayExistingUpload(
	ctx context.Context, existing *Attachment, rawName, name string, declared int64, body io.Reader,
) (*Attachment, Usage, error) {
	if err := uploadReplayState(existing, s.now().UnixMilli()); err != nil {
		return nil, Usage{}, err
	}
	// 先用已存 sanitized name/size 快速拒绝明显不同的请求；raw filename + bytes 的完整比对在
	// digest 后做（同 key 不同请求体一律 409 upload_id_reuse）。
	if existing.Name != name || existing.Size != declared {
		return nil, Usage{}, &ConflictError{Reason: ReasonUploadIDReuse}
	}
	digest, err := digestUploadBody(body, declared)
	if err != nil {
		return nil, Usage{}, err
	}
	if uploadFingerprint(rawName, declared, digest) != existing.UploadFingerprint {
		return nil, Usage{}, &ConflictError{Reason: ReasonUploadIDReuse}
	}
	usage, err := s.Usage(ctx, existing.OwnerAccountID)
	if err != nil {
		return nil, Usage{}, err
	}
	return existing, usage, nil
}

// Usage 返回账号附件用量（pending+attached，不含网盘）。
func (s *Service) Usage(ctx context.Context, accountID string) (Usage, error) {
	usage, err := s.repo.Usage(ctx, accountID)
	if err != nil {
		return Usage{}, fmt.Errorf("files: 读取附件用量: %w", err)
	}
	usage.QuotaBytes = s.cfg.QuotaBytes
	return usage, nil
}

// Quota 返回账号附件配额用量（Usage 的同义入口，供集成方按「Quota(accountID)」命名调用）。
func (s *Service) Quota(ctx context.Context, accountID string) (Usage, error) {
	return s.Usage(ctx, accountID)
}

// Download 校验下载授权并返回可读的字节路径（S5 §3.6）：
// 属主账号放行；attached 附件放行引用消息所在会话的当前成员；其余 404 not_found。
// 「行在、blob 丢」时自愈标记删除并返回 404（与 S2 §7.3 对账口径一致）。
func (s *Service) Download(ctx context.Context, requesterAccountID, fileID string) (*Download, error) {
	requester := strings.TrimSpace(requesterAccountID)
	if requester == "" {
		return nil, notFound(ReasonMissing)
	}
	if !ValidID(fileID) {
		return nil, notFound(ReasonMissing)
	}

	attachment, err := s.repo.LoadAttachment(ctx, fileID)
	if err != nil {
		return nil, fmt.Errorf("files: 读取附件: %w", err)
	}
	if attachment == nil {
		return nil, notFound(ReasonMissing)
	}
	if attachment.DeletedAt != nil {
		return nil, notFound(ReasonDeleted)
	}

	nowMS := s.now().UnixMilli()
	if attachment.Status == StatusPending && (attachment.ExpiresAt == nil || nowMS >= *attachment.ExpiresAt) {
		return nil, notFound(ReasonExpired)
	}

	allowed := attachment.OwnerAccountID == requester
	if !allowed && attachment.Status == StatusAttached {
		member, err := s.repo.ReferencedConversationMember(ctx, attachment.ID, requester)
		if err != nil {
			return nil, fmt.Errorf("files: 校验附件引用会话成员: %w", err)
		}
		allowed = member
	}
	if !allowed {
		return nil, notFound(ReasonMissing)
	}

	blobPath := s.dirs.attachmentPath(attachment.ID)
	info, err := os.Stat(blobPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			s.markDeleted(ctx, attachment.ID)
			return nil, notFound(ReasonMissing)
		}
		return nil, fmt.Errorf("files: 读取附件字节: %w", err)
	}
	if info.IsDir() {
		return nil, notFound(ReasonMissing)
	}
	if info.Size() != attachment.Size {
		s.log.Warn("附件字节数与元数据不一致（按磁盘实际值返回）",
			"file_id", attachment.ID, "meta_size", attachment.Size, "disk_size", info.Size())
	}
	return &Download{Attachment: attachment, Path: blobPath, Size: info.Size()}, nil
}

// Delete 取消一个 pending 附件（S5 §3.2：pending → 200 立即释放；attached → 409）。
// 删除顺序：事务内标记 deleted_at → 提交 → 删 blob；blob 删除失败留待对账回收。
func (s *Service) Delete(ctx context.Context, ownerAccountID, fileID string) error {
	owner := strings.TrimSpace(ownerAccountID)
	if !ValidID(fileID) {
		return notFound(ReasonMissing)
	}
	attachment, err := s.repo.LoadAttachment(ctx, fileID)
	if err != nil {
		return fmt.Errorf("files: 读取附件: %w", err)
	}
	if attachment == nil || attachment.DeletedAt != nil {
		return notFound(ReasonMissing)
	}
	if attachment.OwnerAccountID != owner {
		// 跨账号一律按不存在返回（不泄露存在性，草案 §1.3）。
		return notFound(ReasonMissing)
	}

	nowMS := s.now().UnixMilli()
	err = s.repo.WithinTx(ctx, func(tx Tx) error {
		current, err := tx.GetAttachment(ctx, fileID)
		if err != nil {
			return fmt.Errorf("files: 事务内读取附件: %w", err)
		}
		if current == nil || current.DeletedAt != nil {
			return notFound(ReasonMissing)
		}
		if current.OwnerAccountID != owner {
			return notFound(ReasonMissing)
		}
		if current.Status == StatusAttached {
			return &ConflictError{Reason: ReasonAttachmentInUse}
		}
		return tx.MarkDeleted(ctx, fileID, nowMS)
	})
	if err != nil {
		return err
	}
	if removeErr := removeFile(s.dirs.attachmentPath(fileID)); removeErr != nil {
		s.log.Warn("取消上传后删除 blob 失败（留待对账回收）", "file_id", fileID, "err", removeErr)
	}
	return nil
}

// BindChat 在调用方的消息写事务内把一个 pending 聊天附件绑定到消息（草案 §9.2、S2 §6.1）：
// 校验属主与 pending/未过期 → files 行转 attached → 写 message_attachments 引用行。
// 绑定失败整体回滚，附件保持 pending（可重试或取消）。
//
// 调用方必须先调用 ValidateRefs 做 kind/id/重复/数量校验；本函数只做需要读库的部分。
//
// 集成说明：P1-B2G3 的消息域（internal/domain 的 AppendMessage + internal/store 的
// GetChatAttachment/引用行写入）已实现等价的绑定事务。两者语义一致（属主 + pending +
// 一次性 + 同事务写引用行），集成时由 lead 二选一：以消息域事务为准时本方法可保留给
// 其它需要域封装的调用方，或删除、或把消息域改为调用本方法（需把 store.Tx 适配为 files.Tx）。
func (s *Service) BindChat(
	ctx context.Context,
	tx Tx,
	ownerAccountID, fileID, messageID, conversationID string,
	position int,
) (*MessageAttachment, error) {
	if !ValidID(fileID) {
		return nil, &InvalidRequestError{Field: "attachments", Reason: ReasonInvalidAttachmentID}
	}
	if position < 0 || position > 9 {
		return nil, &InvalidRequestError{Field: "attachments", Reason: ReasonInvalidPosition}
	}

	attachment, err := tx.GetAttachment(ctx, fileID)
	if err != nil {
		return nil, fmt.Errorf("files: 事务内读取附件: %w", err)
	}
	if attachment == nil || attachment.DeletedAt != nil {
		return nil, notFound(ReasonMissing)
	}
	if attachment.OwnerAccountID != strings.TrimSpace(ownerAccountID) {
		return nil, notFound(ReasonMissing)
	}
	if attachment.Status == StatusAttached {
		return nil, &ConflictError{Reason: ReasonAttachmentAlreadyUsed}
	}
	if attachment.Status != StatusPending {
		return nil, notFound(ReasonMissing)
	}
	nowMS := s.now().UnixMilli()
	if attachment.ExpiresAt == nil || nowMS >= *attachment.ExpiresAt {
		return nil, notFound(ReasonExpired)
	}

	bound, err := tx.MarkAttached(ctx, fileID, nowMS)
	if err != nil {
		return nil, fmt.Errorf("files: 绑定附件: %w", err)
	}
	if !bound {
		// 并发绑定输家：另一条消息已把附件转 attached（草案 §6.3）。
		return nil, &ConflictError{Reason: ReasonAttachmentAlreadyUsed}
	}
	if err := tx.InsertMessageAttachment(ctx, KindChat, fileID, messageID, conversationID, position); err != nil {
		return nil, fmt.Errorf("files: 写附件引用行: %w", err)
	}

	return &MessageAttachment{
		Kind:       KindChat,
		ID:         attachment.ID,
		Name:       attachment.Name,
		Size:       attachment.Size,
		MIME:       attachment.MIME,
		DurationMS: attachment.DurationMS,
	}, nil
}

// OpenChatAttachment 打开本账号聊天附件字节（网盘 import 与初始化用）：
// pending/attached 均可，但必须未删除、未过期；文件不存在时自愈标记删除并返回 404。
func (s *Service) OpenChatAttachment(
	ctx context.Context,
	ownerAccountID, fileID string,
) (*Attachment, io.ReadCloser, error) {
	owner := strings.TrimSpace(ownerAccountID)
	if !ValidID(fileID) {
		return nil, nil, notFound(ReasonMissing)
	}
	attachment, err := s.repo.LoadAttachment(ctx, fileID)
	if err != nil {
		return nil, nil, fmt.Errorf("files: 读取附件: %w", err)
	}
	if attachment == nil {
		return nil, nil, notFound(ReasonMissing)
	}
	if attachment.DeletedAt != nil {
		return nil, nil, notFound(ReasonDeleted)
	}
	if attachment.OwnerAccountID != owner {
		return nil, nil, notFound(ReasonMissing)
	}
	nowMS := s.now().UnixMilli()
	if attachment.Status == StatusPending && (attachment.ExpiresAt == nil || nowMS >= *attachment.ExpiresAt) {
		return nil, nil, notFound(ReasonExpired)
	}

	blobPath := s.dirs.attachmentPath(attachment.ID)
	file, err := os.Open(blobPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			s.markDeleted(ctx, attachment.ID)
			return nil, nil, notFound(ReasonMissing)
		}
		return nil, nil, fmt.Errorf("files: 打开附件字节: %w", err)
	}
	return attachment, file, nil
}

// markDeleted 幂等标记删除（自愈路径用；失败只记日志，不影响对客户端的结果）。
func (s *Service) markDeleted(ctx context.Context, fileID string) {
	nowMS := s.now().UnixMilli()
	err := s.repo.WithinTx(ctx, func(tx Tx) error {
		return tx.MarkDeleted(ctx, fileID, nowMS)
	})
	if err != nil {
		s.log.Warn("附件自愈标记删除失败", "file_id", fileID, "err", err)
	}
}
