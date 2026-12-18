// 本文件是网盘域服务：列表/游标分页、文件夹 CRUD（防环/两种删除模式）、
// 上传/下载/改名/移动/删除、聊天附件 import、分享绑定与配额（S5 §4、S2 §6.7、草案 §9.3）。
//
// 事务边界（S2 §3.3）：blob IO 在 WithinTx 之外；事务内只做 SUM/INSERT/UPDATE。
// 上传/导入写入顺序：先字节（.part → fsync → rename）→ 再提交行；失败删已落盘 blob。
package drive

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"pod-server-go/internal/files"
)

// 加固常量。
const (
	// folderCycleScanLimit 是防环父链遍历的步数上限（脏数据成环时不死循环，S5 §4.3）。
	folderCycleScanLimit = 10000
	// maxHeaderValueBytes 是 X-File-Name 头值的最大长度（S5 §3.1 步 2：超 2 KiB → 400）。
	maxHeaderValueBytes = 2048
)

// Config 是 Service 的构造参数（由 main 从 config.Config 映射）。
type Config struct {
	// DataDir 是数据目录（字节区在其下，S5 §2）。
	DataDir string
	// FileMaxBytes 是网盘单文件上限字节；≤0 用 DefaultFileMaxBytes。
	FileMaxBytes int64
	// QuotaBytes 是账号网盘配额字节；≤0 用 DefaultQuotaBytes。
	QuotaBytes int64
	// DefaultListLimit 是列表默认条数；≤0 用 DefaultListLimit。
	DefaultListLimit int
	// MaxListLimit 是列表条数上限；≤0 用 MaxListLimit。
	MaxListLimit int
	// Logger 是结构化日志；nil 用 slog.Default()。
	Logger *slog.Logger
	// Now 是时钟注入点；nil 用 time.Now。
	Now func() time.Time
}

// Service 是网盘域服务；并发安全（无内存可变状态，状态全在 Repository/磁盘）。
type Service struct {
	cfg     Config
	repo    Repository
	dirs    paths
	sources AttachmentOpener
	log     *slog.Logger
	now     func() time.Time
}

// NewService 构造网盘服务并创建字节目录（dataDir/drive、dataDir/buffer）。
// sources 可为 nil：此时 import 返回内部错误（P1 集成时注入）。
func NewService(cfg Config, repo Repository, sources AttachmentOpener) (*Service, error) {
	if repo == nil {
		return nil, errors.New("drive: Repository 不能为空")
	}
	if strings.TrimSpace(cfg.DataDir) == "" {
		return nil, errors.New("drive: DataDir 不能为空")
	}
	if cfg.FileMaxBytes <= 0 {
		cfg.FileMaxBytes = DefaultFileMaxBytes
	}
	if cfg.QuotaBytes <= 0 {
		cfg.QuotaBytes = DefaultQuotaBytes
	}
	if cfg.DefaultListLimit <= 0 {
		cfg.DefaultListLimit = DefaultListLimit
	}
	if cfg.MaxListLimit <= 0 {
		cfg.MaxListLimit = MaxListLimit
	}
	if cfg.DefaultListLimit > cfg.MaxListLimit {
		cfg.DefaultListLimit = cfg.MaxListLimit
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
	return &Service{cfg: cfg, repo: repo, dirs: dirs, sources: sources, log: cfg.Logger, now: cfg.Now}, nil
}

// Limits 返回生效的网盘单文件上限/配额（供 handler 与 /info 对拍）。
func (s *Service) Limits() (fileMaxBytes, quotaBytes int64) {
	return s.cfg.FileMaxBytes, s.cfg.QuotaBytes
}

// DataDir 返回数据目录（集成/测试用）。
func (s *Service) DataDir() string {
	return s.cfg.DataDir
}

// Usage 返回账号网盘用量。
func (s *Service) Usage(ctx context.Context, accountID string) (Usage, error) {
	account, err := s.accountName(accountID)
	if err != nil {
		return Usage{}, err
	}
	usage, err := s.repo.Usage(ctx, account)
	if err != nil {
		return Usage{}, fmt.Errorf("drive: 读取网盘用量: %w", err)
	}
	usage.QuotaBytes = s.cfg.QuotaBytes
	return usage, nil
}

// List 执行一次网盘列表查询（草案 §9.3、S5 §4.4）。
func (s *Service) List(ctx context.Context, query ListQuery) (*List, error) {
	account, err := s.accountName(query.AccountID)
	if err != nil {
		return nil, err
	}
	limit, err := s.normalizeLimit(query.Limit)
	if err != nil {
		return nil, err
	}
	search := strings.TrimSpace(query.Query)
	folderID := normalizeIDPtr(query.FolderID)
	if folderID != nil && !files.ValidID(*folderID) {
		return nil, notFound(ResourceFolder, ReasonMissing)
	}

	// folder 参数只在非搜索模式下生效；不存在 → 404 not_found（resource=folder）。
	var current *Folder
	if search == "" && folderID != nil {
		current, err = s.repo.GetFolder(ctx, account, *folderID)
		if err != nil {
			return nil, fmt.Errorf("drive: 读取文件夹: %w", err)
		}
		if current == nil {
			return nil, notFound(ResourceFolder, ReasonMissing)
		}
	}

	scope := CursorScope{AccountID: account, FolderID: folderID, Query: search}
	var after *Cursor
	if strings.TrimSpace(query.Cursor) != "" {
		after, err = DecodeCursor(query.Cursor, scope)
		if err != nil {
			return nil, err
		}
	}

	result := &List{Folders: []FolderWithCount{}, Files: []File{}}

	// folders：当前层全量（不分页）；q 搜索时按契约返回空数组。
	if search == "" {
		var parentID *string
		if current != nil {
			currentID := current.ID
			parentID = &currentID
		}
		folders, err := s.repo.ListFolders(ctx, account, parentID)
		if err != nil {
			return nil, fmt.Errorf("drive: 查询文件夹列表: %w", err)
		}
		result.Folders, err = s.folderViews(ctx, account, folders)
		if err != nil {
			return nil, err
		}
	}

	// files：limit+1 探测 nextCursor；排序键 createdAt DESC, id DESC（store 实现）。
	rows, err := s.repo.ListFiles(ctx, ListQuery{
		AccountID: account,
		FolderID:  folderID,
		Query:     search,
		Limit:     limit + 1,
	}, after)
	if err != nil {
		return nil, fmt.Errorf("drive: 查询网盘文件: %w", err)
	}
	if len(rows) > limit {
		rows = rows[:limit]
		last := rows[len(rows)-1]
		result.NextCursor = EncodeCursor(scope, &last)
	}
	result.Files = rows

	usage, err := s.Usage(ctx, account)
	if err != nil {
		return nil, err
	}
	result.Usage = usage

	if current != nil {
		view, err := s.folderView(ctx, account, current)
		if err != nil {
			return nil, err
		}
		result.Folder = view
	}
	return result, nil
}

// CreateFolder 创建文件夹（name 1–100 字符、禁控制字符；parent 必须属于本账号）。
func (s *Service) CreateFolder(
	ctx context.Context,
	accountID, name string,
	parentID *string,
) (*FolderWithCount, error) {
	account, err := s.accountName(accountID)
	if err != nil {
		return nil, err
	}
	folderName, err := normalizeFolderName(name)
	if err != nil {
		return nil, err
	}
	parent := normalizeIDPtr(parentID)
	if parent != nil && !files.ValidID(*parent) {
		return nil, notFound(ResourceFolder, ReasonMissing)
	}

	folderID, err := files.NewID()
	if err != nil {
		return nil, err
	}
	folder := &Folder{
		ID:        folderID,
		AccountID: account,
		Name:      folderName,
		ParentID:  parent,
		CreatedAt: s.now().UnixMilli(),
	}
	err = s.repo.WithinTx(ctx, func(tx Tx) error {
		if parent != nil {
			parentFolder, getErr := tx.GetFolder(ctx, account, *parent)
			if getErr != nil {
				return fmt.Errorf("drive: 事务内读取父文件夹: %w", getErr)
			}
			if parentFolder == nil {
				return notFound(ResourceFolder, ReasonMissing)
			}
		}
		if insertErr := tx.InsertFolder(ctx, folder); insertErr != nil {
			return fmt.Errorf("drive: 写入文件夹: %w", insertErr)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &FolderWithCount{Folder: *folder, FileCount: 0}, nil
}

// UpdateFolder 改名/移动文件夹（parentId:null=根；移入自身或子孙 → 400 folder_cycle）。
func (s *Service) UpdateFolder(
	ctx context.Context,
	accountID, folderID string,
	patch FolderPatch,
) (*FolderWithCount, error) {
	account, err := s.accountName(accountID)
	if err != nil {
		return nil, err
	}
	if !files.ValidID(folderID) {
		return nil, notFound(ResourceFolder, ReasonMissing)
	}
	if patch.Name != nil {
		name, nameErr := normalizeFolderName(*patch.Name)
		if nameErr != nil {
			return nil, nameErr
		}
		patch.Name = &name
	}
	if patch.ParentIDSet {
		patch.ParentID = normalizeIDPtr(patch.ParentID)
		if patch.ParentID != nil && !files.ValidID(*patch.ParentID) {
			return nil, notFound(ResourceFolder, ReasonMissing)
		}
	}

	var updated *Folder
	err = s.repo.WithinTx(ctx, func(tx Tx) error {
		current, getErr := tx.GetFolder(ctx, account, folderID)
		if getErr != nil {
			return fmt.Errorf("drive: 事务内读取文件夹: %w", getErr)
		}
		if current == nil {
			return notFound(ResourceFolder, ReasonMissing)
		}
		if patch.ParentIDSet && patch.ParentID != nil {
			target, targetErr := tx.GetFolder(ctx, account, *patch.ParentID)
			if targetErr != nil {
				return fmt.Errorf("drive: 事务内读取目标父文件夹: %w", targetErr)
			}
			if target == nil {
				return notFound(ResourceFolder, ReasonMissing)
			}
			if cycleErr := ensureFolderNoCycle(ctx, tx, account, current.ID, target); cycleErr != nil {
				return cycleErr
			}
		}
		if updateErr := tx.UpdateFolder(ctx, account, current.ID, patch); updateErr != nil {
			return fmt.Errorf("drive: 更新文件夹: %w", updateErr)
		}
		reloaded, reloadErr := tx.GetFolder(ctx, account, current.ID)
		if reloadErr != nil {
			return fmt.Errorf("drive: 事务内回读文件夹: %w", reloadErr)
		}
		if reloaded == nil {
			return notFound(ResourceFolder, ReasonMissing)
		}
		updated = reloaded
		return nil
	})
	if err != nil {
		return nil, err
	}
	return s.folderView(ctx, account, updated)
}

// DeleteFolder 删除文件夹：mode=move（默认）把直属文件移根、子文件夹挂上级；
// mode=purge 删除整棵子树及文件（先删行、提交后再删字节，S5 §4.3）。
func (s *Service) DeleteFolder(
	ctx context.Context,
	accountID, folderID, mode string,
) (*DeleteFolderResult, error) {
	account, err := s.accountName(accountID)
	if err != nil {
		return nil, err
	}
	if !files.ValidID(folderID) {
		return nil, notFound(ResourceFolder, ReasonMissing)
	}
	normalized := strings.TrimSpace(mode)
	if normalized == "" {
		normalized = ModeMove
	}
	if normalized != ModeMove && normalized != ModePurge {
		return nil, &InvalidRequestError{Field: "mode", Reason: ReasonInvalidMode}
	}

	result := DeleteFolderResult{Mode: normalized}
	blobIDs := make([]string, 0, 8)
	err = s.repo.WithinTx(ctx, func(tx Tx) error {
		folder, getErr := tx.GetFolder(ctx, account, folderID)
		if getErr != nil {
			return fmt.Errorf("drive: 事务内读取文件夹: %w", getErr)
		}
		if folder == nil {
			return notFound(ResourceFolder, ReasonMissing)
		}

		if normalized == ModePurge {
			folderIDs, subtreeErr := tx.SubtreeFolderIDs(ctx, account, folder.ID)
			if subtreeErr != nil {
				return fmt.Errorf("drive: 查询文件夹子树: %w", subtreeErr)
			}
			subtreeFiles, subtreeErr := tx.SubtreeFiles(ctx, account, folder.ID)
			if subtreeErr != nil {
				return fmt.Errorf("drive: 查询子树文件: %w", subtreeErr)
			}
			for _, file := range subtreeFiles {
				blobIDs = append(blobIDs, file.ID)
			}
			deletedFiles, deleteErr := tx.DeleteFilesByIDs(ctx, account, blobIDs)
			if deleteErr != nil {
				return fmt.Errorf("drive: 删除子树文件行: %w", deleteErr)
			}
			if _, deleteErr := tx.DeleteFoldersByIDs(ctx, account, folderIDs); deleteErr != nil {
				return fmt.Errorf("drive: 删除子树文件夹行: %w", deleteErr)
			}
			result = DeleteFolderResult{ID: folder.ID, Mode: normalized, DeletedFiles: deletedFiles}
			return nil
		}

		movedFiles, moveErr := tx.MoveFolderFilesToRoot(ctx, account, folder.ID)
		if moveErr != nil {
			return fmt.Errorf("drive: 移动文件夹直属文件到根: %w", moveErr)
		}
		if _, reparentErr := tx.ReparentChildFolders(ctx, account, folder.ID, folder.ParentID); reparentErr != nil {
			return fmt.Errorf("drive: 挂接子文件夹到上级: %w", reparentErr)
		}
		if _, deleteErr := tx.DeleteFolder(ctx, account, folder.ID); deleteErr != nil {
			return fmt.Errorf("drive: 删除文件夹行: %w", deleteErr)
		}
		result = DeleteFolderResult{ID: folder.ID, Mode: normalized, MovedFiles: movedFiles}
		return nil
	})
	if err != nil {
		return nil, err
	}

	// 提交后删字节（失败留待对账回收；S5 §4.3）。
	for _, blobID := range blobIDs {
		if removeErr := removeFile(s.dirs.filePath(account, blobID)); removeErr != nil {
			s.log.Warn("删除网盘文件字节失败（留待对账回收）", "file_id", blobID, "err", removeErr)
		}
	}
	s.dirs.pruneEmptyAccountDir(account)

	usage, usageErr := s.Usage(ctx, account)
	if usageErr != nil {
		return nil, usageErr
	}
	result.Usage = usage
	return &result, nil
}

// Upload 执行一次网盘上传（S5 §4.2）：
// 参数/单文件上限预检 → 配额快路径 → .part 接收 → fsync → rename →
// WithinTx 内复查文件夹与 SUM(size) → INSERT；失败删 blob 补偿。
func (s *Service) Upload(ctx context.Context, in UploadInput) (*File, Usage, error) {
	account, err := s.accountName(in.AccountID)
	if err != nil {
		return nil, Usage{}, err
	}
	role, err := normalizeUploaderRole(in.UploaderRole)
	if err != nil {
		return nil, Usage{}, err
	}
	uploader := strings.TrimSpace(in.UploaderID)
	if uploader == "" {
		uploader = account
	}

	rawName := files.DecodeFileName(in.RawFileName)
	if strings.TrimSpace(rawName) == "" {
		return nil, Usage{}, &InvalidRequestError{Field: "X-File-Name", Reason: ReasonMissingFileName}
	}
	if len(in.RawFileName) > maxHeaderValueBytes {
		return nil, Usage{}, &InvalidRequestError{Field: "X-File-Name", Reason: ReasonHeaderTooLong}
	}
	name := files.SanitizeFileName(rawName)

	folderID := normalizeIDPtr(in.FolderID)
	if folderID != nil && !files.ValidID(*folderID) {
		return nil, Usage{}, notFound(ResourceFolder, ReasonMissing)
	}

	declared := in.ContentLength
	if declared < 0 {
		return nil, Usage{}, &InvalidRequestError{Field: "Content-Length", Reason: ReasonContentLengthRequired}
	}
	if declared > s.cfg.FileMaxBytes {
		return nil, Usage{}, &TooLargeError{LimitBytes: s.cfg.FileMaxBytes}
	}
	if in.Body == nil {
		return nil, Usage{}, &InvalidRequestError{Field: "body", Reason: ReasonContentLengthMismatch}
	}

	// 文件夹/配额快路径：不读 body 就拒绝明显非法的请求。
	if folderID != nil {
		folder, getErr := s.repo.GetFolder(ctx, account, *folderID)
		if getErr != nil {
			return nil, Usage{}, fmt.Errorf("drive: 读取目标文件夹: %w", getErr)
		}
		if folder == nil {
			return nil, Usage{}, notFound(ResourceFolder, ReasonMissing)
		}
	}
	fastUsage, err := s.repo.Usage(ctx, account)
	if err != nil {
		return nil, Usage{}, fmt.Errorf("drive: 读取网盘用量: %w", err)
	}
	if fastUsage.UsedBytes+declared > s.cfg.QuotaBytes {
		return nil, Usage{}, &QuotaError{
			Scope:      ScopeDrive,
			UsedBytes:  fastUsage.UsedBytes,
			QuotaBytes: s.cfg.QuotaBytes,
		}
	}

	fileID, err := files.NewID()
	if err != nil {
		return nil, Usage{}, err
	}
	partPath := s.dirs.partPath(fileID)
	actual, err := writePart(partPath, in.Body, declared)
	if err != nil {
		return nil, Usage{}, err
	}
	finalPath := s.dirs.filePath(account, fileID)
	if err := commitPart(partPath, finalPath); err != nil {
		return nil, Usage{}, err
	}

	nowMS := s.now().UnixMilli()
	file := &File{
		ID:           fileID,
		AccountID:    account,
		FolderID:     folderID,
		Name:         name,
		MIME:         files.MIMEOf(name),
		Size:         actual,
		Uploader:     uploader,
		UploaderRole: role,
		CreatedAt:    nowMS,
		UpdatedAt:    nowMS,
	}
	err = s.repo.WithinTx(ctx, func(tx Tx) error {
		if folderID != nil {
			folder, getErr := tx.GetFolder(ctx, account, *folderID)
			if getErr != nil {
				return fmt.Errorf("drive: 事务内复查目标文件夹: %w", getErr)
			}
			if folder == nil {
				return notFound(ResourceFolder, ReasonMissing)
			}
		}
		used, usedErr := tx.UsedBytes(ctx, account)
		if usedErr != nil {
			return fmt.Errorf("drive: 事务内读取网盘用量: %w", usedErr)
		}
		if used+actual > s.cfg.QuotaBytes {
			return &QuotaError{Scope: ScopeDrive, UsedBytes: used, QuotaBytes: s.cfg.QuotaBytes}
		}
		if insertErr := tx.InsertFile(ctx, file); insertErr != nil {
			return fmt.Errorf("drive: 写入网盘文件元数据: %w", insertErr)
		}
		return nil
	})
	if err != nil {
		if removeErr := removeFile(finalPath); removeErr != nil {
			s.log.Warn("网盘上传补偿删除失败（留待对账回收）", "file_id", fileID, "err", removeErr)
		}
		return nil, Usage{}, err
	}

	usage, usageErr := s.Usage(ctx, account)
	if usageErr != nil {
		s.log.Warn("上传后读取网盘用量失败", "account", account, "err", usageErr)
		usage = Usage{
			UsedBytes:  fastUsage.UsedBytes + actual,
			QuotaBytes: s.cfg.QuotaBytes,
			FileCount:  fastUsage.FileCount + 1,
		}
	}
	return file, usage, nil
}

// Download 校验下载授权并返回字节路径（S5 §3.6/§5.7）：
// 属主账号放行；被任意消息以 {kind:"drive"} 分享且请求者是消息所在会话当前成员放行；
// 其余一律 404 not_found（不泄露存在性）。「行在、blob 丢」自愈删行并 404。
func (s *Service) Download(ctx context.Context, requesterAccountID, fileID string) (*Download, error) {
	requester := strings.TrimSpace(requesterAccountID)
	if requester == "" || !files.ValidID(fileID) {
		return nil, notFound(ResourceFile, ReasonMissing)
	}
	file, err := s.repo.GetFileByID(ctx, fileID)
	if err != nil {
		return nil, fmt.Errorf("drive: 读取网盘文件: %w", err)
	}
	if file == nil {
		return nil, notFound(ResourceFile, ReasonMissing)
	}

	allowed := file.AccountID == requester
	if !allowed {
		member, memberErr := s.repo.SharedConversationMember(ctx, file.ID, requester)
		if memberErr != nil {
			return nil, fmt.Errorf("drive: 校验分享会话成员: %w", memberErr)
		}
		allowed = member
	}
	if !allowed {
		return nil, notFound(ResourceFile, ReasonMissing)
	}

	// 元数据被手改导致路径不可信时按不存在处理并自愈删行（草案 §9.1 路径安全）。
	if !accountDirPattern.MatchString(file.AccountID) || !files.ValidID(file.ID) {
		s.forgetFile(ctx, file)
		return nil, notFound(ResourceFile, ReasonMissing)
	}

	blobPath := s.dirs.filePath(file.AccountID, file.ID)
	info, statErr := os.Stat(blobPath)
	if statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			s.forgetFile(ctx, file)
			return nil, notFound(ResourceFile, ReasonDeleted)
		}
		return nil, fmt.Errorf("drive: 读取网盘文件字节: %w", statErr)
	}
	if info.IsDir() {
		s.forgetFile(ctx, file)
		return nil, notFound(ResourceFile, ReasonMissing)
	}
	if info.Size() != file.Size {
		s.log.Warn("网盘文件字节数与元数据不一致（按磁盘实际值返回）",
			"file_id", file.ID, "meta_size", file.Size, "disk_size", info.Size())
	}
	return &Download{File: file, Path: blobPath, Size: info.Size()}, nil
}

// UpdateFile 改名/移动网盘文件（只更新显式字段；folderId:null=根）。
func (s *Service) UpdateFile(
	ctx context.Context,
	accountID, fileID string,
	patch FilePatch,
) (*File, error) {
	account, err := s.accountName(accountID)
	if err != nil {
		return nil, err
	}
	if !files.ValidID(fileID) {
		return nil, notFound(ResourceFile, ReasonMissing)
	}
	if patch.Name != nil {
		raw := files.DecodeFileName(*patch.Name)
		if strings.TrimSpace(raw) == "" {
			return nil, &InvalidRequestError{Field: "name", Reason: ReasonMissingFileName}
		}
		name := files.SanitizeFileName(raw)
		patch.Name = &name
	}
	if patch.FolderIDSet {
		patch.FolderID = normalizeIDPtr(patch.FolderID)
		if patch.FolderID != nil && !files.ValidID(*patch.FolderID) {
			return nil, notFound(ResourceFolder, ReasonMissing)
		}
	}

	var updated *File
	err = s.repo.WithinTx(ctx, func(tx Tx) error {
		current, getErr := tx.GetFile(ctx, account, fileID)
		if getErr != nil {
			return fmt.Errorf("drive: 事务内读取网盘文件: %w", getErr)
		}
		if current == nil {
			return notFound(ResourceFile, ReasonMissing)
		}
		if patch.FolderIDSet && patch.FolderID != nil {
			folder, folderErr := tx.GetFolder(ctx, account, *patch.FolderID)
			if folderErr != nil {
				return fmt.Errorf("drive: 事务内读取目标文件夹: %w", folderErr)
			}
			if folder == nil {
				return notFound(ResourceFolder, ReasonMissing)
			}
		}
		if updateErr := tx.UpdateFile(ctx, account, current.ID, patch, s.now().UnixMilli()); updateErr != nil {
			return fmt.Errorf("drive: 更新网盘文件: %w", updateErr)
		}
		reloaded, reloadErr := tx.GetFile(ctx, account, current.ID)
		if reloadErr != nil {
			return fmt.Errorf("drive: 事务内回读网盘文件: %w", reloadErr)
		}
		if reloaded == nil {
			return notFound(ResourceFile, ReasonMissing)
		}
		updated = reloaded
		return nil
	})
	if err != nil {
		return nil, err
	}
	return updated, nil
}

// DeleteFile 删除网盘文件（先删行 → 提交 → 删字节；属主删除后接收方下载 404，S5 §4.6）。
func (s *Service) DeleteFile(ctx context.Context, accountID, fileID string) error {
	account, err := s.accountName(accountID)
	if err != nil {
		return err
	}
	if !files.ValidID(fileID) {
		return notFound(ResourceFile, ReasonMissing)
	}
	file, err := s.repo.GetFile(ctx, account, fileID)
	if err != nil {
		return fmt.Errorf("drive: 读取网盘文件: %w", err)
	}
	if file == nil {
		return notFound(ResourceFile, ReasonMissing)
	}

	err = s.repo.WithinTx(ctx, func(tx Tx) error {
		deleted, deleteErr := tx.DeleteFile(ctx, account, fileID)
		if deleteErr != nil {
			return fmt.Errorf("drive: 删除网盘文件行: %w", deleteErr)
		}
		if !deleted {
			return notFound(ResourceFile, ReasonMissing)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if removeErr := removeFile(s.dirs.filePath(account, file.ID)); removeErr != nil {
		s.log.Warn("删除网盘文件字节失败（留待对账回收）", "file_id", file.ID, "err", removeErr)
	}
	s.dirs.pruneEmptyAccountDir(account)
	return nil
}

// Import 把本账号聊天附件复制为新的网盘文件（草案 §9.3、S5 §4.5）：
// 源生命周期不变、不产生消息；新文件计入网盘配额；file.id ≠ sourceAttachmentId。
func (s *Service) Import(ctx context.Context, in ImportInput) (*File, Usage, error) {
	if s.sources == nil {
		return nil, Usage{}, errors.New("drive: 未注入聊天附件源，无法 import")
	}
	account, err := s.accountName(in.AccountID)
	if err != nil {
		return nil, Usage{}, err
	}
	role, err := normalizeUploaderRole(in.UploaderRole)
	if err != nil {
		return nil, Usage{}, err
	}
	uploader := strings.TrimSpace(in.UploaderID)
	if uploader == "" {
		uploader = account
	}
	if !files.ValidID(in.SourceAttachmentID) {
		return nil, Usage{}, notFound(ResourceAttachment, ReasonMissing)
	}
	folderID := normalizeIDPtr(in.FolderID)
	if folderID != nil && !files.ValidID(*folderID) {
		return nil, Usage{}, notFound(ResourceFolder, ReasonMissing)
	}

	source, reader, err := s.sources.OpenChatAttachment(ctx, account, in.SourceAttachmentID)
	if err != nil {
		if errors.Is(err, ErrSourceNotFound) {
			return nil, Usage{}, notFound(ResourceAttachment, ReasonMissing)
		}
		return nil, Usage{}, fmt.Errorf("drive: 打开聊天附件源: %w", err)
	}
	defer func() { _ = reader.Close() }()

	declared := source.Size
	if declared < 0 {
		return nil, Usage{}, errors.New("drive: 聊天附件源大小非法")
	}
	if declared > s.cfg.FileMaxBytes {
		return nil, Usage{}, &TooLargeError{LimitBytes: s.cfg.FileMaxBytes}
	}

	if folderID != nil {
		folder, getErr := s.repo.GetFolder(ctx, account, *folderID)
		if getErr != nil {
			return nil, Usage{}, fmt.Errorf("drive: 读取目标文件夹: %w", getErr)
		}
		if folder == nil {
			return nil, Usage{}, notFound(ResourceFolder, ReasonMissing)
		}
	}
	fastUsage, err := s.repo.Usage(ctx, account)
	if err != nil {
		return nil, Usage{}, fmt.Errorf("drive: 读取网盘用量: %w", err)
	}
	if fastUsage.UsedBytes+declared > s.cfg.QuotaBytes {
		return nil, Usage{}, &QuotaError{
			Scope:      ScopeDrive,
			UsedBytes:  fastUsage.UsedBytes,
			QuotaBytes: s.cfg.QuotaBytes,
		}
	}

	fileID, err := files.NewID()
	if err != nil {
		return nil, Usage{}, err
	}
	partPath := s.dirs.partPath(fileID)
	actual, err := writePart(partPath, reader, declared)
	if err != nil {
		// 源字节与元数据不一致属服务端数据问题（500），不是请求非法。
		var invalid *InvalidRequestError
		if errors.As(err, &invalid) {
			return nil, Usage{}, fmt.Errorf("drive: import 源字节数与元数据不一致: %w", err)
		}
		return nil, Usage{}, err
	}
	finalPath := s.dirs.filePath(account, fileID)
	if err := commitPart(partPath, finalPath); err != nil {
		return nil, Usage{}, err
	}

	name := files.SanitizeFileName(source.Name)
	mime := strings.TrimSpace(source.MIME)
	if mime == "" {
		mime = files.MIMEOf(name)
	}
	nowMS := s.now().UnixMilli()
	file := &File{
		ID:           fileID,
		AccountID:    account,
		FolderID:     folderID,
		Name:         name,
		MIME:         mime,
		Size:         actual,
		Uploader:     uploader,
		UploaderRole: role,
		CreatedAt:    nowMS,
		UpdatedAt:    nowMS,
	}
	err = s.repo.WithinTx(ctx, func(tx Tx) error {
		if folderID != nil {
			folder, getErr := tx.GetFolder(ctx, account, *folderID)
			if getErr != nil {
				return fmt.Errorf("drive: 事务内复查目标文件夹: %w", getErr)
			}
			if folder == nil {
				return notFound(ResourceFolder, ReasonMissing)
			}
		}
		used, usedErr := tx.UsedBytes(ctx, account)
		if usedErr != nil {
			return fmt.Errorf("drive: 事务内读取网盘用量: %w", usedErr)
		}
		if used+actual > s.cfg.QuotaBytes {
			return &QuotaError{Scope: ScopeDrive, UsedBytes: used, QuotaBytes: s.cfg.QuotaBytes}
		}
		if insertErr := tx.InsertFile(ctx, file); insertErr != nil {
			return fmt.Errorf("drive: 写入网盘文件元数据: %w", insertErr)
		}
		return nil
	})
	if err != nil {
		if removeErr := removeFile(finalPath); removeErr != nil {
			s.log.Warn("import 补偿删除失败（留待对账回收）", "file_id", fileID, "err", removeErr)
		}
		return nil, Usage{}, err
	}

	usage, usageErr := s.Usage(ctx, account)
	if usageErr != nil {
		s.log.Warn("import 后读取网盘用量失败", "account", account, "err", usageErr)
		usage = Usage{
			UsedBytes:  fastUsage.UsedBytes + actual,
			QuotaBytes: s.cfg.QuotaBytes,
			FileCount:  fastUsage.FileCount + 1,
		}
	}
	return file, usage, nil
}

// BindDrive 在消息写事务内记录「消息 → 网盘文件」分享引用（草案 §9.3）：
// 只校验属主并写 message_attachments 行；不复制字节、不改文件生命周期、不占接收方配额。
//
// 集成说明：P1-B2G3 的消息域（internal/domain 的 AppendMessage + internal/store 的
// GetDriveAttachment/引用行写入）已实现等价的分享校验与引用写入；本方法供需要域封装
// 的调用方使用，集成时由 lead 二选一（语义与 S2 §6.1 一致：属主校验 + 同事务写引用行）。
func (s *Service) BindDrive(
	ctx context.Context,
	tx Tx,
	ownerAccountID, fileID, messageID, conversationID string,
	position int,
) (*File, error) {
	owner := strings.TrimSpace(ownerAccountID)
	if owner == "" {
		return nil, notFound(ResourceFile, ReasonMissing)
	}
	if !files.ValidID(fileID) {
		return nil, &InvalidRequestError{Field: "attachments", Reason: ReasonInvalidAttachmentID}
	}
	if position < 0 || position > 9 {
		return nil, &InvalidRequestError{Field: "attachments", Reason: ReasonInvalidPosition}
	}
	file, err := tx.GetFile(ctx, owner, fileID)
	if err != nil {
		return nil, fmt.Errorf("drive: 事务内读取分享文件: %w", err)
	}
	if file == nil {
		return nil, notFound(ResourceFile, ReasonMissing)
	}
	if err := tx.InsertMessageAttachment(ctx, KindDrive, fileID, messageID, conversationID, position); err != nil {
		return nil, fmt.Errorf("drive: 写网盘分享引用行: %w", err)
	}
	return file, nil
}

// accountName 校验账号 id 可安全用于磁盘目录（v3 drive.js:34 白名单，防路径穿越）。
func (s *Service) accountName(accountID string) (string, error) {
	account := strings.TrimSpace(accountID)
	if account == "" {
		return "", &InvalidRequestError{Field: "Authorization", Reason: ReasonMissingOwner}
	}
	if !accountDirPattern.MatchString(account) {
		return "", &InvalidRequestError{Field: "accountId", Reason: ReasonInvalidAccountID}
	}
	return account, nil
}

// normalizeLimit 校验并补齐列表条数（0=默认；越界 → 400 invalid_limit）。
func (s *Service) normalizeLimit(limit int) (int, error) {
	if limit == 0 {
		return s.cfg.DefaultListLimit, nil
	}
	if limit < 1 || limit > s.cfg.MaxListLimit {
		return 0, &InvalidLimitError{Max: s.cfg.MaxListLimit}
	}
	return limit, nil
}

// folderViews 给一批文件夹补直属文件数。
func (s *Service) folderViews(ctx context.Context, accountID string, folders []Folder) ([]FolderWithCount, error) {
	views := make([]FolderWithCount, 0, len(folders))
	if len(folders) == 0 {
		return views, nil
	}
	folderIDs := make([]string, 0, len(folders))
	for _, folder := range folders {
		folderIDs = append(folderIDs, folder.ID)
	}
	counts, err := s.repo.FolderFileCounts(ctx, accountID, folderIDs)
	if err != nil {
		return nil, fmt.Errorf("drive: 统计文件夹文件数: %w", err)
	}
	for _, folder := range folders {
		views = append(views, FolderWithCount{Folder: folder, FileCount: counts[folder.ID]})
	}
	return views, nil
}

// folderView 给单个文件夹补直属文件数。
func (s *Service) folderView(ctx context.Context, accountID string, folder *Folder) (*FolderWithCount, error) {
	counts, err := s.repo.FolderFileCounts(ctx, accountID, []string{folder.ID})
	if err != nil {
		return nil, fmt.Errorf("drive: 统计文件夹文件数: %w", err)
	}
	return &FolderWithCount{Folder: *folder, FileCount: counts[folder.ID]}, nil
}

// forgetFile 自愈删除一行元数据（blob 丢失/元数据被手改；失败只记日志）。
func (s *Service) forgetFile(ctx context.Context, file *File) {
	if file == nil {
		return
	}
	err := s.repo.WithinTx(ctx, func(tx Tx) error {
		_, deleteErr := tx.DeleteFile(ctx, file.AccountID, file.ID)
		return deleteErr
	})
	if err != nil {
		s.log.Warn("网盘文件自愈删除失败", "file_id", file.ID, "err", err)
	}
}

// ensureFolderNoCycle 沿目标父文件夹的父链上溯，发现 folderID 即成环返回 400 folder_cycle。
func ensureFolderNoCycle(ctx context.Context, tx Tx, accountID, folderID string, target *Folder) error {
	current := target
	for steps := 0; current != nil && steps < folderCycleScanLimit; steps++ {
		if current.ID == folderID {
			return &InvalidRequestError{Field: "parentId", Reason: ReasonFolderCycle}
		}
		if current.ParentID == nil {
			return nil
		}
		next, err := tx.GetFolder(ctx, accountID, *current.ParentID)
		if err != nil {
			return fmt.Errorf("drive: 防环遍历父链: %w", err)
		}
		current = next
	}
	return nil
}

// normalizeFolderName 校验文件夹名（1–100 Unicode 字符、禁控制字符，草案 §9.1）。
func normalizeFolderName(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	if name == "" || runeCount(name) > MaxFolderNameRunes || hasControlRune(name) {
		return "", &InvalidRequestError{Field: "name", Reason: ReasonInvalidName}
	}
	return name, nil
}

// normalizeUploaderRole 校验 uploaderRole（空=app；只允许 app/harness）。
func normalizeUploaderRole(role string) (string, error) {
	normalized := strings.ToLower(strings.TrimSpace(role))
	if normalized == "" {
		return UploaderRoleApp, nil
	}
	if normalized != UploaderRoleApp && normalized != UploaderRoleHarness {
		return "", &InvalidRequestError{Field: "uploaderRole", Reason: ReasonInvalidUploaderRole}
	}
	return normalized, nil
}

// normalizeIDPtr 归一化可选 id 参数：nil/空串 → nil（根），否则去空格。
func normalizeIDPtr(value *string) *string {
	if value == nil {
		return nil
	}
	trimmed := strings.TrimSpace(*value)
	if trimmed == "" {
		return nil
	}
	return &trimmed
}

// runeCount 返回 Unicode 码点个数。
func runeCount(value string) int {
	count := 0
	for range value {
		count++
	}
	return count
}

// hasControlRune 判断是否含控制字符（文件夹名禁止，S5 §4.3）。
func hasControlRune(value string) bool {
	for _, char := range value {
		if char < 0x20 || char == 0x7f {
			return true
		}
	}
	return false
}
