// 本文件是网盘的磁盘布局与落盘原语（S5 §4.1/§4.2）：
//
//	dataDir/drive/<accountId>/<id>  网盘文件最终字节（账号目录隔离）
//	dataDir/buffer/<id>.part        接收中临时文件（与聊天附件共用 buffer 目录）
//
// 账号目录名只允许 [A-Za-z0-9_-]（沿用 v3 drive.js:34 白名单，防止元数据被手改后
// 借 "../" 逃出 dataDir）；文件 id 必须是 32 位小写 hex。文件名/文件夹名永不入路径。
package drive

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
)

// partSuffix 是接收中临时文件的后缀（与 files 包一致，S5 §2）。
const partSuffix = ".part"

// accountDirPattern 是账号目录名白名单（服务端账号 id 为 u{n}，但绝不信任元数据）。
var accountDirPattern = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// paths 是网盘字节区在 dataDir 下的布局。
type paths struct {
	// root 是 dataDir。
	root string
	// driveDir 是 dataDir/drive（账号子目录的父目录）。
	driveDir string
	// bufferDir 是 dataDir/buffer（与聊天附件共用的临时目录）。
	bufferDir string
}

// newPaths 由 dataDir 推导网盘目录布局。
func newPaths(dataDir string) paths {
	root := filepath.Clean(dataDir)
	return paths{
		root:      root,
		driveDir:  filepath.Join(root, "drive"),
		bufferDir: filepath.Join(root, "buffer"),
	}
}

// ensure 创建 drive/ 与 buffer/ 目录（0700）；可重复调用。
func (p paths) ensure() error {
	for _, dir := range []string{p.driveDir, p.bufferDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("drive: 创建目录 %s: %w", dir, err)
		}
	}
	return nil
}

// accountDir 返回账号字节目录 dataDir/drive/<accountId>；调用方必须已用
// accountDirPattern 校验账号 id。
func (p paths) accountDir(accountID string) string {
	return filepath.Join(p.driveDir, accountID)
}

// filePath 返回网盘文件最终路径；调用方必须已校验账号 id 与文件 id。
func (p paths) filePath(accountID, fileID string) string {
	return filepath.Join(p.accountDir(accountID), fileID)
}

// partPath 返回接收中临时文件路径 dataDir/buffer/<id>.part；调用方必须已校验 id。
func (p paths) partPath(fileID string) string {
	return filepath.Join(p.bufferDir, fileID+partSuffix)
}

// writePart 把 body 精确接收 declared 字节到 partPath（O_EXCL，0600），语义与
// files/path.go 的 writePart 一致（S5 共用的「.part → fsync → rename」原语）：
// 实收字节与声明值不一致时删除临时文件并返回 400 invalid_request。
func writePart(partPath string, body io.Reader, declared int64) (int64, error) {
	if declared < 0 {
		return 0, &InvalidRequestError{Field: "Content-Length", Reason: ReasonContentLengthRequired}
	}
	file, err := os.OpenFile(partPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return 0, fmt.Errorf("drive: 创建临时文件: %w", err)
	}
	cleanup := func() {
		_ = file.Close()
		_ = os.Remove(partPath)
	}

	written, copyErr := io.Copy(file, io.LimitReader(body, declared+1))
	if copyErr != nil {
		cleanup()
		return written, fmt.Errorf("drive: 接收上传字节: %w", copyErr)
	}
	if written != declared {
		cleanup()
		return written, &InvalidRequestError{Field: "body", Reason: ReasonContentLengthMismatch}
	}
	if err := file.Sync(); err != nil {
		cleanup()
		return written, fmt.Errorf("drive: fsync 临时文件: %w", err)
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(partPath)
		return written, fmt.Errorf("drive: 关闭临时文件: %w", err)
	}
	return written, nil
}

// commitPart 把 .part 原子 rename 到最终路径，并尽力 fsync 目标目录（Windows 目录
// Sync 不支持，忽略失败；rename 同分区已保证崩溃后要么旧名要么新名）。
func commitPart(partPath, finalPath string) error {
	if err := os.MkdirAll(filepath.Dir(finalPath), 0o700); err != nil {
		_ = os.Remove(partPath)
		return fmt.Errorf("drive: 创建账号目录: %w", err)
	}
	if err := os.Rename(partPath, finalPath); err != nil {
		_ = os.Remove(partPath)
		return fmt.Errorf("drive: 落盘 rename 失败: %w", err)
	}
	if dir, err := os.Open(filepath.Dir(finalPath)); err == nil {
		_ = dir.Sync()
		_ = dir.Close()
	}
	return nil
}

// removeFile 删除单个 blob；文件不存在视为成功，其它错误原样返回。
func removeFile(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// pruneEmptyAccountDir 尽力删除空账号目录（非空/不存在时忽略，S5 §4.3）。
func (p paths) pruneEmptyAccountDir(accountID string) {
	_ = os.Remove(p.accountDir(accountID))
}
