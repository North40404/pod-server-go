// 本文件是附件的磁盘布局与落盘原语（S5 §2/§3.1）：
//
//	dataDir/files/<id>        聊天附件最终字节
//	dataDir/buffer/<id>.part  接收中的临时文件（启动/定时清扫；不入备份）
//
// 路径只由本包生成的 32 位小写 hex id 拼出；调用方传入的 id 在拼接前必须 ValidID 校验，
// 否则可能借 "../" 逃出 dataDir（草案 §9.1 路径安全）。
package files

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
)

// idLength 是文件 id 的字符长度（16 随机字节的 hex）。
const idLength = 32

// hexIDPattern 是文件 id 的权威形状：32 位小写十六进制（草案 §9.1）。
var hexIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

// partSuffix 是接收中临时文件的后缀（S5 §2：buffer/<tmp>.part）。
const partSuffix = ".part"

// ValidID 判断 id 是否是合法的 32 位小写 hex 文件 id。
func ValidID(id string) bool {
	return len(id) == idLength && hexIDPattern.MatchString(id)
}

// NewID 生成 16 字节加密随机 id 并编码为 32 位小写 hex。
func NewID() (string, error) {
	var buffer [16]byte
	if _, err := rand.Read(buffer[:]); err != nil {
		return "", fmt.Errorf("files: 生成文件 id: %w", err)
	}
	return hex.EncodeToString(buffer[:]), nil
}

// paths 是附件字节区在 dataDir 下的两个根目录。
type paths struct {
	// root 是 dataDir。
	root string
	// filesDir 是 dataDir/files。
	filesDir string
	// bufferDir 是 dataDir/buffer。
	bufferDir string
}

// newPaths 由 dataDir 推导附件目录布局。
func newPaths(dataDir string) paths {
	root := filepath.Clean(dataDir)
	return paths{
		root:      root,
		filesDir:  filepath.Join(root, "files"),
		bufferDir: filepath.Join(root, "buffer"),
	}
}

// ensure 创建附件字节目录（0700）；可重复调用。
func (p paths) ensure() error {
	for _, dir := range []string{p.filesDir, p.bufferDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("files: 创建目录 %s: %w", dir, err)
		}
	}
	return nil
}

// attachmentPath 返回附件最终路径 dataDir/files/<id>；调用方必须已校验 id。
func (p paths) attachmentPath(id string) string {
	return filepath.Join(p.filesDir, id)
}

// partPath 返回接收中临时文件路径 dataDir/buffer/<id>.part；调用方必须已校验 id。
func (p paths) partPath(id string) string {
	return filepath.Join(p.bufferDir, id+partSuffix)
}

// writePart 把 body 精确接收 declared 字节到 partPath（O_EXCL 创建，0600）：
//
//   - 实收 > declared（协议异常/同名残留）→ 删除临时文件并返回 invalid_request
//     （details.reason=content_length_mismatch）；
//   - 实收 < declared（连接中断）→ 同样删除临时文件并返回 invalid_request；
//   - 写盘/fsync 失败 → 删除临时文件并返回底层错误（handler 映射 500 internal）。
//
// 返回值为实收字节数（成功时等于 declared）。
func writePart(partPath string, body io.Reader, declared int64) (int64, error) {
	if declared < 0 {
		return 0, &InvalidRequestError{Field: "Content-Length", Reason: ReasonContentLengthRequired}
	}

	file, err := os.OpenFile(partPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			// 32 位随机 id 撞名几乎不可能；出现即视作内部错误，交给上层日志。
			return 0, fmt.Errorf("files: 临时文件已存在: %w", err)
		}
		return 0, fmt.Errorf("files: 创建临时文件: %w", err)
	}

	cleanup := func() {
		_ = file.Close()
		_ = os.Remove(partPath)
	}

	// 多读 1 字节用于探测「实际字节比声明多」的协议异常。
	written, copyErr := io.Copy(file, io.LimitReader(body, declared+1))
	if copyErr != nil {
		cleanup()
		return written, fmt.Errorf("files: 接收上传字节: %w", copyErr)
	}
	if written != declared {
		cleanup()
		return written, &InvalidRequestError{Field: "body", Reason: ReasonContentLengthMismatch}
	}
	if err := file.Sync(); err != nil {
		cleanup()
		return written, fmt.Errorf("files: fsync 临时文件: %w", err)
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(partPath)
		return written, fmt.Errorf("files: 关闭临时文件: %w", err)
	}
	return written, nil
}

// commitPart 把 .part 原子 rename 到最终路径，并尽力 fsync 目标目录：
//
//   - rename 失败 → 删除临时文件并返回底层错误（不留残渣）；
//   - 目录 fsync 失败只忽略：Windows 不支持对目录 Sync，且 rename 在同分区已保证
//     崩溃后要么旧名要么新名（S5 §3.1 步 7 的「可选 fsync(dir)」）。
func commitPart(partPath, finalPath string) error {
	if err := os.MkdirAll(filepath.Dir(finalPath), 0o700); err != nil {
		_ = os.Remove(partPath)
		return fmt.Errorf("files: 创建目标目录: %w", err)
	}
	if err := os.Rename(partPath, finalPath); err != nil {
		_ = os.Remove(partPath)
		return fmt.Errorf("files: 落盘 rename 失败: %w", err)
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
