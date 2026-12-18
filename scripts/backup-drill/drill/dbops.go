// 本文件是备份/恢复演练的数据面助手：
//   - 在线库快照：调用生产实现 store.DB.BackupTo（VACUUM INTO），失败时回退 sqlite3 CLI（同一条 SQL）；
//   - 目录/字节树拷贝、sha256 清单；
//   - 用独立 sqlite3 CLI（3.53.x）做 integrity_check / user_version / 行数 / blob 引用读取，
//     与 Go 驱动交叉验证（避免「同一实现自证」）；
//   - agents 表 seed（P1 尚无 agent 创建端点，dm_agent 会话需要先有 agent 行）。
package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"pod-server-go/internal/store"
)

// dbFileName 必须与 internal/store 的库名一致（S2 §9: pod-server.sqlite）。
const dbFileName = "pod-server.sqlite"

// blobRef 是 DB 行引用的一条 blob（恢复后必须存在且大小一致）。
type blobRef struct {
	Kind    string // chat | drive
	ID      string
	RelPath string // 相对 dataDir 的路径：files/<id> 或 drive/<accountId>/<id>
	Size    int64
}

// sha256Sum 计算字节切片 sha256。
func sha256Sum(data []byte) [32]byte { return sha256.Sum256(data) }

// fileSHA256 计算文件 sha256（小写 hex）。
func fileSHA256(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer func() { _ = file.Close() }()
	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", hash.Sum(nil)), nil
}

// fileSize 返回常规文件大小；不存在返回 0。
func fileSize(path string) int64 {
	info, err := os.Stat(path)
	if err != nil || info.IsDir() {
		return 0
	}
	return info.Size()
}

// exists 判断路径是否存在。
func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// copyFile 复制单个文件（调用方保证父目录存在）。
func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

// copyTree 递归复制目录；src 不存在时视为空目录（不报错）。
func copyTree(src, dst string) error {
	info, err := os.Stat(src)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("copyTree: %s 不是目录", src)
	}
	return filepath.Walk(src, func(path string, walkInfo os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		relative, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, relative)
		if walkInfo.IsDir() {
			return os.MkdirAll(target, 0o700)
		}
		if !walkInfo.Mode().IsRegular() {
			return nil // 忽略非常规文件（演练数据不应出现）
		}
		return copyFile(path, target)
	})
}

// copyBlobTrees 复制 dataDir 下的字节树（files/、drive/），对应 S5「先 DB 快照、后字节增量」的第二步。
func copyBlobTrees(sourceDataDir, targetDataDir string) error {
	for _, name := range []string{"files", "drive"} {
		if err := copyTree(filepath.Join(sourceDataDir, name), filepath.Join(targetDataDir, name)); err != nil {
			return fmt.Errorf("复制 %s/ 失败: %w", name, err)
		}
	}
	return nil
}

// inventoryBlobs 遍历字节树，返回全部 blob 的路径/大小/sha256（用于基线取证）。
func inventoryBlobs(dataDir string) ([]BlobInfo, error) {
	var blobs []BlobInfo
	filesDir := filepath.Join(dataDir, "files")
	driveDir := filepath.Join(dataDir, "drive")
	err := filepath.Walk(filesDir, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			if errors.Is(walkErr, os.ErrNotExist) {
				return nil
			}
			return walkErr
		}
		if info.IsDir() {
			return nil
		}
		sha, err := fileSHA256(path)
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(dataDir, path)
		if err != nil {
			return err
		}
		blobs = append(blobs, BlobInfo{Kind: "chat", ID: info.Name(), RelPath: relative, Size: info.Size(), SHA256: sha})
		return nil
	})
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	err = filepath.Walk(driveDir, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			if errors.Is(walkErr, os.ErrNotExist) {
				return nil
			}
			return walkErr
		}
		if info.IsDir() {
			return nil
		}
		sha, err := fileSHA256(path)
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(dataDir, path)
		if err != nil {
			return err
		}
		blobs = append(blobs, BlobInfo{Kind: "drive", ID: info.Name(), RelPath: relative, Size: info.Size(), SHA256: sha})
		return nil
	})
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return blobs, nil
}

// ---------------------------------------------------------------------------
// 在线库快照（生产实现 store.BackupTo）
// ---------------------------------------------------------------------------

// onlineBackupTo 用 store.BackupTo（VACUUM INTO）把运行中的库快照到 destDir/pod-server.sqlite。
// 返回快照方法与耗时；store 打不开时回退 sqlite3 CLI 的 VACUUM INTO（同一 SQL，记录降级）。
func onlineBackupTo(sourceDataDir, destDir, sqlite3Path string) (method string, duration time.Duration, err error) {
	if err := os.MkdirAll(destDir, 0o700); err != nil {
		return "", 0, fmt.Errorf("创建快照目录 %s: %w", destDir, err)
	}
	target := filepath.Join(destDir, dbFileName)
	_ = os.Remove(target)
	_ = os.Remove(target + ".tmp")

	db, openErr := store.Open(sourceDataDir, store.Options{MaxOpenConns: 2, MaxIdleConns: 2})
	if openErr == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		started := time.Now()
		backupErr := db.BackupTo(ctx, target)
		duration = time.Since(started)
		cancel()
		_ = db.Close()
		if backupErr == nil {
			return "store.BackupTo (VACUUM INTO)", duration, nil
		}
		_ = os.Remove(target)
	} else {
		_ = os.Remove(target)
	}

	// 回退：sqlite3 CLI 执行同一条 VACUUM INTO（任务书允许的辅助路径）。
	started := time.Now()
	sqlText := "VACUUM INTO '" + escapeSQLText(target) + "';"
	if _, cliErr := sqlite3Query(sqlite3Path, filepath.Join(sourceDataDir, dbFileName), sqlText); cliErr != nil {
		return "", time.Since(started), fmt.Errorf("在线快照失败（store.BackupTo 与 sqlite3 VACUUM INTO 均失败）: %w", cliErr)
	}
	return "sqlite3 CLI VACUUM INTO（store.BackupTo 不可用，降级）", time.Since(started), nil
}

// escapeSQLText 转义 SQL 字符串字面量中的单引号（路径含单引号时使用）。
func escapeSQLText(value string) string {
	return strings.ReplaceAll(value, "'", "''")
}

// ---------------------------------------------------------------------------
// agents seed（P1 无 agent 创建端点）
// ---------------------------------------------------------------------------

// seedAgent 直接向 agents 表插入一行（owner=演练账号），使 POST /conversations dm_agent 有对象可引用。
//
// 说明：P1-B2 还没有 agent/harness 的创建或 attach 端点（P5 才完整），dm_agent 会话是消息/附件演练的
// 必要条件；这里用独立 SQLite 连接写一行数据，不经过业务代码（与 loadtest 造数口径一致）。
func seedAgent(dbPath, accountID, agentID, name string) error {
	dsn := "file:" + filepath.ToSlash(dbPath) +
		"?_pragma=busy_timeout(5000)" +
		"&_pragma=journal_mode(WAL)" +
		"&_pragma=synchronous(NORMAL)" +
		"&_pragma=foreign_keys(1)"
	raw, err := sql.Open("sqlite", dsn)
	if err != nil {
		return fmt.Errorf("打开 agents 写入连接失败: %w", err)
	}
	defer func() { _ = raw.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	tx, err := raw.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("开始 agents 事务失败: %w", err)
	}
	now := time.Now().UnixMilli()
	if _, err := tx.ExecContext(ctx, `
INSERT INTO agents (id, owner_account_id, name, avatar, visibility, created_at, updated_at, deleted_at)
VALUES (?, ?, ?, '', 'private', ?, ?, NULL)`, agentID, accountID, name, now, now); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("插入 agent %s 失败: %w", agentID, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("提交 agents 事务失败: %w", err)
	}
	// 号段与 schema 种子保持一致（当前无 agent 写路径，仅数据卫生）。
	_, _ = raw.ExecContext(ctx,
		`UPDATE id_sequences SET next_value = ? WHERE name = 'agent' AND next_value <= ?`, 2, 1)
	return nil
}

// ---------------------------------------------------------------------------
// sqlite3 CLI（独立校验）
// ---------------------------------------------------------------------------

// sqlite3Version 返回 sqlite3 CLI 的版本行。
func sqlite3Version(sqlite3Path string) (string, error) {
	out, err := exec.Command(sqlite3Path, "--version").CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("读取 sqlite3 版本失败: %w", err)
	}
	return strings.TrimSpace(string(out)), nil
}

// sqlite3Query 执行一条 SQL 并返回非空输出行（-noheader + "|" 分隔）。
//
// 注意：只用于只读校验（integrity_check/user_version/行数/blob 引用）与在线快照降级，
// 不用于写入业务数据。
func sqlite3Query(sqlite3Path, dbPath, sqlText string) ([]string, error) {
	cmd := exec.Command(sqlite3Path, "-noheader", "-separator", "|", dbPath, sqlText)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("sqlite3 执行失败: %v; output=%s", err, truncate(string(out), 600))
	}
	text := strings.TrimRight(string(out), "\r\n")
	if strings.TrimSpace(text) == "" {
		return nil, nil
	}
	lines := strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n")
	return lines, nil
}

// sqlite3Scalar 执行返回单值的查询。
func sqlite3Scalar(sqlite3Path, dbPath, sqlText string) (string, error) {
	lines, err := sqlite3Query(sqlite3Path, dbPath, sqlText)
	if err != nil {
		return "", err
	}
	if len(lines) == 0 {
		return "", nil
	}
	return strings.TrimSpace(lines[0]), nil
}

// dbIntegrity 执行 PRAGMA integrity_check，返回结果（正常为 "ok"）。
func dbIntegrity(sqlite3Path, dbPath string) (string, error) {
	lines, err := sqlite3Query(sqlite3Path, dbPath, "PRAGMA integrity_check;")
	if err != nil {
		return "", err
	}
	return strings.Join(lines, "; "), nil
}

// dbUserVersion 读取 PRAGMA user_version。
func dbUserVersion(sqlite3Path, dbPath string) (int, error) {
	value, err := sqlite3Scalar(sqlite3Path, dbPath, "PRAGMA user_version;")
	if err != nil {
		return 0, err
	}
	version, err := strconv.Atoi(strings.TrimSpace(value))
	if err != nil {
		return 0, fmt.Errorf("解析 user_version=%q 失败: %w", value, err)
	}
	return version, nil
}

// countsSQL 汇总演练关心的关键行数/字节数（key|value 形式，key 固定）。
const countsSQL = `SELECT 'accounts', (SELECT COUNT(*) FROM accounts)
UNION ALL SELECT 'devices', (SELECT COUNT(*) FROM devices)
UNION ALL SELECT 'agents', (SELECT COUNT(*) FROM agents)
UNION ALL SELECT 'conversations', (SELECT COUNT(*) FROM conversations)
UNION ALL SELECT 'conversation_members', (SELECT COUNT(*) FROM conversation_members)
UNION ALL SELECT 'messages', (SELECT COUNT(*) FROM messages)
UNION ALL SELECT 'files', (SELECT COUNT(*) FROM files)
UNION ALL SELECT 'files_live', (SELECT COUNT(*) FROM files WHERE deleted_at IS NULL)
UNION ALL SELECT 'files_live_bytes', (SELECT COALESCE(SUM(size),0) FROM files WHERE deleted_at IS NULL)
UNION ALL SELECT 'drive_files', (SELECT COUNT(*) FROM drive_files)
UNION ALL SELECT 'drive_root_files', (SELECT COUNT(*) FROM drive_files WHERE folder_id IS NULL)
UNION ALL SELECT 'drive_files_bytes', (SELECT COALESCE(SUM(size),0) FROM drive_files)
UNION ALL SELECT 'drive_folders', (SELECT COUNT(*) FROM drive_folders)
UNION ALL SELECT 'message_attachments', (SELECT COUNT(*) FROM message_attachments)
UNION ALL SELECT 'tokens', (SELECT COUNT(*) FROM tokens);`

// dbCounts 用 sqlite3 CLI 汇总关键表行数（独立于 Go 驱动）。
func dbCounts(sqlite3Path, dbPath string) (map[string]int64, error) {
	lines, err := sqlite3Query(sqlite3Path, dbPath, countsSQL)
	if err != nil {
		return nil, err
	}
	counts := make(map[string]int64, len(lines))
	for _, line := range lines {
		parts := strings.SplitN(strings.TrimSpace(line), "|", 2)
		if len(parts) != 2 {
			return nil, fmt.Errorf("counts 输出行格式非法: %q", line)
		}
		value, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("counts 值解析失败 %q: %w", line, err)
		}
		counts[parts[0]] = value
	}
	return counts, nil
}

// readBlobRefs 读取 DB 中全部 blob 引用（chat: files 未删除行；drive: drive_files 全部行）。
func readBlobRefs(sqlite3Path, dbPath string) ([]blobRef, error) {
	var refs []blobRef
	chatLines, err := sqlite3Query(sqlite3Path, dbPath,
		"SELECT id, size FROM files WHERE deleted_at IS NULL;")
	if err != nil {
		return nil, err
	}
	for _, line := range chatLines {
		parts := strings.SplitN(line, "|", 2)
		if len(parts) != 2 {
			return nil, fmt.Errorf("files 行格式非法: %q", line)
		}
		size, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil {
			return nil, err
		}
		refs = append(refs, blobRef{Kind: "chat", ID: parts[0], RelPath: filepath.Join("files", parts[0]), Size: size})
	}
	driveLines, err := sqlite3Query(sqlite3Path, dbPath,
		"SELECT account_id, id, size FROM drive_files;")
	if err != nil {
		return nil, err
	}
	for _, line := range driveLines {
		parts := strings.SplitN(line, "|", 3)
		if len(parts) != 3 {
			return nil, fmt.Errorf("drive_files 行格式非法: %q", line)
		}
		size, err := strconv.ParseInt(parts[2], 10, 64)
		if err != nil {
			return nil, err
		}
		refs = append(refs, blobRef{
			Kind: "drive", ID: parts[1],
			RelPath: filepath.Join("drive", parts[0], parts[1]), Size: size,
		})
	}
	return refs, nil
}

// verifyBlobRefs 校验「每个 DB 引用都有对应 blob 且大小一致」，返回检查数、缺失路径、大小不一致路径。
func verifyBlobRefs(dataDir string, refs []blobRef) (checked int, missing []string, sizeMismatch []string) {
	for _, ref := range refs {
		checked++
		path := filepath.Join(dataDir, ref.RelPath)
		info, err := os.Stat(path)
		if err != nil {
			missing = append(missing, ref.RelPath)
			continue
		}
		if info.Size() != ref.Size {
			sizeMismatch = append(sizeMismatch, fmt.Sprintf("%s(want=%d,got=%d)", ref.RelPath, ref.Size, info.Size()))
		}
	}
	return checked, missing, sizeMismatch
}

// compareCounts 返回期望 counts 与实际 counts 的差异（key → "want/got"）。
func compareCounts(expected, actual map[string]int64) map[string]string {
	diff := make(map[string]string)
	for key, want := range expected {
		got, ok := actual[key]
		if !ok || got != want {
			diff[key] = fmt.Sprintf("want=%d,got=%d", want, got)
		}
	}
	return diff
}

// diffCounts 返回 actual 相对 expected 的减少量（key → expect-actual，仅记录减少）。
func diffCounts(expected, actual map[string]int64) map[string]int64 {
	lost := make(map[string]int64)
	for key, want := range expected {
		got := actual[key]
		if got < want {
			lost[key] = want - got
		}
	}
	return lost
}
