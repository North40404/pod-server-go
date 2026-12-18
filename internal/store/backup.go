// 在线备份：用 VACUUM INTO 生成事务一致的完整库副本（S2 §9.1）。
//
// 注意：备份应在「只读 / 空闲」时机调用——VACUUM INTO 需要读整库（额外约等于库大小的临时磁盘），
// 且不能在一个已打开的事务内执行；服务运行期由 admin/定时任务触发，避开 sweep/GC 与迁移窗口
// （S5 §备份：取备份锁暂停 sweep/GC，不影响读写）。
//
// 不推荐运行中直接拷贝 .sqlite + -wal + -shm（可能得到不一致快照，S2 §9.1、audit/06 §5）。

package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// BackupTo 用 VACUUM INTO 把当前库快照写到 dst，并原子落位（先写 <dst>.tmp 再 rename）。
//
// 行为：
//   - dst 与 <dst>.tmp 均不可为已存在的目标（SQLite 的 VACUUM INTO 要求目标文件不存在），
//     残留的 <dst>.tmp 会被覆盖（上次崩溃留下的半成品）；
//   - 父目录不存在时按 0700 创建；
//   - 失败时删除临时文件，不留半成品；
//   - 成功返回时 dst 是**本事务一致**的独立 SQLite 库文件；副本校验（integrity_check /
//     user_version / 关键计数 / sha256）与轮转由调用方按 S2 §9.2 执行（本函数只负责快照落盘）。
//
// 必须在没有外层事务的 goroutine 调用（VACUUM 不能在事务内执行）；不要与 WithinTx 嵌套。
func (db *DB) BackupTo(ctx context.Context, dst string) error {
	if dst == "" {
		return errors.New("store: 备份目标路径不能为空")
	}
	dst = filepath.Clean(dst)
	if _, err := os.Stat(dst); err == nil {
		return fmt.Errorf("store: 备份目标已存在，拒绝覆盖: %s", dst)
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("store: 检查备份目标 %s: %w", dst, err)
	}
	if dir := filepath.Dir(dst); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("store: 创建备份目录 %s: %w", dir, err)
		}
	}

	tmp := dst + ".tmp"
	if err := os.Remove(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("store: 清理残留临时备份 %s: %w", tmp, err)
	}
	if _, err := db.sql.ExecContext(ctx, "VACUUM INTO ?", tmp); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("store: VACUUM INTO 快照失败（目标 %s）: %w", tmp, err)
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("store: 备份落位 %s: %w", dst, err)
	}
	return nil
}
