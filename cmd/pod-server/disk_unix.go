//go:build !windows

// 本文件是 Linux/macOS 下的磁盘使用率探测（/readyz 的 disk 检查；纯标准库 syscall）。
package main

import (
	"fmt"
	"syscall"
)

// diskUsedRatio 返回 path 所在文件系统的已用比例（0-1）：1 - 可用/总量。
func diskUsedRatio(path string) (float64, error) {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil {
		return 0, fmt.Errorf("读取磁盘空间失败: %w", err)
	}
	total := float64(stat.Blocks) * float64(stat.Bsize)
	if total <= 0 {
		return 0, nil
	}
	available := float64(stat.Bavail) * float64(stat.Bsize)
	return 1 - available/total, nil
}
