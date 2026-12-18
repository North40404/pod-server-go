//go:build windows

// 本文件是 Windows 下的磁盘使用率探测（/readyz 的 disk 检查）。
// 只用标准库 syscall 动态调用 kernel32!GetDiskFreeSpaceExW（不引入第三方依赖，也不把
// 磁盘探测放进 internal/store：store 只做 SQL）。
package main

import (
	"fmt"
	"syscall"
	"unsafe"
)

var (
	// kernel32DLL 是 Windows 内核库句柄（进程内单例）。
	kernel32DLL = syscall.NewLazyDLL("kernel32.dll")
	// getDiskFreeSpaceExProc 是 kernel32!GetDiskFreeSpaceExW 的惰性过程地址。
	getDiskFreeSpaceExProc = kernel32DLL.NewProc("GetDiskFreeSpaceExW")
)

// diskUsedRatio 返回 path 所在卷的已用比例（0-1）：(total - totalFree) / total。
func diskUsedRatio(path string) (float64, error) {
	pathPtr, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return 0, fmt.Errorf("转换路径失败: %w", err)
	}
	var (
		freeBytesAvailable uint64
		totalBytes         uint64
		totalFreeBytes     uint64
	)
	result, _, callErr := getDiskFreeSpaceExProc.Call(
		uintptr(unsafe.Pointer(pathPtr)),
		uintptr(unsafe.Pointer(&freeBytesAvailable)),
		uintptr(unsafe.Pointer(&totalBytes)),
		uintptr(unsafe.Pointer(&totalFreeBytes)),
	)
	if result == 0 {
		return 0, fmt.Errorf("读取磁盘空间失败: %v", callErr)
	}
	if totalBytes == 0 {
		return 0, nil
	}
	return float64(totalBytes-totalFreeBytes) / float64(totalBytes), nil
}
