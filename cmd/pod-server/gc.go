// 本文件是后台清扫循环：聊天附件 pending TTL 过期回收 + 中断上传 .part 清理（S5 §3.5）。
//
// 单实例前提：Hub/GC 都只在进程内运行，单实例锁由部署保证（S1-C3）；Sweep 自身不加锁。
// 启动时先扫一次（回收上次崩溃残留），之后每 filesSweepInterval 一次；退出时由 ctx 取消。
package main

import (
	"context"
	"log/slog"
	"time"

	"pod-server-go/internal/files"
)

// filesSweepInterval 是附件清扫周期（S5 §3.5 默认 10 min）。
const filesSweepInterval = 10 * time.Minute

// filesSweepTimeout 是单次清扫的时限（防止异常目录拖住循环）。
const filesSweepTimeout = 2 * time.Minute

// runFilesSweepLoop 启动清扫循环（阻塞；由 main 在独立 goroutine 调用）。
func runFilesSweepLoop(ctx context.Context, service *files.Service, logger *slog.Logger) {
	if service == nil {
		return
	}
	sweep := func() {
		sweepCtx, cancel := context.WithTimeout(ctx, filesSweepTimeout)
		defer cancel()
		result, err := service.Sweep(sweepCtx)
		if err != nil {
			logger.Warn("附件清扫失败", "err", err)
			return
		}
		if result.ExpiredAttachments > 0 || result.RemovedPartFiles > 0 {
			logger.Info("附件清扫完成",
				"expired_attachments", result.ExpiredAttachments,
				"removed_part_files", result.RemovedPartFiles)
		}
	}

	sweep()
	ticker := time.NewTicker(filesSweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			logger.Debug("附件清扫循环退出")
			return
		case <-ticker.C:
			sweep()
		}
	}
}
