// Command loadtest 是 P1 Batch 3 的 500 SSE 连接压测工具（位于 scripts/loadtest/，不改业务代码）。
//
// 子命令：
//
//	seed  在临时 dataDir 里造 N 个账号/设备/token/agent/dm_agent 会话，输出 seed.json；
//	run   对运行中的 pod-server 建 N 条 GET /stream，按目标速率发送消息并测量建连/HTTP/SSE 延迟。
//
// 完整用法（含服务端启停、Windows 进程指标采样、结果汇总）见同目录 run.ps1 与 README.md。
package main

import (
	"fmt"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "seed":
		os.Exit(seedCmd(os.Args[2:]))
	case "run":
		os.Exit(runCmd(os.Args[2:]))
	case "unread-seed":
		os.Exit(unreadSeedCmd(os.Args[2:]))
	case "unread-run":
		os.Exit(unreadRunCmd(os.Args[2:]))
	case "-h", "--help", "help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "loadtest: 未知子命令 %q\n", os.Args[1])
		usage()
		os.Exit(2)
	}
}

// usage 打印子命令用法。
func usage() {
	fmt.Fprint(os.Stderr, `用法: loadtest <seed|run|unread-seed|unread-run> [flags]

  seed  在临时 dataDir 造 N 个账号/设备/token/agent/dm_agent 会话，写 seed.json
        必填: -data-dir  -accounts  -out
  run   对运行中的 pod-server 做 N 连接 SSE + 定速消息压测，写结果 JSON
        必填: -seed  -base-url  -out；可选: -connections -duration -rate -warmup -connect-concurrency

  unread-seed  造 A 账号×D 设备×C 会话×M 消息的隔离未读数据集，写 seed JSON
                -data-dir -out -accounts -devices-per-account -conversations-per-account -messages-per-conversation -state all-read|many-unread
  unread-run   用 seed clients 并发压 GET /conversations?limit=L，写统计 JSON
                -seed -base-url -concurrency -duration -warmup -limit -timeout -out

示例:
  loadtest seed -data-dir tmp/lt/data -accounts 500 -out tmp/lt/seed.json
  loadtest run -seed tmp/lt/seed.json -base-url http://127.0.0.1:18080 -connections 500 -duration 60 -rate 1 -out tmp/lt/result.json

注意: seed 只应写入临时 dataDir（run.ps1 会在结束后清理）；不要指向正式数据目录。
`)
}
