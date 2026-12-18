// Package buildinfo 提供构建期注入的版本信息。
//
// 三个变量默认值面向本地开发（dev/none/unknown），发布构建由 build.ps1 用
// `-ldflags -X pod-server-go/internal/buildinfo.Version=... ` 注入（S1 §4）。
// 这些信息只作展示与排障，不参与协议判定（协议只认 /info.protocol=4）。
package buildinfo

import "fmt"

// 构建信息变量；必须保持变量形态（常量无法被 -ldflags -X 注入）。
var (
	// Version 是服务端版本号，发布构建注入 git describe 结果。
	Version = "dev"
	// Commit 是提交短哈希，发布构建注入 git rev-parse --short HEAD。
	Commit = "none"
	// BuildDate 是构建时间（UTC，ISO 8601），发布构建注入。
	BuildDate = "unknown"
)

// Info 是构建信息的只读快照，便于注入 api 后不再读取全局变量。
type Info struct {
	// Version 见包级变量 Version。
	Version string
	// Commit 见包级变量 Commit。
	Commit string
	// BuildDate 见包级变量 BuildDate。
	BuildDate string
}

// Current 返回进程当前构建信息的快照。
func Current() Info {
	return Info{Version: Version, Commit: Commit, BuildDate: BuildDate}
}

// String 返回可展示的一行版本串，例如 "dev (commit none, built unknown)"。
func (i Info) String() string {
	return fmt.Sprintf("%s (commit %s, built %s)", i.Version, i.Commit, i.BuildDate)
}

// String 返回进程当前构建信息的一行版本串（供 CLI/日志统一格式）。
func String() string {
	return Current().String()
}
