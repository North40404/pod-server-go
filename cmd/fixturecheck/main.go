// Command fixturecheck 是 Pod App 协议 v4 共享 fixtures 的命令行执行器。
//
// 两种模式：
//   - 进程内模式（默认）：与 `go test ./internal/contracttest` 相同的真实服务装配（临时 dataDir +
//     httptest + 真实 store/api/auth/domain/sse/files/drive/access），适合本地/CI 全量对拍；
//   - 外部模式（-base-url http://127.0.0.1:8800）：对**运行中的服务**执行不依赖 seed 载入的 pack
//     （auth/01 静态向量、sse/01 静态帧契约、auth/02 注册登录流程）；依赖 seed/base 的 pack
//     无法在外部模式下注入数据，统一标注 blocked（进程内模式可跑）。
//
// 用法示例：
//
//	go run ./cmd/fixturecheck                              # 进程内全量
//	go run ./cmd/fixturecheck -pack auth -json run.json    # 只跑 auth pack
//	go run ./cmd/fixturecheck -base-url http://127.0.0.1:8800
//	go run ./cmd/fixturecheck -list                        # 列出 pack/case
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"pod-server-go/internal/contracttest"
)

func main() {
	os.Exit(run())
}

// run 是入口逻辑（返回退出码，便于测试）。
func run() int {
	var (
		fixturesDir = flag.String("fixtures", defaultFixturesDir(), "fixtures 根目录（默认自动探测 testdata/fixtures/v4）")
		baseURL     = flag.String("base-url", "", "对运行中的服务执行（外部模式）；为空表示进程内模式")
		packFilter  = flag.String("pack", "", "只跑 slug 含该子串的 pack（如 auth、sse/02）")
		caseFilter  = flag.String("case", "", "只跑名字含该子串的 case")
		jsonPath    = flag.String("json", "fixtures-run.json", "统计 JSON 输出路径")
		listOnly    = flag.Bool("list", false, "只列出 pack/case 数量，不执行")
		verbose     = flag.Bool("v", false, "输出每个 case 的结果")
	)
	flag.Parse()

	set, err := contracttest.LoadFixtures(*fixturesDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "fixturecheck: 加载 fixtures: %v\n", err)
		return 2
	}
	if *listOnly {
		total := 0
		for _, pack := range set.Packs {
			fmt.Printf("%-40s kind=%-6s phase=%-2s cases=%d\n", pack.Slug, pack.Kind, pack.Phase, len(pack.Cases))
			total += len(pack.Cases)
		}
		fmt.Printf("fixturesVersion=%s packs=%d cases=%d\n", contracttest.FixturesVersion, len(set.Packs), total)
		return 0
	}

	summary, err := contracttest.Run(contracttest.RunOptions{
		FixturesDir: *fixturesDir,
		BaseURL:     *baseURL,
		PackFilter:  *packFilter,
		CaseFilter:  *caseFilter,
		Logf: func(format string, args ...any) {
			if *verbose {
				fmt.Printf(format+"\n", args...)
			}
		},
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "fixturecheck: 执行失败: %v\n", err)
		return 2
	}
	for _, result := range summary.Results {
		switch result.Status {
		case contracttest.StatusFailed:
			fmt.Printf("FAIL  %s/%s: %s\n", result.Pack, result.Name, result.Err)
		case contracttest.StatusBlocked:
			fmt.Printf("BLOCK %s/%s: %s\n", result.Pack, result.Name, result.Reason)
		case contracttest.StatusSkippedHook:
			fmt.Printf("SKIP  %s/%s: %s\n", result.Pack, result.Name, result.Reason)
		}
	}
	fmt.Printf("fixtures=%s mode=%s total=%d passed=%d failed=%d skippedR2=%d blocked=%d skippedHook=%d duration=%dms\n",
		summary.FixturesVersion, modeName(*baseURL), summary.Total, summary.Passed, summary.Failed,
		summary.SkippedR2, summary.Blocked, summary.SkippedHook, summary.DurationMs)
	if *jsonPath != "" {
		if err := summary.WriteJSON(*jsonPath); err != nil {
			fmt.Fprintf(os.Stderr, "fixturecheck: 写统计 JSON: %v\n", err)
		} else {
			fmt.Printf("统计已写入 %s\n", *jsonPath)
		}
	}
	if summary.Failed > 0 {
		return 1
	}
	return 0
}

// modeName 返回执行模式名。
func modeName(baseURL string) string {
	if baseURL != "" {
		return "external"
	}
	return "in-process"
}

// defaultFixturesDir 自动探测 fixtures 目录（命令行 cwd 可能是仓库根或包目录）。
func defaultFixturesDir() string {
	candidates := []string{
		filepath.Join("testdata", "fixtures", "v4"),
		filepath.Join("..", "testdata", "fixtures", "v4"),
		filepath.Join("..", "..", "testdata", "fixtures", "v4"),
		filepath.Join("project-dev", "pod-server-go", "testdata", "fixtures", "v4"),
	}
	for _, candidate := range candidates {
		if info, err := os.Stat(candidate); err == nil && info.IsDir() {
			return candidate
		}
	}
	return candidates[0]
}
