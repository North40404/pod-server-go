package contracttest

import (
	"testing"
	"time"
)

// fixturesDir 是共享契约 fixtures 目录（go test 以包目录为工作目录）。
const fixturesDir = "../../testdata/fixtures/v4"

// runOutputPath 是 fixtures-run.json 的输出路径（工作区 tmp/；可用环境变量覆盖）。
func runOutputPath() string {
	if value := envOrEmpty("CONTRACTTEST_OUTPUT"); value != "" {
		return value
	}
	// internal/contracttest → internal → pod-server-go → project-dev → 工作区根
	return "../../../../tmp/contracttest/fixtures-run.json"
}

// envOrEmpty 读取环境变量（避免直接 import os 的样板）。
func envOrEmpty(name string) string {
	return getenv(name)
}

// TestFixtures 执行共享 fixtures 的全部 15 个文件 / 508 个 case（fixtures 4.4.1）。
//
// 分类口径（与 contracttest/README.md 一致）：
//   - passed：服务器执行通过或静态契约检查通过；
//   - failed：实现与 fixtures 不一致（真失败，必须修）；
//   - skipped-r2：fixtures phase=R2（P1 不阻塞）；
//   - blocked：依赖缺失端点/测试钩子，等实现补齐后重跑（不删不改 fixture）；
//   - skipped-hook：requiresTestHook 且无钩子。
func TestFixtures(t *testing.T) {
	set, err := LoadFixtures(fixturesDir)
	if err != nil {
		t.Fatalf("加载 fixtures: %v", err)
	}
	summary := &Summary{FixturesVersion: FixturesVersion, StartedAt: time.Now()}
	for _, pack := range set.Packs {
		pack := pack
		t.Run(packSubtestName(pack), func(t *testing.T) {
			runner, err := NewPackRunner(set, pack, RunnerConfig{Logf: t.Logf})
			if err != nil {
				t.Fatalf("构造 pack 执行器: %v", err)
			}
			t.Cleanup(runner.Close)
			for _, testCase := range pack.Cases {
				testCase := testCase
				t.Run(testCase.Name, func(t *testing.T) {
					result := runner.RunCase(testCase)
					summary.Add(result)
					switch result.Status {
					case StatusPassed:
						// 通过。
					case StatusSkippedR2:
						t.Skipf("R2: %s", result.Reason)
					case StatusBlocked:
						t.Skipf("BLOCKED: %s", result.Reason)
					case StatusSkippedHook:
						t.Skipf("HOOK: %s", result.Reason)
					default:
						t.Fatalf("%s", result.Err)
					}
				})
			}
		})
	}
	summary.DurationMs = time.Since(summary.StartedAt).Milliseconds()
	if err := summary.WriteJSON(runOutputPath()); err != nil {
		t.Logf("写入 fixtures-run.json 失败（不影响断言）: %v", err)
	}
	t.Logf("contracttest 统计: total=%d passed=%d failed=%d skippedR2=%d blocked=%d skippedHook=%d duration=%dms",
		summary.Total, summary.Passed, summary.Failed, summary.SkippedR2, summary.Blocked, summary.SkippedHook, summary.DurationMs)
}
