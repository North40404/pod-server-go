module pod-server-go

go 1.27

toolchain go1.27.5

// 直接依赖预算（S1 §3.4：标准库优先，直接依赖 ≤2 个）：
//   - modernc.org/sqlite：纯 Go SQLite 驱动，CGO_ENABLED=0 可交叉编译（S1 §3.3）；
//     仅允许在 internal/store 中 import（S1 §6.2 硬规则）。
//   - golang.org/x/crypto：Argon2id 密码哈希（S4 §3.1，internal/auth 使用）。
//
// go.sum 由 `go mod tidy` 生成/维护；版本是 P1 的初始锚点，若解析报未知版本，改用：
//
//	go get modernc.org/sqlite@latest golang.org/x/crypto@latest
require (
	golang.org/x/crypto v0.61.0
	modernc.org/sqlite v1.64.0
)

require (
	github.com/dustin/go-humanize v1.1.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/ncruces/go-strftime v1.1.0 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	golang.org/x/sys v0.51.0 // indirect
	modernc.org/libc v1.80.1 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.12.1 // indirect
)
