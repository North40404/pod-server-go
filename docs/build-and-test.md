# 构建、运行与测试

## 工具链

| 项 | 要求 |
| --- | --- |
| Go | `go.mod` 声明 `go 1.27` / `toolchain go1.27.5`；使用 Go 1.27.5 验证 |
| 数据库驱动 | `modernc SQLite`（纯 Go，可 `CGO_ENABLED=0` 构建） |
| 密码哈希 | Go `x/crypto`（Argon2id） |
| 外部服务 | 无；构建完成后运行与测试不需要数据库服务器、Redis 或消息队列 |

首次获取依赖需要访问 Go module 源；依赖声明与校验信息在 `go.mod` / `go.sum`。

## 构建与检查

在仓库根目录执行（PowerShell 或兼容 shell）：

```powershell
go mod download
go build ./...
go vet ./...
go test ./... -count=1
gofmt -l internal cmd scripts
```

- `go build ./...` 校验所有包；要产出可执行文件，可用 `go build -trimpath -o ./dist/pod-server.exe ./cmd/pod-server`（路径可按平台替换）。
- `go test ./... -count=1` 是全量门禁；发布前不要用测试缓存跳过新改动。
- `gofmt -l` 无输出即格式合格。
- 如运行环境的默认 Go 构建/模块缓存不可写，先设置可写的 `GOCACHE`（以及可写/可复用的 `GOMODCACHE`）再执行命令；`go test` 不需要联网运行服务。
- `build.ps1` 是 Windows 便利脚本，目标：

| 命令 | 作用 |
| --- | --- |
| `.\build.ps1` | 构建 Windows 二进制约 `dist\pod-server.exe`，并注入版本/提交/构建时间 |
| `.\build.ps1 -Target cross` | 交叉编译 Linux/amd64 静态产物与 `.sha256` 校验文件 |
| `.\build.ps1 -Target test` | 跑全量 Go 测试 |
| `.\build.ps1 -Target vet` | 跑 `go vet` |
| `.\build.ps1 -Target deps` | 下载 Go 依赖 |

构建信息（版本、commit、build date）通过 `-ldflags -X` 注入，并显示在启动日志及 `GET /info` 的 `version` 中。未注入时版本显示为 `dev`；发布版本以发布清单为准。

## 本地运行

```powershell
go run ./cmd/pod-server -data-dir ./data -port 8800
# 或使用已构建的二进制：
.\dist\pod-server.exe -config .\config.json -data-dir .\data
```

命令行参数（覆盖配置与环境变量）：

| 参数 | 说明 |
| --- | --- |
| `-config` | JSON 配置文件路径；留空则只用默认值 + `POD_SERVER_*` 环境变量 |
| `-data-dir` | 数据目录，覆盖配置文件；相对路径按当前工作目录解析 |
| `-port` | 只覆盖监听端口，保留配置里的监听地址；`0` 表示不覆盖 |

配置优先级：命令行 flag > `POD_SERVER_*` 环境变量 > JSON 配置文件 > 内置默认值。默认只监听回环地址；配置字段与生产注意事项见 [deployment.md](deployment.md)。首次启动会创建数据库、从 v4 基线自动迁移到 **schema v9** 并按配置生成邀请码（若处于邀请码模式且未配置）。

注意：当前默认 `retention.mode=cleanup`（每会话最多 1000 条 / 30 天阈值，每 60 分钟扫描），会实际清理最旧消息前缀及失去引用的附件 blob；开发测试数据也受影响。需要保留全部消息时显式设置 `retention.mode=full`。

退出：`SIGINT` / `SIGTERM` 触发优雅退出（SSE 连接关闭 → HTTP 排空 → 收尾）；退出码 `0` 正常、`1` 启动/运行错误、`2` 用法错误。

## 测试覆盖（2026-12-23 快照）

测试使用临时目录中的真实 SQLite 数据库与进程内 HTTP 测试环境，不依赖外部服务。主要包：

| 包 | 覆盖重点 |
| --- | --- |
| `internal/store` | 迁移（v4→v9）/索引、事务、列表与同步一致快照、未读精确语义、幂等与并发、群聊存储、retention、上传幂等迁移 |
| `internal/auth`、`internal/api` | 注册/登录/找回、设备请求、角色门禁、错误信封、限流、资料/头像、群聊端点、上传幂等/限流/清理 |
| `internal/domain` | 会话、消息权限、排序、幂等、`seq`、群聊规则 |
| `internal/sse` | Hub 订阅过滤、帧、重放、背压、连接生命周期 |
| `internal/files`、`internal/drive` | 上传/配额/TTL/清理、附件清理、retention blob 回收与网盘操作 |
| `cmd/pod-server` | retention worker、指标、就绪与生命周期 |
| `internal/contracttest` | 历史协议 v4 契约 fixtures 运行器（见下） |
| `scripts/loadtest` | 压测工具的编译/行为测试 |

当前全量结果：**`go test ./... -count=1` 全部通过**；按 `go test -json` 统计为 **267 个顶层测试**（含子测试 **768 passed / 81 skipped / 0 failed**）。跳过项来自：历史契约 fixtures 中的 R2 `groups`/`social` 用例（73）与依赖它们的 8 个错误矩阵行；其余测试真实执行。

## 契约 fixtures 现状

- `testdata/fixtures/v4/` 仍是 **fixtures 4.4.1 / 15 个 JSON / 508 case** 的历史基线；没有随当前 schema v9 的群聊一期、上传幂等/清理、retention、资料头像等新增测试一起升级。
- `go test ./internal/contracttest -v -count=1` 当前统计：**total=508 passed=427 failed=0 skippedR2=73 blocked=8 skippedHook=0**。`groups/01` 与 `social/01` 为历史 R2 预留，`errors/01` 中 8 个依赖它们的矩阵行仍 blocked；这不代表服务端当前群聊一期 API 未实现（群聊一期由 `internal/api` / `internal/domain` / `internal/store` 的当前测试覆盖）。
- 契约执行器说明见 `internal/contracttest/README.md`；该文件保留历史阶段记录与内部编号，当前对外口径以本页和 [api-and-protocol.md](api-and-protocol.md) 为准。新增协议字段/接口时，应同步升级 fixtures 与契约测试，而不是把旧 fixtures 当作新能力的唯一证据。

如需跑单个回归：`go test ./internal/store -run TestName -count=1`。

## 发布前核对

1. `go test ./... -count=1`、`go vet ./...`、`gofmt -l internal cmd scripts` 全部通过。
2. 启动构建产物，`GET /info` 的 `protocol` 为 `4`；`GET /healthz` 正常；记录 `GET /info.version`（构建注入值）。
3. `GET /readyz` 的全部 `checks` 通过；查看启动日志确认 `schema_version` 为 `9`。
4. 通过 `GET /info` 读取实际生效的 `limits`、`registrationMode`、`serverTime`。
5. 按 [deployment.md](deployment.md) 核对监听地址、TLS 反向代理、`trustProxy`、备份与 **retention 配置**；如默认 `cleanup` 不符合数据保留要求，显式改为 `full`。
6. 确认附件清理/retention 的操作预期已告知使用者：清理会删除 blob/最旧消息前缀，且证据以清理前备份与 `cleanup-preview` 为准。
