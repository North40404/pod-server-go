# pod-server-go

Pod App 的 Go 服务端：单个 Go 二进制 + 内嵌 SQLite（WAL），无需外部数据库、Redis 或消息队列。它为 Windows、Android 客户端及本地 harness 提供账号与设备信任、会话与群聊、消息与同步、SSE 实时事件、附件与网盘 API。

| 项目 | 值 |
| --- | --- |
| 源码快照 | 2026-12-23 |
| 协议 | v4（`GET /info` 返回 `protocol: 4`） |
| 数据库 schema | v9（启动时由内置迁移管理） |
| 运行时 | Go 1.27.5；modernc SQLite（纯 Go，`CGO_ENABLED=0` 可构建） |
| 构建版本 | 由构建时的 `-ldflags` 注入，经 `GET /info` 的 `version` 返回；发布版本以发布清单为准 |

## 三个仓库的关系

| 仓库 | 定位 |
| --- | --- |
| `pod-app-win` | Windows 桌面客户端：桌面 UI、系统集成与本地能力 |
| `pod-app-android` | Android 移动端客户端：移动 UI 与系统集成 |
| `pod-server-go` | Go 服务端：本仓库，提供客户端与 harness 共用的后端 API |

共享的 `pod-core` 核心库**不单独发布**；其源码与构建产物包含在两个客户端仓库快照中。Windows 与 Android 客户端通过 HTTPS JSON API 及 SSE 长连接使用服务端，harness 也通过同一服务端接入。

## 主要能力

- **账号、设备与资料**：注册/找回、设备挑战签名与密码登录、设备请求审批、设备改名/吊销/清理、app / harness 角色；资料昵称与 data URL 头像更新。
- **会话与消息**：会话创建与列表、消息分页（`latest` / `beforeSeq` / `afterSeq`）、发送幂等、引用与 mentions、已读游标、typing、未读精确统计。
- **群聊一期**：建群、改名、两项群设置、添加/移除群 agent、解散群；owner 权限、成员上限与 `rev` 变更均走既有会话/同步通道。
- **同步与实时**：`GET /sync` 结构文档（`rev` / `unchanged` / `truncated`）、`GET /stream` SSE 订阅与 `since` 补发；warm start / backfill 使用既有会话与消息分页接口。
- **附件与网盘**：流式聊天附件上传、可选 `X-Upload-Id` 幂等、账号配额、每账号上传限流、附件清理预览/清理、账号网盘 API。
- **消息保留**：默认按每会话条数/消息天数清理最旧连续前缀（`cleanup` 模式，可显式 `full` 关闭），通过 `retainedFromSeq` 暴露保留水位。
- **接入与运维**：harness 注册/心跳、agent attach/detach、健康/就绪探测、Prometheus 指标（含 retention 与 SQLite 指标）。

## 文档索引

- [docs/README.md](docs/README.md) — 文档总索引与阅读顺序
- [docs/architecture.md](docs/architecture.md) — 架构、分层、数据流、schema v9 与一致性
- [docs/api-and-protocol.md](docs/api-and-protocol.md) — 协议 v4 与接口概览（群聊、附件幂等/清理、retention、资料）
- [docs/build-and-test.md](docs/build-and-test.md) — 构建、运行、测试与契约 fixtures 现状
- [docs/deployment.md](docs/deployment.md) — 配置、反向代理、备份、升级、retention 与上传限制
- [docs/security-boundaries.md](docs/security-boundaries.md) — 安全边界与运维责任

## 快速开始

```powershell
go mod download
go build ./...
go vet ./...
go test ./... -count=1
go run ./cmd/pod-server -data-dir ./data
```

Windows 开发环境也可使用 `build.ps1`（构建、交叉编译、测试、vet、依赖下载）；完整命令、缓存与测试口径见 [docs/build-and-test.md](docs/build-and-test.md)。

## 定位与边界（摘要）

- 当前是**单机服务端**：一个进程配一个本地数据目录；SQLite、附件与网盘文件都在本机，不提供多节点横向扩展或共享存储。
- 服务端提供 HTTP JSON API，不自带公网 TLS 终止；生产环境应置于 TLS 反向代理之后，并只允许代理访问服务端口。
- 鉴权使用 Bearer token；设备管理、群管理、agent 与 harness 管理按 app / harness 角色门禁，数据访问受账号与成员关系约束。
- 消息保留清理默认开启（`retention.mode=cleanup`）；上线前务必阅读 [docs/deployment.md](docs/deployment.md) 的 retention 与备份说明，并先用 `GET /attachments/cleanup-preview` 了解附件清理影响。
- 详细安全边界、部署前置与备份要求见 [docs/security-boundaries.md](docs/security-boundaries.md) 与 [docs/deployment.md](docs/deployment.md)。
