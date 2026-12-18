# pod-server-go

Pod App 的 Go 服务端：单个 Go 二进制 + 内嵌 SQLite（WAL），无需外部数据库、Redis 或消息队列。它为 Windows 与 Android 客户端以及本地 harness 提供账号与设备信任、会话消息、同步、SSE 实时事件、附件和网盘 API。

| 项目 | 值 |
| --- | --- |
| 当前版本 | 1.0.0 |
| 协议 | v4（`GET /info` 返回 `protocol: 4`） |
| 数据库 schema | v6（启动时由内置迁移管理） |
| 运行时 | Go 1.27；纯 Go SQLite 驱动，`CGO_ENABLED=0` 可构建 |

## 三个仓库的关系

| 仓库 | 定位 |
| --- | --- |
| `pod-app-win` | Windows 桌面客户端：桌面 UI、系统集成与本地能力 |
| `pod-app-android` | Android 移动端客户端：移动 UI 与系统集成 |
| `pod-server-go` | Go 服务端：本仓库，提供客户端与 harness 共用的后端 API |

共享的 `pod-core` 核心库**不单独发布**；其源码与构建产物包含在两个客户端仓库快照中。Windows 与 Android 客户端通过 HTTPS JSON API 及 SSE 长连接使用服务端，harness 也通过同一服务端接入。

## 主要能力

- **账号与设备**：账号注册/找回、设备挑战签名登录与密码登录、设备请求审批、设备改名/吊销/清理、app 与 harness 角色。
- **会话与消息**：会话创建与列表、消息分页/发送、幂等、已读游标、typing、未读精确统计。
- **同步与实时**：`GET /sync` 结构文档（`rev` / `unchanged`）、`GET /stream` SSE 订阅与 `since` 补发、断线重连与背压保护。
- **附件与网盘**：认证下载、配额、临时附件 TTL、文件夹/文件与导入等 API。
- **接入与运维**：harness 注册/心跳、agent attach/detach、健康检查、就绪探测与 Prometheus 指标。

## 文档索引

- [docs/README.md](docs/README.md) — 文档总索引与阅读顺序
- [docs/architecture.md](docs/architecture.md) — 架构、分层、数据流、一致性与迁移
- [docs/api-and-protocol.md](docs/api-and-protocol.md) — 协议 v4 与接口概览
- [docs/build-and-test.md](docs/build-and-test.md) — 构建、运行与测试
- [docs/deployment.md](docs/deployment.md) — 部署、反向代理、备份与升级
- [docs/security-boundaries.md](docs/security-boundaries.md) — 安全边界与运维责任

## 快速开始

```powershell
go mod download
go build ./...
go test ./... -count=1
go run ./cmd/pod-server -data-dir ./data
```

Windows 开发环境也可使用 `build.ps1`（默认构建、`-Target cross`、`test`、`vet`、`deps`）。完整说明见 [docs/build-and-test.md](docs/build-and-test.md)。

## 定位与边界（摘要）

- 1.0 是**单机服务端**：一个进程配一个本地数据目录；SQLite 与附件文件都在本机，不提供多节点横向扩展或共享存储。
- 服务端提供 HTTP JSON API，不自带公网 TLS 终止；生产环境应置于 TLS 反向代理之后，并只让代理访问服务端口。
- 鉴权使用 Bearer token；设备管理、agent 管理与 harness 管理按 app / harness 角色门禁，数据访问受账号与成员关系约束。
- 详细安全边界、部署前置与备份要求见 [docs/security-boundaries.md](docs/security-boundaries.md) 和 [docs/deployment.md](docs/deployment.md)。