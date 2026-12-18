# 部署注意

## 部署形态

`pod-server-go` 是单进程服务：一个可执行文件、一个可写数据目录、一个 SQLite 数据库。1.0 不提供多节点集群、共享存储、外部数据库或独立 TLS 证书管理；不要对同一数据目录同时启动多个实例。

推荐拓扑是：公网客户端 → TLS 反向代理（如 Caddy 或 nginx）→ 只监听回环/内网地址的 `pod-server-go`。反向代理与 TLS 属于部署方，不在本仓库内。

## 配置

优先级（高 → 低）：命令行 flag → `POD_SERVER_*` 环境变量 → JSON 配置文件 → 内置默认值。未知配置键只告警，不阻止启动；非法值会启动失败。

命令行参数：`-config <file>`、`-data-dir <dir>`、`-port <port>`（只覆盖端口）。常用配置键：

| 配置键 | 说明 |
| --- | --- |
| `server.listen` | 监听地址；默认只绑定回环地址的 `8800` 端口 |
| `server.shutdownTimeoutSec` | 优雅退出等待时间（秒） |
| `server.corsOrigins` | 允许的 CORS 来源；生产应收紧为可信来源 |
| `dataDir` | 数据目录，包含 SQLite 数据库、WAL 与文件数据 |
| `trustProxy` | 是否信任 `X-Forwarded-For`；默认 `false`，见下方强制条件 |
| `registration.mode` | `closed` / `code` / `open`；`code` 为带邀请码的默认安全模式 |
| `registration.inviteCode`、`adminKey` | 运维密钥；启动日志会打码，不要提交到版本库 |
| `auth.maxDevicesPerAccount` | 每账号设备数上限 |
| `limits.*` | 文件大小、附件/网盘配额、附件 TTL、单消息附件数等；生效值通过 `/info.limits` 下发 |
| `disk.*` | 卷使用率告警/阻断阈值 |
| `log.level`、`log.format` | 结构化日志级别与格式 |

数据目录的相对路径解析：`-data-dir` 相对当前工作目录，配置文件中的 `dataDir` 相对配置文件所在目录。

## 反向代理与网络边界（上线闸门）

1. **TLS 终结在反向代理**，公网只开 443/TLS；服务端只监听回环或私有内网地址，网络层阻断公网直连服务端口。不要把 `pod-server-go` 直接暴露到公网 HTTP。
2. **只有在反向代理之后才设 `trustProxy=true`**。当前实现为：开启后信任 `X-Forwarded-For` 的第一个逗号段；它不会验证请求是否真的来自代理。若端口可被直连，攻击者可伪造该头污染/绕过 IP 限流桶。直连部署必须保持 `trustProxy=false`。
3. 反向代理需要传递 `Authorization` 与 `X-Forwarded-For`（并只允许代理写该头）。`trustProxy=false` 时忽略 `X-Forwarded-For`，按 TCP 对端地址取客户端 IP。
4. 反向代理背后的 `RemoteAddr` 是代理地址；若开启代理却忘了设 `trustProxy=true`，所有用户会落进同一个 IP 桶，正常请求可能互相触发 429。
5. `/stream` 是长连接：反向代理需关闭响应缓冲、延长读超时并支持 SSE；不要在代理层缓冲整段响应。
6. 将 `server.corsOrigins` 收紧到真实使用的客户端来源。

## 运维端点与可观测性

- `GET /healthz`：存活探针，不访问数据库。
- `GET /readyz`：就绪探针，返回 `checks[]`（`db`、`schema`、`dataDir`、`disk`、`wal`、`backup`、`sse`）；任一项失败返回 `503`。不要把未就绪实例接入流量。
- `GET /metrics`：Prometheus 文本，含 SQLite 写事务/等待/忙计数、数据库与 WAL 大小、SQLite 版本状态、SSE 连接数/队列/丢帧/连接关闭等。
- `/readyz`、`/metrics` **没有鉴权**，应只允许本机或管理内网访问；`/healthz`、`/info`、`/` 是公开的。
- 访问日志带请求 ID（`X-Request-Id` 可透传合法值），可用它关联错误。
- 启动日志会打印 schema 版本、SQLite 版本与生效配置；配置里的 `adminKey` / `inviteCode` 已打码。仍请保护日志文件。
- 排障用的 pprof 调试入口默认关闭，只有显式启用时才在回环地址开放；不要在公网打开。

## 数据目录、备份与恢复

- 数据目录内包含 SQLite 主库、WAL/SHM 旁路文件和附件/网盘文件。服务账号需要读写权限；建议目录权限仅服务账号可访问。
- **备份必须是 SQLite 一致快照**：使用 SQLite 的在线备份能力，或在停止服务后整体复制数据目录（包括 WAL/SHM 和文件 blob）。不要在服务运行时只复制 `*.sqlite` 主文件。
- 运行期间不要删除 WAL/SHM 文件，也不要手工修改 `PRAGMA user_version` 或 schema。
- 定期验证恢复：在隔离目录还原并启动，确认 `/readyz` 通过、关键数据可读。保留至少一份离线/异地副本。
- 可用 `disk.*` 调整卷使用率告警/阻断阈值；`/readyz` 会报告磁盘与 WAL 状态。

## 启动、停止与升级

- 启动：`pod-server -config <config.json> -data-dir <dir>`（或等价环境变量）。启动失败时看退出码：`1` 运行/配置错误，`2` 用法错误。
- 停止：发送 `SIGINT` / `SIGTERM`，等待优雅退出（关闭 SSE、排空 HTTP、关库并做 WAL checkpoint）。让服务管理器给足 `server.shutdownTimeoutSec` 的时间。
- **升级前先备份**。启动时 `store.Setup` 自动应用内嵌迁移到 schema **v6**：v4/v5 数据库会顺序补上迁移；早于 v4 的 schema 会被拒绝启动（需重新建库）。不支持降级，也不要让旧版本可执行文件打开新 schema 的数据库。
- 升级采用「停止旧进程 → 备份 → 替换二进制 → 启动 → 检查 `/healthz`/`/readyz`/`/info`」顺序；同一数据目录不要滚动双写。
- schema v5 新增会话排序表达式索引，v6 新增未吊销 harness 的设备级部分唯一索引；迁移可能把历史重复 active harness 的最早一条保留、其余置 `revoked_at`。升级前保留备份以便核查。

## 资源与容量

- 单文件大小、附件/网盘配额、附件 pending TTL、单消息附件数等由 `limits.*` 配置，并由 `/info` 通报实际生效值；客户端不能绕过服务端判定。
- 连接数、SSE 队列、慢消费者和全局队列预算都有代码内上限；运行中观察 `/metrics` 的 `sse_*` 与 `sqlite_*` 指标。
- SQLite 适合单机个人规模；若需求超过一个进程/一台主机的容量，需要独立的架构升级，而不是调大超时或同时跑多个实例。