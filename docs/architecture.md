# 架构

## 总览

`pod-server-go` 是一个单进程 Go HTTP 服务。它同时处理普通请求/响应 API 和 SSE 长连接，所有持久状态都放在本机数据目录中：

```text
Windows / Android 客户端、harness
              │  HTTPS JSON + Bearer token；SSE /stream
        TLS 反向代理（生产入口；它不属于本仓库）
              │  HTTP，仅反向代理可访问
        pod-server-go（单进程）
          api → auth / access / domain / files / drive
                     │
                   store → SQLite（WAL）
          domain 事件 → sse.Hub → /stream 连接
                     │
              dataDir：数据库、WAL、附件与网盘文件
```

- **不使用**外部数据库、Redis 或消息队列；进程内的 SSE Hub 和内存状态负责实时扇出。
- 1.0 以**单机单实例**为目标。不能用多个进程同时服务同一个数据目录来实现横向扩展。
- 公网部署时，TLS 由反向代理终止；服务端本身按 HTTP 服务运行（见 [deployment.md](deployment.md)）。

## 进程与分层

`cmd/pod-server` 是唯一装配点：解析命令行 → 加载配置 → 打开数据库并迁移 → 构造各领域服务 → 注册路由 → 启动后台清扫与信号优雅退出。它不承载业务规则。

| 包 | 职责 |
| --- | --- |
| `cmd/pod-server` | 入口、配置加载、依赖装配、健康/指标聚合、事件到 SSE 的桥接、优雅退出 |
| `internal/api` | HTTP 路由、鉴权中间件、角色门禁、响应信封、错误映射、管理/就绪端点 |
| `internal/auth` | 账号与设备、挑战/密码登录、找回、设备请求审批、token、限流 |
| `internal/access` | harness 注册与心跳、agent attach/detach、结构文档 `/sync` |
| `internal/domain` | 会话、消息、已读游标、typing、幂等与成员权限；产生领域事件 |
| `internal/sse` | 连接登记与订阅、帧编码、重放、队列上限、背压与连接关闭 |
| `internal/files`、`internal/drive` | 聊天附件与网盘：上传、配额、临时文件 TTL、清理 |
| `internal/store` | 唯一持有 SQL 的包：SQLite 连接、迁移、查询与事务适配 |
| `internal/config`、`internal/buildinfo` | 配置加载/校验/脱敏；版本、提交与构建时间信息 |
| `internal/contracttest` | 契约测试夹具运行器（共享 `testdata/fixtures/v4`），仅测试使用 |

依赖方向是「`api` → 领域服务 → `store`」。`api` 不直接写 SQL；HTTP 细节不会进入 `store`。

## 请求与事件的路径

1. 请求经过：请求 ID → 访问日志 → panic 恢复 → CORS → 鉴权 →（需要时）角色门禁 → handler。
2. 鉴权使用 `Authorization: Bearer <token>`；成功后把账号、设备与角色写入请求上下文。业务层再做账号归属、成员关系和资源状态检查。
3. 写操作在短事务中落库；成功提交后，领域服务产生事件，`cmd/pod-server` 的 emitter 把它转成 SSE 路由并交给 Hub。SSE 发布是进程内的同步入队，不写数据库。
4. SSE 客户端连接 `/stream`，可以带 `since` 游标；重连时由重放源补发缺失消息，再转入实时流。Hub 对慢消费者、队列和连接数设上限，避免一条慢连接拖住所有请求。

### 写事务与消息顺序

- SQLite 写事务用 `BEGIN IMMEDIATE` 加短写锁，连接有 busy timeout；写操作串行化，避免先读后写升级锁产生的快照冲突。
- 每条消息在同一事务中分配会话内严格递增的 `seq`、写消息与更新会话摘要；同一会话的「提交 → 发布」路径串行化，保证实时帧顺序与 `seq` 一致。
- 幂等键（例如客户端消息 ID）和唯一约束在同一事务路径上处理；并发重复请求不会造出重复资源。

## 数据与一致性

### SQLite 与 schema

- 一个数据目录对应一套 SQLite 数据库（WAL 模式）；附件与网盘文件存放在数据目录内。运行期间不要只拷贝主数据库文件：WAL、SHM 与文件 blob 也要处于一致快照中。
- 启动时 `store.Setup` 应用内嵌迁移。当前 schema 版本为 **v6**：
  - `0001_init.sql`：基础 schema（accounts、devices、tokens、device requests、conversations、messages、cursors、harnesses、agents、attachments、drive 等）。
  - `0002_conversation_activity_index.sql`：新增会话排序表达式索引 `idx_conversations_updated`（`updatedAt DESC, id ASC`）。
  - `0003_harness_active_unique.sql`：按 `(account_id, device_id)` 对「未吊销」harness 建立部分唯一索引 `ux_harnesses_device_active`。
- 从 v4 或 v5 的数据库启动时，`Setup` 会依次补上增量迁移。更早的 schema（v1–v3）不再是支持基线，会被拒绝启动，需要重新建库并重新注册账号。
- 日志、`/readyz` 和 `/metrics` 会报告当前 SQLite 版本与 schema 状态；见 [deployment.md](deployment.md)。

### 一致读与未读统计

- 一次 `GET /conversations` 响应中的 `lastSeq`、未读数、成员与 `lastMessage` 都来自同一只读快照（SQLite 读事务），不会拼接两个提交时刻的数据。
- 同一原因，`GET /sync` 的 `rev` 与整份结构文档来自同一个只读快照；文档不会带出比 `rev` 更新的结构。
- 未读数是按页内会话对 `messages` 做**精确 COUNT**（按 `readSeq` 与发送者过滤，不含系统消息和自己的消息），不是估算值，也不依赖多写计数器。
- 会话列表按新表达式索引的顺序游标分页；`/sync` 使用只取结构字段的轻量查询，不算未读、不取消息预览。
- 只读快照不会阻塞 WAL 模式的写者；写事务与读事务的生命周期都很短。

### 接入域一致性

- `RegisterHarness` 的 deviceId 幂等性在写事务内复查；schema v6 的部分唯一索引提供额外兜底：同一设备同账号只能有一条未吊销 harness。
- 并发注册的后来者读到已提交 harness，返回同一 harness 身份（`created=false`），不会重复分配 ID 或第二次提升 `rev`。
- 迁移遇到历史上重复的 active harness 时，保留最早一条，把其它重复行标为 `revoked_at`（保留行，不硬删）。

## 安全与运维边界（架构层）

- 账号、设备、token 与权限校验都在进程内完成；没有外置鉴权服务。
- 进程内状态（SSE 连接、限流桶、非持久内存）不会跨进程共享，所以不要对同一数据目录运行多个实例。
- 运行所需的目录权限、文件系统加密、主机防火墙、反向代理 TLS 和备份属于部署方责任；详见 [security-boundaries.md](security-boundaries.md)。
- 扩展 API 时，应在 `internal/api` 加路由与输入/错误映射，规则放领域服务，所有 SQL 留在 `internal/store`，并同步更新 `testdata/fixtures/v4` 的共享契约。