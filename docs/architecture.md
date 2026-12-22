# 架构

## 总览

`pod-server-go` 是一个单进程 Go HTTP 服务。它同时处理普通请求/响应 API 和 SSE 长连接，所有持久状态都放在本机数据目录中：

```text
Windows / Android 客户端、harness
              │  HTTPS JSON + Bearer token；SSE /stream
        TLS 反向代理（生产入口；不属于本仓库）
              │  HTTP，仅反向代理可访问
        pod-server-go（单进程）
          api → auth / access / domain（含群聊）/ files / drive
                     │
                   store → SQLite（WAL）
          domain 事件 → sse.Hub → /stream 连接
                     │
              dataDir：数据库、WAL、附件与网盘文件
```

- **不使用**外部数据库、Redis 或消息队列；进程内的 SSE Hub、限流桶和内存状态负责实时扇出。
- 以**单机单实例**为目标；不能用多个进程同时服务同一个数据目录来实现横向扩展。
- 公网部署时，TLS 由反向代理终止；服务端本身按 HTTP 服务运行（见 [deployment.md](deployment.md)）。

## 进程与分层

`cmd/pod-server` 是唯一装配点：解析命令行 → 加载配置 → 打开数据库并迁移 → 构造各领域服务 → 注册路由 → 启动 SSE/retention/清理等后台循环 → 信号优雅退出。它不承载业务规则。

| 包 | 职责 |
| --- | --- |
| `cmd/pod-server` | 入口、配置加载、依赖装配、健康/指标聚合、事件到 SSE 的桥接、retention worker、优雅退出 |
| `internal/api` | HTTP 路由、鉴权/角色门禁、响应信封、错误映射、群聊/资料/附件清理 handler、上传限流、健康/就绪端点 |
| `internal/auth` | 账号与设备、挑战/密码登录、找回、设备请求审批、token、资料（昵称/头像）更新 |
| `internal/access` | harness 注册与心跳、agent attach/detach、结构文档 `/sync` |
| `internal/domain` | 会话、消息、已读游标、typing、幂等与成员权限、群聊规则；产生领域事件与 `rev` 变更 |
| `internal/sse` | 连接登记与订阅、帧编码、重放、队列上限、背压与连接关闭 |
| `internal/files`、`internal/drive` | 聊天附件与网盘：上传（含幂等指纹）、配额、临时文件 TTL、附件清理、retention blob 回收 |
| `internal/store` | 唯一持有 SQL 的包：SQLite 连接、迁移、群聊/retention/上传幂等查询与事务适配 |
| `internal/config`、`internal/buildinfo` | 配置加载/校验/脱敏；版本、提交与构建时间信息 |
| `internal/contracttest` | 历史协议 fixtures 运行器（共享 `testdata/fixtures/v4`），仅测试使用；现状见 [build-and-test.md](build-and-test.md) |

依赖方向是「`api` → 领域服务 → `store`」。`api` 不直接写 SQL；HTTP 细节不进入 `store`。

## 请求与事件的路径

1. 请求经过：请求 ID → 访问日志 → panic 恢复 → CORS → 鉴权 →（需要时）app/harness 角色门禁 → handler。
2. 鉴权使用 `Authorization: Bearer <token>`；成功后把账号、设备与角色写入请求上下文。业务层再检查账号归属、会话/群成员关系、agent owner 与资源状态。
3. 写操作在短事务中落库；成功提交后，领域服务产生事件，`cmd/pod-server` 的 emitter 把它转成 SSE 路由并交给 Hub。SSE 发布是进程内的同步入队，不写数据库。
4. SSE 客户端连接 `/stream`，可以带 `since` 游标；重连时由重放源补发缺失消息，再转入实时流。Hub 对慢消费者、队列和连接数设上限。
5. 结构变化（资料更新、群聊管理、成员/agent 变化）在同一事务中 `BumpRev` 并发送 `state{rev_changed}`；客户端可据此重拉 `GET /sync`。消息保留清理与附件清理不改变 `rev`，也不主动推送。

### 写事务与消息顺序

- SQLite 写事务用 `BEGIN IMMEDIATE` 加短写锁，连接有 busy timeout；写操作串行化，避免先读后写升级锁产生的快照冲突。
- 每条消息在同一事务中分配会话内严格递增的 `seq`、写消息与更新会话摘要；同一会话的「提交 → 发布」路径串行化，保证实时帧顺序与 `seq` 一致。
- 幂等键（例如客户端消息 ID）和唯一约束在同一事务路径上处理；并发重复请求不会造出重复资源。

## 数据与一致性

### SQLite 与 schema v9

- 一个数据目录对应一套 SQLite 数据库（WAL 模式）；附件与网盘文件存放在数据目录内。运行期间不要只拷贝主数据库文件：WAL、SHM 与文件 blob 也要处于一致快照中。
- 启动时 `store.Setup` 应用内嵌迁移。当前 schema 版本为 **v9**；`0001_init.sql` 是 v4 基线，之后逐版本升级：

| 迁移 | 版本 | 内容 |
| --- | --- | --- |
| `0001_init.sql` | v4 | 基础 schema：accounts、devices、tokens、device_roles、device_requests、conversations、conversation_members、messages、files、drive、harness/agent 等 |
| `0002_conversation_activity_index.sql` | v5 | 会话排序表达式索引 `idx_conversations_updated`（`updatedAt DESC, id ASC`） |
| `0003_harness_active_unique.sql` | v6 | 未吊销 harness 的设备级部分唯一索引 `ux_harnesses_device_active`（同账号同设备最多一条 active） |
| `0004_message_retention_floor.sql` | v7 | `conversations.messages_floor_seq`：已清理的最旧连续前缀上界 |
| `0005_group_chat.sql` | v8 | 群聊一期：`group_settings.agent_invite_enabled`、`max_members` 归一到 50、`join_policy=invite_only` 等 |
| `0006_attachment_upload_idempotency.sql` | v9 | `files.upload_id`、`files.upload_fingerprint` 与账号级部分唯一索引 `ux_files_owner_upload_id` |

- 从 v4/v5/v6/v7/v8 启动时会顺序补上增量迁移；早于 v4 的 schema 会被拒绝启动，需要重新建库并重新注册账号。
- 当前 schema 中与近期能力相关的索引还包括：`idx_members_member`（会话列表按账号驱动的查询）、`idx_messages_conv_at`、`idx_conversations_updated`、`ux_files_owner_upload_id` 等。
- 日志、`/readyz` 和 `/metrics` 会报告当前 SQLite 版本与 schema 状态；见 [deployment.md](deployment.md)。

### 一致读与未读统计

- 一次 `GET /conversations` 响应中的 `lastSeq`、未读数、成员与 `lastMessage` 都来自同一只读快照（SQLite 读事务），不会拼接两个提交时刻的数据。
- 会话列表按 `updatedAt DESC, id ASC` 游标分页；查询先以 `conversation_members` 的 `idx_members_member` 圈定当前账号的活跃成员会话，再回表排序，避免扫描其它账号的全局活动索引。
- 同一原因，`GET /sync` 的 `rev` 与整份结构文档来自同一个只读快照；`/sync` 只读取结构字段，不算未读、不取消息预览；会话超过 2000 条时置 `truncated:true`，客户端不得据此删除本地未知会话。
- 未读数是按页内会话对 `messages` 做**精确 COUNT**（按 `readSeq` 与发送者过滤，不含系统消息和自己的消息），不是估算值。
- 只读快照不会阻塞 WAL 模式的写者；写事务与读事务的生命周期都很短。

### 消息分页、warm start / backfill 与 retention 水位

- `GET /conversations/{id}/messages` 的排序唯一权威是 `seq`，支持最新一页、`beforeSeq`（排他上界）与 `afterSeq`（排他下界）；响应带 `hasMore`、`headSeq`、`tailSeq`、`lastSeq` 与 `retainedFromSeq`。
- 客户端 warm start / backfill 复用这套接口：先 `GET /sync` 建立结构视图，再用 `beforeSeq` / `afterSeq` 补齐会话窗口；服务端没有单独的 warm/backfill 端点，也不会因抓取历史而改变客户端游标。
- 服务端消息保留清理（默认 `retention.mode=cleanup`）只删除每会话最旧端的连续前缀，并在 `conversations.messages_floor_seq` 记录已清理上界：`retainedFromSeq = messages_floor_seq + 1`，指出服务端仍可提供的最小 `seq`。`seq`、`last_seq` 与 `rev` 均不重写，不产生中间空洞。
- 清理阈值 = `max(每会话条数边界, 消息时间边界)`，再受未过期幂等键的最小 `seq` 限制；默认每会话最多保留 1000 条、按消息 `at` 超过 30 天清理、每批最多 500 条、每 60 分钟扫一轮；`mode=full` 显式关闭。
- 清理事务同时删除最旧前缀消息；指向被删区间的存活回复 `reply_to_*` 置空；失去最后一个 chat 引用的附件标记 `deleted_at` 并在提交后删除 blob；客户端通过 `retainedFromSeq` 识别已清理下界。
- `messages` 的 `afterSeq` 续补以 `retainedFromSeq` 为下界；`hasMore` 在最新页按 `lastSeq`、在旧方向按 `retainedFromSeq` 计算。

### 上传幂等、配额与附件清理

- `POST /attachments` 先校验文件名、`Content-Length`、单文件上限与配额快路径，再边收边写 `buffer/<id>.part`；写完 fsync → rename 到 `files/<id>`，最后在事务内二次检查配额并写 `files` 行。失败会清理临时 blob。
- 可选 `X-Upload-Id`（1–64 个 `[A-Za-z0-9_-]`）按账号幂等：同一 key + 相同请求指纹（解码后的文件名、声明长度、正文 SHA-256）命中 pending 附件时返回同一 `file` 与当前 `usage`，不重复计配额；同 key 不同内容返回 409；过期/已删除返回 404；已 attached 返回 409。并发同 key 由事务内复查与 `ux_files_owner_upload_id` 部分唯一索引兜底。
- 上传限流是进程内**按账号**滑动窗口：附件与网盘上传共享 30 次/分钟、同时最多 2 个在途请求；超限返回 429 `rate_limited`（`details.scope=upload`，带 `retryAfterMs`/`Retry-After`）。限流桶重启后清空，不跨进程共享。
- 附件清理（app-only）：`GET /attachments/cleanup-preview` 按 `serverNow - 7d` 给出 7 天分桶（只统计 eligible 的已发送附件；`usage` 含 pending）；`POST /attachments/cleanup` 以严格 scope（`older_than_7d` / `within_7d` / `all`）在事务内重新选行，只标记 `files.deleted_at` 并在提交后删 blob；不改 messages / message_attachments / ref_count，不删除消息引用元信息。
- 上传限流、上传幂等与附件清理都不改变 `rev`；附件清理和 retention 删除 blob 后，下载对应附件将不再可用。

### 群聊一期

- 群聊复用现有 `conversations` / `conversation_members` / `messages` / `/sync` / SSE：群是 `type=group` 的会话；成员包括账号与 agent（agent 固定 member 角色）。
- 一期管理端点只有六个（见 [api-and-protocol.md](api-and-protocol.md)）：建群、改名、更新两项设置、添加自己的 agent、移除群 agent、解散。请求者账号是唯一 owner；owner 不可被移除，解散后群路径按不存在处理。
- 群设置只允许 `userInvitePolicy`（`owner_only` / `all_members`）与 `agentInviteEnabled`；每群 `maxMembers` 固定为 50，服务端硬上限由 `groupMaxMembers` 控制（默认 200），一期不可通过 API 改 `maxMembers`。`agentInviteEnabled=false` 时不能加入 agent。
- 群管理操作在事务内 `BumpRev`，成功后向成员的账号 app 连接发送既有 `state{rev_changed}`（不新增群专用 SSE 通道）。群消息的发送、分页、已读、未读与 DM 使用同一套规则。

### 资料与头像

- `PATCH /auth/me` 是 app-only、只作用于当前 principal 的资料更新：`nickname`（1–32 Unicode 码点，trim 后空值归为默认昵称，禁控制字符）与 `avatar`（data URL 字符串，最长 65,535 字节；空串可清空；仅长度兜底，不解码、不校验图片格式）至少提供一项。
- 成功后同一写事务更新账号并 `BumpRev`，提交后发送 `state{rev_changed}`；客户端通过 `/sync` 取得新的账号资料。

### 接入域一致性

- `RegisterHarness` 的 deviceId 幂等性在写事务内复查；`ux_harnesses_device_active` 提供额外兜底：同一设备同账号只能有一条未吊销 harness。
- 并发注册的后来者读到已提交 harness，返回同一 harness 身份（`created=false`），不会重复分配 ID 或第二次提升 `rev`。
- 迁移遇到历史上重复的 active harness 时，保留最早一条，把其它重复行置 `revoked_at`（保留行，不硬删）。

## 安全与运维边界（架构层）

- 账号、设备、token 与权限校验都在进程内完成；没有外置鉴权服务。
- 进程内状态（SSE 连接、上传限流桶、非持久内存）不会跨进程共享，所以不要对同一数据目录运行多个实例。
- 上传、附件清理与 retention 都会直接改变数据目录中的文件或消息；生产操作前先读 [deployment.md](deployment.md)，保持备份与恢复演练。
- 运行所需的目录权限、文件系统加密、主机防火墙、反向代理 TLS 和备份属于部署方责任；详见 [security-boundaries.md](security-boundaries.md)。
- 扩展 API 时，应在 `internal/api` 加路由与输入/错误映射，规则放领域服务，所有 SQL 留在 `internal/store`，并保持协议 v4 与现有 fixtures 的兼容；当前契约 fixtures 的历史口径见 [build-and-test.md](build-and-test.md)。
