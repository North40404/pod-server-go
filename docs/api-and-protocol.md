# API 与协议概览（协议 v4）

`pod-server-go` 实现 **Pod App 协议 v4**。`GET /info` 的 `protocol` 为 `4`；服务端的版本、注册模式、能力上限也由该端点宣告。本文给出当前源码快照（2026-12-23，schema v9）的接口分组与使用约定，不是字段级规范；字段细节以协议 v4 与共享契约 fixtures（`testdata/fixtures/v4`）为准，本页与源码冲突时以源码和运行中的 `/info` 为准。

## 传输与通用约定

- 除 `/stream` 使用 SSE 外，API 使用 HTTP + JSON（UTF-8）；没有单独的 `/v1` 路径前缀。
- 需要鉴权的端点带 `Authorization: Bearer <token>`。token 绑定账号、设备与角色（`app` 或 `harness`）。
- 成功响应采用 `{"ok":true, ...}` 信封；失败采用 `{"ok":false,"code":"...","message":"...","details":{...}}`，HTTP 状态与 `code` 对应。未知路由同样返回 JSON `not_found`。
- `X-Request-Id` 可由调用方带入（合法值会回显），否则服务端生成并在响应头返回。
- 限流返回 429、未就绪返回 503；若 `details.retryAfterMs` 存在，响应也会带 `Retry-After` 头。
- 默认允许跨域（`server.corsOrigins` 可收紧）；预检 `OPTIONS` 返回 204。生产请只放行可信来源。

## 鉴权与角色

| 角色 | 谁能拿到 | 说明 |
| --- | --- | --- |
| `app` | 用户设备 | 桌面/移动客户端。设备管理、agent 管理、群管理、账号级操作通常为 app-only。 |
| `harness` | 本地 harness 设备注册 | 注册/心跳/attach 自己的 agent、接收归属 agent 的会话事件。 |

- 账号注册与设备登录：`POST /auth/register`（公开）、`POST /auth/challenge` → `POST /auth/login`（设备密钥签名）、`POST /auth/login/password`；找回走 `/auth/recover/challenge` → `/auth/recover`。
- 新设备通过 `/auth/device-requests` 由已信任的 app 批准；pending 请求有 TTL 与限流。
- 登录相关 token 生命周期：`POST /auth/token/rotate`、`POST /auth/logout`、`GET /auth/me` 需要登录；`PATCH /auth/me` 仅 app。
- 角色门禁在服务端强制：越权返回 403 `forbidden_role`。例如 `GET /auth/devices` 仅 app；harness 读取会得到 403。
- `PATCH /auth/me`（app-only，仅当前 principal）更新 `nickname` / `avatar`，两个字段可选但至少一项；头像为 data URL 字符串（≤65,535 字节，空串清空，不解码校验图片格式）；昵称 1–32 码点。成功后 `BumpRev` 并发送 `state{rev_changed}`。

## 接口分组

> 以下是按 `internal/api` 路由表整理的**路径概览**，不是完整字段表。方法不匹配/路径不存在按未知路由处理。

### 运维与身份

| 方法与路径 | 鉴权 | 用途 |
| --- | --- | --- |
| `GET /` | 公开 | 最小服务身份 JSON（`ok/name/version/protocol/endpoints`） |
| `GET /healthz` | 公开 | 存活探针（不访问数据库） |
| `GET /readyz` | 公开 | 就绪探针（7 项：`db` / `schema` / `dataDir` / `disk` / `wal` / `backup` / `sse`；不就绪返回 503） |
| `GET /info` | 公开 | 协议版本、构建版本、注册模式、服务器时间、`limits` 与上限 |
| `GET /metrics` | 公开 | Prometheus 文本指标；仅应暴露在内网/本机 |

### 账号、设备与设备信任

- 公开：`POST /auth/register`、`POST /auth/challenge`、`POST /auth/login`、`POST /auth/login/password`、`POST /auth/recover/challenge`、`POST /auth/recover`、`POST /auth/device-requests`、`GET /auth/device-requests/{requestId}`。
- 需要登录：`POST /auth/token/rotate`、`POST /auth/logout`、`GET /auth/me`；`PATCH /auth/me` 为 app-only 的资料更新。
- app-only：`GET /auth/devices`、`GET /auth/device-requests`、`POST /auth/device-requests/{requestId}/approve`、`.../reject`、`PATCH /auth/devices/{deviceId}`、`DELETE /auth/devices/{deviceId}`、`POST /auth/devices/{deviceId}/purge`、`POST /auth/account/delete`。
- 设备改名只允许当前设备（其它设备返回 `forbidden_device`）；设备列表含已吊销设备并带角色与指纹摘要，不回显公钥或凭证。

### 会话与消息（全部需要登录）

| 方法与路径 | 用途 |
| --- | --- |
| `POST /conversations`、`GET /conversations` | 创建/分页列出会话（`dm_agent`、`group` 等协议 v4 支持的会话类型） |
| `GET /conversations/{id}` | 读取会话与成员摘要 |
| `GET /conversations/{id}/messages` | 消息分页：`latest`（无锚）、`beforeSeq`、`afterSeq`（锚互斥） |
| `POST /conversations/{id}/messages` | 发送消息（客户端幂等键、引用 `replyTo`、附件、mentions） |
| `POST /conversations/{id}/read` | 推进当前设备的已读游标 |
| `POST /conversations/{id}/typing` | 发布 typing 状态（瞬态，不落库） |

- 会话列表用 `updatedAt DESC, id ASC` 的游标分页，含最后消息预览与精确未读数；查询按当前账号成员关系驱动。
- 消息页按 `seq` 升序返回，带 `hasMore`、`headSeq`、`tailSeq`、`lastSeq` 与 `retainedFromSeq`。`retainedFromSeq` 是服务端当前仍可提供的最小 `seq`（`messages_floor_seq + 1`；未清理时为 1）。
- 会话访问受成员关系约束；非成员看不到会话与消息。消息发送支持幂等重试，不重复分配 `seq`。
- **消息保留清理**（默认开启，见 [deployment.md](deployment.md)）：只删除每会话最旧端连续前缀，`seq`/`lastSeq`/`rev` 不重写；旧消息被清后 `retainedFromSeq` 上升。客户端应把 `retainedFromSeq` 当作历史可用下界，不应把被清理区段当作缺口或重发请求。

### 群聊一期（全部 app-only、需要登录）

| 方法与路径 | 用途 |
| --- | --- |
| `POST /groups` | 建群；请求者 account 为唯一 owner；body：`name`、可选 `agentIds`、可选 `settings` |
| `PATCH /groups/{gid}` | 改名（owner） |
| `PATCH /groups/{gid}/settings` | 更新 `userInvitePolicy` / `agentInviteEnabled`（owner；两项开关，`maxMembers` 不可改） |
| `POST /groups/{gid}/members` | 有效 account 成员添加自己的 agent（body：`agentId`；`agentInviteEnabled=false` 时拒绝） |
| `DELETE /groups/{gid}/members/{memberKind}/{memberId}` | owner 移除成员；一期只允许移除 agent，owner 不可被移除 |
| `POST /groups/{gid}/dissolve` | owner 解散群（不可恢复；之后该群路径按不存在处理） |

- 群名 1–40 Unicode 码点、禁控制字符；`name` trim 后归一。群设置 `userInvitePolicy` 只能是 `owner_only` 或 `all_members`，`agentInviteEnabled` 是布尔值。
- 一期每群 `maxMembers` 固定 50（account + agent 合计）；服务端硬上限 `groupMaxMembers` 默认 200。群聊一期公开端点只有上表六个，账号邀请/加入申请等流程不在本期 API 范围内。
- 群是一个 `type=group` 的会话：消息发送/分页/已读/typing/同步与 DM 共用既有接口；群管理成功会 `BumpRev` 并发送 `state{rev_changed}`（不新增群专用 SSE 帧）。

### 实时：SSE

- `GET /stream`（需要登录，`Authorization` 头带 token）；可选 `since` 重连游标，服务端先补发缺失消息，再接实时流。
- 帧是 SSE `data:` 中的 JSON，`kind` 包括 `message`、`read`、`typing`、`state`、`device_request`、`closed` 等；`state{rev_changed}` 也会因资料更新和群聊管理等结构变更发出。
- 投递规则：消息发往会话内 account 成员的 app 连接及 attached agent 的归属 harness；app 发起的 message/typing 不回显到发起设备，read 只发同账号其它 app 连接，typing 不下发 harness。
- Hub 限制连接数、队列与慢消费者；可丢帧（如 typing）与可靠帧区分对待，并记录丢帧指标。
- 消息保留清理和附件清理**不修改 `rev`、不发送 SSE 帧**；客户端通过下一次消息分页的 `retainedFromSeq` 观察保留水位。

### 同步与历史补拉

- `GET /sync?sinceRev=<rev>`：返回账号视角的结构文档（account、devices、cursors、conversations 及 members、agents、harnesses）。
- `sinceRev` 缺省/0 为全量；与当前 `rev` 相同（或客户端超前）返回 `unchanged:true` 且不带 `doc`。
- `doc.rev` 与文档内容来自同一只读快照；会话超过 2000 条时返回 `truncated:true`，客户端不得据此删除本地未知会话。`/sync` 不计算未读、不读取消息预览。
- warm start / backfill 使用既有接口组合：`GET /sync` 建立结构视图 → `GET /conversations/{id}/messages` 用 `beforeSeq` 补更早、`afterSeq` 续更新；没有单独的 warm/backfill 端点。
- 历史回填以 `retainedFromSeq` 为下界；被清理的前缀不产生中间空洞，`hasMore` 语义见上。

### 附件、清理与网盘（需要登录）

- 聊天附件：`POST /attachments`（裸字节上传；必填 `X-File-Name`、`Content-Length`；可选 `X-Upload-Id` 幂等）、`GET /attachments/usage`、`GET /attachments/{id}`、`DELETE /attachments/{id}`。
- 上传受单文件大小、账号配额、pending TTL、单消息附件数等 `limits` 限制；实际生效值以 `/info` 的 `limits` 为准。默认：单文件 100 MiB、附件配额 1 GiB、pending TTL 1 小时、单消息附件 10 个。
- **`X-Upload-Id` 幂等**：1–64 个 `[A-Za-z0-9_-]`，按账号作用域。同 key + 相同请求指纹（decoded filename、`Content-Length`、正文 SHA-256）命中 pending 附件时返回同一 `file` 与当前 `usage`，不重复计配额；同 key 不同内容 → 409 `conflict`（`reason=upload_id_reuse`）；过期/已删除 → 404；已 attached → 409。无该 header 时保持旧的上传行为。
- **上传限流**（附件与网盘上传共享）：每账号 30 次/分钟滑动窗口、最多 2 个在途请求；超限返回 429 `rate_limited`，`details.scope=upload`、`reason=upload_rate_limit|upload_concurrency_limit`，并带 `retryAfterMs`/`Retry-After`。限流为进程内内存状态，重启清空。
- **附件清理（app-only）**：`GET /attachments/cleanup-preview` 返回 `cutoffAt`（`serverNow - 7d`）、`buckets`（固定顺序 `older_than_7d` / `within_7d` / `all`，只计当前账号已发送且未删除的 eligible 附件）与实时 `usage`（含 pending；可大于 `all` 桶）。
- `POST /attachments/cleanup` 的 `scope` 严格为 `older_than_7d` / `within_7d` / `all` 之一；在事务内按当下时间重选 eligible 行，只标记 `files.deleted_at` 并提交后删 blob，返回 `removedFiles` / `removedBytes` / 新 `usage`。不删除消息、不清理 `message_attachments` 引用行；清理后对应附件下载不再可用。
- 网盘：`GET /drive`、`GET /drive/usage`；`POST /drive/folders`、`PATCH/DELETE /drive/folders/{id}`；`POST /drive/files`、`GET/PATCH/DELETE /drive/files/{id}`；`POST /drive/import`。

### harness、agent 与接入

- harness 自身：`POST /harnesses`（按 deviceId 幂等注册）、`PATCH /harnesses/{id}`、`POST /harnesses/{id}/heartbeat`、`POST /agents/{id}/attach`。
- app 管理：`GET /harnesses`、`POST/GET /agents`、`PATCH/DELETE /agents/{id}`。
- app 或 harness 自身（服务层再校验归属）：`GET/DELETE /harnesses/{id}`、`GET /harnesses/{id}/acks`、`GET /agents/{id}`、`POST /agents/{id}/detach`。
- 同一账号下，未吊销 harness 每设备最多一条；注册在写事务内幂等复查，迁移 0003 引入的部分唯一索引 `ux_harnesses_device_active` 提供兜底。

## 响应与错误约定

- 成功：`HTTP 200` + `{"ok":true,...}`。创建类接口可附带 `created` 表示是否幂等命中。
- 失败：`HTTP 4xx/5xx` + `{"ok":false,"code":"<code>","message":"<message>"}`；`details` 只在协议白名单字段内出现。常见 `code` 包括 `invalid_request`、`invalid_token`、`forbidden_role`、`forbidden_device`、`rate_limited`、`unavailable`、`not_found`、`conflict`；资料更新会返回 `invalid_nickname` / `invalid_avatar`，群聊会返回 `invalid_group_name` / `invalid_member` 等。
- 上传幂等冲突的稳定原因为 `details.reason=upload_id_reuse`；非法 `X-Upload-Id` 为 400 `invalid_request`（`invalid_upload_id`）。
- 500 只返回通用「服务器内部错误」，内部细节仅进日志。
- `GET /info` 是协议形状的版本闸门：客户端/集成方读取 `protocol`、`limits`、`registrationMode`、`serverTime`、`maxDevicesPerAccount` 与 `version`。`limits` 包含 `fileMaxBytes`、`attachmentQuotaBytes`、`attachmentPendingTtlMs`、`driveFileMaxBytes`、`driveQuotaBytes`、`maxAttachmentsPerMessage`、`driveListLimit`。

## 兼容性口径

- 当前源码快照继续承诺 **协议 v4**；服务端与客户端共享 `testdata/fixtures/v4` 中的契约用例（fixtures 当前仍为 4.4.1 的历史基线，现状见 [build-and-test.md](build-and-test.md)）。
- `/info` 的 `protocol` 是机器可读的版本校验点；客户端连接时先检查它，再发业务请求。
- 字段增补、错误码与安全修复需保持 v4 兼容；破坏性变化必须升协议版本，不能悄悄变成另一套语义。
