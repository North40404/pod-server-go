# API 与协议概览（协议 v4）

`pod-server-go` 实现 **Pod App 协议 v4**。`GET /info` 的 `protocol` 为 `4`；服务端的版本、注册模式、能力上限也由该端点宣告。本文只给出接口分组与使用约定，不是字段级规范；客户端实现以协议 v4 与共享契约 fixtures（`testdata/fixtures/v4`）为准。

## 传输与通用约定

- 除 `/stream` 使用 SSE 外，API 使用 HTTP + JSON（UTF-8）；没有单独的 `/v1` 路径前缀。
- 需要鉴权的端点带 `Authorization: Bearer <token>`。token 绑定账号、设备与角色（`app` 或 `harness`）。
- 成功响应采用 `{"ok":true, ...}` 信封；失败采用 `{"ok":false,"code":"...","message":"...","details":{...}}`，HTTP 状态与 `code` 对应。未知路由同样返回 JSON `not_found`，不返回 HTML。
- `X-Request-Id` 可由调用方带入（合法值会回显），否则服务端生成并在响应头返回，方便日志关联。
- 限流返回 429、未就绪返回 503；若 `details.retryAfterMs` 存在，响应也会带 `Retry-After` 头。
- 默认允许跨域（`server.corsOrigins` 可收紧）；预检 `OPTIONS` 返回 204。生产请只放行可信来源。

## 鉴权与角色

| 角色 | 谁能拿到 | 说明 |
| --- | --- | --- |
| `app` | 用户设备 | 桌面/移动客户端。设备管理、agent 管理、账号级操作通常是 app-only。 |
| `harness` | 本地 harness 设备注册 | 注册/心跳/attach 自己的 agent、接收归属 agent 的会话事件。 |

- 账号注册与设备登录：`POST /auth/register`（公开）、`POST /auth/challenge` → `POST /auth/login`（设备密钥签名）、`POST /auth/login/password`；找回走 `/auth/recover/challenge` → `/auth/recover`。
- 新设备通过 `/auth/device-requests` 由已信任的 app 批准；pending 请求有 TTL 与限流。
- 登录相关 token 生命周期：`POST /auth/token/rotate`、`POST /auth/logout`、`GET /auth/me` 需要登录。
- 角色门禁在服务端强制：越权返回 403 `forbidden_role`。例如 `GET /auth/devices` 仅 app；harness 读取会得到 403。

## 接口分组

> 以下是按 `internal/api` 路由表整理的**路径概览**，不是完整字段表。方法不匹配/路径不存在按未知路由处理。

### 运维与身份

| 方法与路径 | 鉴权 | 用途 |
| --- | --- | --- |
| `GET /` | 公开 | 最小服务身份 JSON（`ok/name/version/protocol/endpoints`） |
| `GET /healthz` | 公开 | 存活探针（不访问数据库） |
| `GET /readyz` | 公开 | 就绪探针（7 项真实检查；不就绪返回 503） |
| `GET /info` | 公开 | 协议版本、注册模式、服务器时间、能力与上限 |
| `GET /metrics` | 公开 | Prometheus 文本指标；仅应暴露在内网/本机 |

### 账号、设备与设备信任

- 公开：`POST /auth/register`、`POST /auth/challenge`、`POST /auth/login`、`POST /auth/login/password`、`POST /auth/recover/challenge`、`POST /auth/recover`、`POST /auth/device-requests`、`GET /auth/device-requests/{requestId}`。
- 需要登录：`POST /auth/token/rotate`、`POST /auth/logout`、`GET /auth/me`。
- app-only：`GET /auth/devices`、`GET /auth/device-requests`、`POST /auth/device-requests/{requestId}/approve`、`.../reject`、`PATCH /auth/devices/{deviceId}`、`DELETE /auth/devices/{deviceId}`、`POST /auth/devices/{deviceId}/purge`、`POST /auth/account/delete`。
- 设备改名只允许当前设备（其它设备返回 `forbidden_device`）；设备列表含已吊销设备并带角色与指纹摘要，不回显公钥或凭证。

### 会话与消息（全部需要登录）

| 方法与路径 | 用途 |
| --- | --- |
| `POST /conversations`、`GET /conversations` | 创建/分页列出会话（`dm_agent` 等协议 v4 支持的会话类型） |
| `GET /conversations/{id}` | 读取会话与成员摘要 |
| `GET /conversations/{id}/messages`、`POST /conversations/{id}/messages` | 消息分页/发送（支持客户端幂等键、引用、附件与 mentions） |
| `POST /conversations/{id}/read` | 推进当前设备的已读游标 |
| `POST /conversations/{id}/typing` | 发布 typing 状态（瞬态，不落库） |

- 会话列表用 `updatedAt DESC, id ASC` 的游标分页，含最后消息预览与精确未读数。
- 会话访问受成员关系约束；非成员看不到会话与消息。消息发送支持幂等重试，不重复分配 `seq`。

### 实时：SSE

- `GET /stream`（需要登录，`Authorization` 头带 token）；可选 `since` 重连游标，服务端先补发缺失消息，再接实时流。
- 帧是 SSE `data:` 中的 JSON，`kind` 包括 `message`、`read`、`typing`、`state` 与设备请求等控制帧。
- 投递规则：消息发往会话内 account 成员的 app 连接及 attached agent 的归属 harness；app 发起的 message/typing 不回显到发起设备，read 只发同账号其它 app 连接，typing 不下发 harness。
- Hub 限制连接数、队列与慢消费者；可丢帧（如 typing）与可靠帧区分对待，并记录丢帧指标。

### 同步

- `GET /sync?sinceRev=<rev>`：返回账号视角的结构文档（account、devices、cursors、conversations 及 members、agents、harnesses）。
- `sinceRev` 缺省/0 为全量；与当前 `rev` 相同（或客户端超前）返回 `unchanged:true` 且不带 `doc`。
- `doc.rev` 与文档内容来自同一只读快照；会话超过阈值时返回 `truncated:true`，客户端不得据此删除本地会话。

### 附件与网盘（需要登录）

- 聊天附件：`POST /attachments`（原始字节上传，带 `X-File-Name`）、`GET /attachments/usage`、`GET /attachments/{id}`、`DELETE /attachments/{id}`。
- 网盘：`GET /drive`、`GET /drive/usage`；`POST /drive/folders`、`PATCH/DELETE /drive/folders/{id}`；`POST /drive/files`、`GET/PATCH/DELETE /drive/files/{id}`；`POST /drive/import`。
- 上传受单文件大小、配额、附件 TTL、单消息附件数等配置限制；实际生效值以 `/info` 的 `limits` 为准。

### harness、agent 与接入（P5）

- harness 自身：`POST /harnesses`（按 deviceId 幂等注册）、`PATCH /harnesses/{id}`、`POST /harnesses/{id}/heartbeat`、`POST /agents/{id}/attach`。
- app 管理：`GET /harnesses`、`POST/GET /agents`、`PATCH/DELETE /agents/{id}`。
- app 或 harness 自身（服务层再校验归属）：`GET/DELETE /harnesses/{id}`、`GET /harnesses/{id}/acks`、`GET /agents/{id}`、`POST /agents/{id}/detach`。
- 同一账号下，未吊销 harness 每设备最多一条；注册在写事务内幂等复查，schema v6 的部分唯一索引提供兜底。

## 响应与错误约定

- 成功：`HTTP 200` + `{"ok":true,...}`。创建类接口可附带 `created` 表示是否幂等命中。
- 失败：`HTTP 4xx/5xx` + `{"ok":false,"code":"<code>","message":"<message>"}`；`details` 只在协议白名单字段内出现。常见 `code` 包括 `invalid_token`、`forbidden_role`、`forbidden_device`、`rate_limited`、`unavailable`、`not_found`。
- 500 只返回通用「服务器内部错误」，内部细节仅进日志。
- `GET /info` 的字段是协议冻结形状：客户端/集成方应以 `protocol` 为版本闸门，并读取 `limits`、`registrationMode`、`serverTime`、`maxDevicesPerAccount`。

## 兼容性口径

- 1.0.0 只承诺 **协议 v4**；服务端与客户端共享 `testdata/fixtures/v4` 中的契约用例。
- `/info` 的 `protocol` 是机器可读的版本校验点；客户端连接时先检查它，再发业务请求。
- 字段增补、错误码与安全修复需保持 v4 兼容；破坏性变化必须升协议版本，不能悄悄变成另一套语义。