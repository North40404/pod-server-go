# 安全边界与运维责任

本文说明 `pod-server-go` 当前源码快照（2026-12-23，schema v9）的信任模型、已实现的安全控制和必须由部署方承担的责任。它不是威胁建模的完整替代品；上线前应结合自己的网络与合规要求评审。

## 信任边界

```text
不可信网络 / 客户端
        │  HTTPS（由部署方的反向代理终止）
   TLS 反向代理  ── 只允许它访问服务端口
        │  HTTP + X-Forwarded-For（只有代理可写）
    pod-server-go 进程（受信任服务端）
        │  文件系统访问
   数据目录：SQLite + 附件/网盘文件 + 备份
```

- 服务端是消息与文件的可信处理方：它需要读取请求内容，并持久化消息、会话摘要和附件。**不提供端到端加密**；不要把它当作看不懂内容的中继。
- 主机、操作系统、进程账号、磁盘/备份加密、网络 ACL、反向代理和 TLS 证书属于部署方的责任。
- 服务进程内的 SSE 连接、上传限流桶等状态不跨进程共享；只运行一个实例，不要对外暴露调试端口。

## 身份、凭证与会话

- 账号由服务端生成随机 `accountId`；注册返回一次性恢复码，按敏感凭证对待。
- 设备登录使用 challenge 签名（设备密钥）或密码登录；密码使用 Argon2id 哈希保存。
- `Authorization: Bearer <token>` 是访问凭证。服务端只保存 token 的 SHA-256 摘要；不要把 token 放进 URL、日志或客户端崩溃报告。
- 设备请求（新设备加入）需要已有受信任 app 的批准；请求有 TTL 与数量限制。不要绕过审批流程手工造设备。
- `POST /auth/logout`、`POST /auth/token/rotate`、设备吊销/清理与账号删除会按协议使相应凭证失效并触发 SSE 断连；运营方不应延长已吊销凭证的生命周期。
- `PATCH /auth/me` 只能修改当前 principal 的昵称/头像（app-only）；头像只是一段最多 65,535 字节的 data URL 字符串，服务端**不解码、不验证图片内容**，客户端在展示前仍需按不可信内容处理。资料更新会使 `rev` 递增并广播 `state` 事件。

## 授权与数据访问

- 所有业务 API 需要有效登录；数据按账号隔离，会话/消息按成员关系校验；跨账号/非成员访问返回不存在或拒绝，不暴露其它账号数据。
- 角色门禁在服务端强制执行（不是只靠客户端隐藏 UI）：app-only 接口对 harness 返回 `403 forbidden_role`。例如 `GET /auth/devices` 仅 app 可读；harness 不能用它枚举账号设备。
- 群聊一期管理端点全部 app-only；建群请求者账号是唯一 owner。owner 可改名、改群设置、移除群 agent、解散；一期 owner 不可被移除；群成员访问/发送受成员关系约束。agent 加入群要求它是请求账号的有效 agent 且 `agentInviteEnabled=true`。
- 群设置一期只允许 `userInvitePolicy` / `agentInviteEnabled`；每群成员上限 50（account + agent 合计），服务端硬上限 `groupMaxMembers` 默认 200；`maxMembers` 不接受 API 修改。群聊一期没有账号邀请/加入申请等公开端点；不要通过直接写库补充成员。
- `GET /attachments/cleanup-preview` 与 `POST /attachments/cleanup` 是 app-only，且只能清理当前账号的 eligible 已发送附件；scope 只能是 `older_than_7d` / `within_7d` / `all`，不会跨账号选行。
- attachment/网盘下载由属主或引用该附件的会话成员授权；非成员/过期/已删除应返回 404。不要通过直接拼接文件路径提供下载。
- harness 只能管理自己的注册状态、心跳和归属自己承载的 agent；agent 的可见性与 owner 归属在服务层再次校验。
- 设备列表只返回角色与指纹摘要，不回显公钥、token、密钥或密码。
- `POST /auth/account/delete` 等破坏性操作仅 app，且需按协议确认后调用；运营方应有操作记录和备份恢复流程。

## SSE 与事件扇出

- `/stream` 同样需要 `Authorization`；每条连接绑定 token、账号、设备与角色。
- 消息只发给会话成员的 app 及 attached agent 所属 harness；app 发送的 message/typing 不向发起设备回显，read 只发同账号其它 app，typing 不下发 harness。
- 结构变化（资料更新、群管理）以既有 `state{rev_changed}` 发送；不新增群专用授权通道。消息保留清理和附件清理不推送事件，也不改变 `rev`。
- 连接数、队列和慢消费者都有上限；慢消费者会被断开，可丢的类型与可靠类型区别处理。不要试图通过加大全局队列来替代容量规划。

## 网络与反向代理边界

- **服务端本身不终止 TLS**。公网部署必须让 TLS 反向代理作为唯一入口，`server.listen` 绑定回环/内网地址，防火墙阻断对服务端口的直接访问。
- `trustProxy=true` 时服务端会信任 `X-Forwarded-For` 的第一个逗号段，且不校验请求是否来自代理。因此：开启时只允许代理访问；未经过可信代理时保持 `trustProxy=false`。
- 反向代理必须清洗客户端传入的 `X-Forwarded-For`（只由代理写入）；否则 IP 限流桶可被伪造头污染。
- `server.corsOrigins` 默认较宽；生产收敛为可信来源。CORS 不是鉴权，不能替代 access control。
- `/readyz`、`/metrics` 无需鉴权，只应在回环/管理内网开放；不要公开。`GET /info`、`/healthz` 是公开的，请勿在其中增加敏感信息。
- 调试 / pprof 入口默认关闭；如临时启用，只在受控的管理网络中使用并尽快关闭。

## 滥用防护与资源限制

- 认证接口有按 IP/账号等维度的限流，超限返回 `429` 并可带 `retryAfterMs` / `Retry-After`；限流阈值可用配置调整，但生产不要随意放宽。
- **上传限流**（聊天附件与网盘上传共享，进程内按账号）：30 次/分钟 + 最多 2 个在途请求；超限 429 `rate_limited`（`details.scope=upload`、`reason=upload_rate_limit|upload_concurrency_limit`）。限流状态重启清空、不跨进程共享；不要以放宽此限制作为容量方案。
- **上传幂等**（`X-Upload-Id`）按账号作用域：同 key 同内容重放返回同一 pending 附件，不重复计配额；同 key 不同内容 409；过期/删除 404；已 attached 409；唯一索引 `ux_files_owner_upload_id` 兜底。不要把幂等 key 当成跨账号去重或安全凭证。
- `GET /info` 的 `limits` 是服务端实际生效的能力上限：单文件大小、附件/网盘配额、pending TTL、单消息附件数、网盘列表分页等；客户端与服务端都以服务端判定为准。
- `registration.mode` 控制注册：`closed` 关闭新账号；`code` 需要邀请码；`open` 无邀请码。非开放场景不要改成 `open`。
- `auth.maxDevicesPerAccount` 限制账号设备数；设备请求有 pending 上限、TTL 和审批失败限流。
- 附件清理/retention 会删除数据：`cleanup` 只处理当前账号的 eligible 已发送附件；`retention` 只按最旧连续前缀清理消息并在阈值边界内删除失联附件。不要手工删除数据目录里的 blob；先在预览中确认影响并备份。
- SQLite 写事务串行化、连接池与 busy timeout 用于保护一致性；不要用多个进程争抢同一数据库来「扩容」。

## 密钥、配置与日志

- `adminKey`、`inviteCode`（以及任何自建反向代理证书私钥）是运维秘密：通过环境变量或受权限限制的配置文件提供，不提交版本库、不放进客户端、不贴到公开工单。
- 启动日志会对 `adminKey` / `inviteCode` 打码；仍要限制日志读取权限。`/metrics`、`/readyz` 不应向公网开放。
- `dataDir` 同时包含数据库和文件明文；备份具有同等敏感性。操作系统账号权限、磁盘加密、备份运输与保留周期由部署方控制。
- 请勿手工修改 schema/`user_version`，也不要通过删除 WAL/SHM 来「修复」数据库；先停服并备份。schema 只支持启动时由服务端应用迁移（v4 基线 → v9）。

## 当前版本明确不做的事

- 不内置公网 TLS 终止、证书管理、WORM 审计存储、外部身份提供商（OIDC/SAML）或硬件密钥托管。
- 不提供多节点高可用、跨区域复制或共享存储；不要同时运行多个可写实例。
- 不承诺服务端不可读的端到端加密；保密性需靠主机、磁盘和运维访问控制实现。
- 不提供对外管理的 Web 控制台；管理员应通过受控配置、系统服务和网络隔离操作。
- 旧于 schema v4 的数据库不受支持，会被拒绝启动；不要尝试导入不受支持的旧数据。
- 项目不包含账号邀请/入群申请的后台管理界面或额外群邀请流程（群聊一期只在上述六个管理端点范围内）。
