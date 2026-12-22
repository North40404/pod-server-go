# Pod App 协议 v4 · 共享 fixtures（P1 最小集 + Batch 2 扩容 + 登录与设备信任 v0.4）

- **位置**：`project-dev/pod-server-go/testdata/fixtures/v4/`（工作区根视角）（协议草案 §12、06 §10.1、评审报告 §5-1 指定的唯一根目录）。
- **用途**：三端（Go 服务端、Rust core、P5 桥接）共用的**契约测试数据**，是 P1 退出标准的输入。fixtures 只描述「请求/帧/期望」，**不含实现代码**，不联网、不构建。
- **权威**：`docs/pod-app/rust-rewrite/protocol/protocol-v4-草案.md`（下称「草案」）> `docs/pod-app/rust-rewrite/protocol/登录与设备信任规范-v0.4.md`（下称「v0.4 规范」）> `00-约定.md` v0.3 > 01–06 分册细则。登录/设备信任/找回语义以 v0.4 规范为准；与实现冲突处见 §9「冲突记录」，fixtures 按「生产代码优先」记录并标注待回填。
- **规模**：**15 个 JSON（1 个 seed + 14 个 pack）/ 508 个 case**（4.4.1；4.4.0 为 508 case、4.3.0 为 433 case、4.2.0 为 422 case、4.1.0 为 9 个文件 / 219 case）。
- **版本**：`fixturesVersion = "4.4.1"`（对应 `protocol=4`；`4.4.1` = 在 4.4.0 上修正 pending create 请求体为嵌套 `device{}`，与注册/规范一致；`4.4.0` = 登录与设备信任 v0.4 同步：删除配对码/明文恢复码，注册改为 `recoveryPubkey` + 持有证明，登录 canonical 含 role，新增 `/auth/login/password`、device-requests pending 全链路、恢复种子找回、设备 `fingerprint`/`device_roles`、SSE `device_request` 帧；schema 基线 v4，protocol 仍为 4）。**协议一改，fixtures 同 PR 改，并升 `fixturesVersion`**（见 §9）。
- **账号口径（4.4.1）**：fixtures 只出现两种 accountId——seed 固定测试 ID `acc0000000001/…/acc0000000003`（13 字符 Crockford base32、无前缀语义）与注册流程捕获的随机 accountId（用 `${accountId}` 占位、断言 `/^[0-9abcdefghjkmnpqrstvwxyz]{13}$/`）；**不存在 username 字段/错误码**，旧 `u1` 不再被接受。每台设备有稳定 `deviceId`+`fingerprint`，角色由 `device_roles` 授权（一台设备可同时有 app+harness）。
- **密钥安全**：设备密钥为 **RFC 8032 §7.1 Test 1/2/3 公开测试向量**；恢复种子/恢复密钥为由公开标签 SHA-256 派生的**固定公开测试值**（26 字符 Crockford 种子 → HKDF-SHA256 → ed25519，见 `auth/01` materials）；所有 token 为固定测试串（`seed/base.json` 的 `tokenAliases`）。**禁止**把任何真实设备密钥、恢复种子、生产 token、口令写入本目录。

---

## 1 文件清单

| 文件 | 说明 |
|---|---|
| `seed/base.json` | 最小种子（4.4.0：schema v4 口径）：账号 acc0000000001/acc0000000002/acc0000000003（各带 `recoveryPubkey`，无 username）、设备 d1..d5（各带 16 位 `fingerprint` 与 `roles`→`device_roles`；d1/d2 同持 app+harness、d3 为 harness）、token 别名、好友 acc0000000001↔acc0000000002、agent a1/a2、harness h1、会话 c1(dm_user)/c2(dm_agent)、消息 m1..m7、每设备 readSeq、id 序号（无 account 号段）。**不含** `recovery_hash`/明文恢复码/配对码。 |
| `auth/01-canonical-vectors.json` | **4.4.0 重写**：RFC 8032 Test1/2/3 device 密钥对；恢复种子位序/HKDF 派生/指纹向量；v0.4 六个 canonical 域的精确字节（`pod-v4-login` 含 role、`pod-v4-password-login`、`pod-v4-recovery-proof`、`pod-v4-device-request` roles 字典序、`pod-v4-approve-device`、`pod-v4-recover`）；固定签名/验签、改一字节失败、格式非法 400 映射。20 case。 |
| `auth/02-register-login.json` | **4.4.0 重写**：空库注册（随机 accountId、默认昵称、`recoveryPubkey`+`recoveryProof`、响应不含恢复码）→ challenge → 签名登录（canonical 含 role）→ token 轮换/登出；密码+设备签名登录 `/auth/login/password`（成功/错密码/错签名/nonce 消费/harness-only 403）；设备列表 `roles`/`fingerprint`；**新设备 pending 全链路**（创建→SSE created→requestToken 轮询→app pending 列表→批准→SSE resolved→新设备登录；拒绝→终态 409；已批准幂等；requestToken 幂等轮换；pending ≤2；纯 harness 批准+登录；**create 请求体为嵌套 `device{}`，与注册一致**）；**恢复种子找回闭环**（旧恢复私钥签 `pod-v4-recover`、旧设备/旧 token/旧密码失效、新种子二次找回、旧种子/错误签名失败不改状态、反枚举、失败桶不锁账号；**只带 recoveryPubkey 的 challenge/recover 种子找回**）；固定时钟/nonce 的 `requiresTestHook` 逐字节 replay（pinned 账号由 setup 注入）。110 case。 |
| `attachments/01-upload-bind-download.json` | **4.2.0 新增**：裸字节上传（pending/usage/expiresAt/mime 白名单）→ 绑定消息（回填 name/size/mime、事务失败保持 pending）→ 下载授权（属主/会话成员 200，非成员/过期/删除 404，`?token=` 401，无 Range）→ DELETE（pending 200 / attached 409）→ 配额与单文件 413。34 case。 |
| `conversations/01-create-and-send.json` | `dm_agent` 创建（created:true / created:false / 可见性 403 / 404 / 角色 403）→ app 发消息完整 `Message` → 幂等重放 `duplicate:true` → 同 clientMsgId 异体 409 → harness `asAgentId` 回复 → replyTo/mentions（4.3.0 起 `mentions[].name` 为发送时昵称快照，客户端伪造值被覆盖）/空消息/超长/非成员 404 → 会话详情与列表摘要。 |
| `conversations/02-page-and-read.json` | `beforeSeq`/`afterSeq`/无锚/空页/非法参数（invalid_seq/invalid_limit/invalid_cursor）；每设备 read 回执（夹取、不回退、harness 403）；未读精确计数（排除本人、自己 agent 计入）；`read` 帧只推同账号其它 app 连接、不下发 harness。 |
| `conversations/03-typing.json` | **4.2.0 新增**：typing start/stop 与 `expiresAt=at+5000`、帧只发同会话其它 app 连接（不下发 harness）、同账号其它设备收帧、每设备每会话 ≥2s 限流 429、非成员/不存在 404、不 bump rev、不计未读。14 case。 |
| `drive/01-list-folders-files.json` | **4.2.0 新增**：根/子层列表（folders 全量带 fileCount、files 游标分页、`q` 全盘搜索忽略 folder、usage、nextCursor）→ 文件夹 CRUD（建/改名/防环/`mode=move|purge`）→ 文件上传/改名/移动/下载/删除 → 聊天附件 `POST /drive/import`（复制新 id、源生命周期不变）→ 游标域绑定 400、invalid_limit、413。51 case。 |
| `groups/01-create-invite.json` | **4.2.0 新增 · R2 预留**：建群默认设置/owner 成员/同 owner agent、跨 owner 400、群名与上限 400；成员直加与 maxMembers/maxAgents/limit_below_current；邀请-接受状态机（accepted/已决定 409/上限失败/memberInvite 开关）；joinPolicy=request 申请入群；规则默认/更新/旧字段 400/harness 代改；mention 静默过滤与 400 边界；grants 默认与 scope；群主退群 409；解散后 404。51 case。P1 可整体跳过。 |
| `harness/01-register-attach.json` | **4.2.0 新增**：harness 注册幂等（deviceId、created:false 不改字段）与 400/403/409；GET/PATCH/DELETE harness；attach 独占 409、幂等 attachedAt 不变、跨账号 403；detach 后发送 409 `agent_not_attached` 与重新 attach 后可发送；心跳在线判定（活 SSE+lastSeen）/429/无 SSE 仍 offline；删除 harness 级联 detach；harness 调 app 端点 403。4.4.0 起 `harness-login-d1/d2` 的 canonical 含 role=harness，依赖 seed 的 `device_roles`。44 case。 |
| `info/01-readyz-info.json` | **4.2.0 新增**：`/info` P1 冻结结构（protocol=4、registrationMode 三态、serverTime、maxDevicesPerAccount、limits 7 字段默认值）、`/healthz` 不触达 DB、`/readyz` 固定 7 项 checks 顺序与 200/503 形状（`unavailable` + checks[]）。9 case。 |
| `sse/01-frames.json` | 帧黄金样例：hello(app/harness/replaying)、message(实时/补发)、read、typing(start/stop)、state(rev_changed/replay_complete)、closed、**device_request(created/resolved，4.4.0)**；R2 预留 friend 帧；`closed.reason` 13 项 / `friend.sub` 8 项 / `device_request.event` 2 项枚举；线格式契约（data-only、禁 event:/id:/retry:、心跳）。21 case。 |
| `sse/02-reconnect-since.json` | `since=c1:2,c2:3` 补发顺序 hello→message*→state{replay_complete}→实时；非法 since 400；非成员/不存在会话静默忽略；replayMax=500 截断 + afterSeq 续补；harness since。 |
| `errors/01-envelope-and-matrix.json` | 失败信封形状/`details` 白名单/不回显凭证/429 Retry-After；v0.4 §9.3 代表码 `(status, code)` 对拍 63 行（含新增 `invalid_proof`/`invalid_recovery_pubkey`/`invalid_roles`/`device_request_not_found`/`device_request_exists`/`device_request_already_resolved`/`device_already_registered`/`forbidden_device`，以及已删除配对码/`POST /auth/devices` 的 404），是矩阵的机器可读副本。63 case。 |
| `social/01-friend-request.json` | R2 预留：申请→同意→列表/关系视图→显式建 dm_user→删除好友后 DM 只读；多设备 friend 帧与错误路径。**P1 可整体跳过**。 |

---

## 2 pack 信封格式

每个 JSON 是一个 pack（`seed/base.json` 用 `kind:"seed"`，其余为 `kind:"pack"|"frames"|"matrix"`）：

```jsonc
{
  "kind": "pack",                 // pack | frames | matrix | seed
  "pack": "auth/02-register-login", // = 相对路径去扩展名
  "fixturesVersion": "4.4.0",
  "protocol": 4,
  "phase": "P1",                  // P1 | R2（R2 预留=不阻塞 P1）
  "given": ["seed/base"],         // 依赖的 seed / 前置 pack（按顺序执行）
  "precondition": { },            // 可选：数据库/配置前提（fresh、registration.mode 等）
  "description": "…",
  "cases": [ /* 见 §3 */ ]
}
```

`seed/base.json` 为特殊结构：`kind:"seed"` + `idSequences` + 各实体数组 + `tokenAliases` + `cursors`；载入规则见 §6。

---

## 3 case 格式

```jsonc
{
  "name": "login-signed-runtime",       // pack 内唯一；harness 用它定位/跳过
  "tags": ["P1", "auth"],               // P1/R2/negative/sse/harness/requiresTestHook/device-request/recover…
  "domain": "auth",                     // 仅 matrix pack 使用（§1.5 域）

  // —— 二选一：HTTP 请求 / 纯数据（frames/matrix probe）——
  "request": {
    "method": "POST",
    "path": "/auth/login",              // 含 query；camelCase
    "headers": { "Authorization": "Bearer ${loginToken}" },
    "json": { },                        // JSON body（与下面三选一）
    "bodyRaw": "…",                     // 原样字符串 body（如坏 JSON）
    "bodyBase64": "…",                  // 二进制 body
    "bodySynthetic": { "length": 104857601 } // 合成大 body：只用于 413 预判，不发真实字节
  },
  "probe": { /* matrix pack：与 request 同构 */ },

  // —— 测试装置（可选）——
  "setup":  { "action": "config", "config": { "registration.mode": "closed" } },
  "mocks":  { "clockMs": 1766580000000,
              "challenge": { "nonce": "…43字符…", "at": 1766580000000, "expiresAt": 1766580120000 } },
  "signWith": { "seedHex": "…", "canonical": "pod-v4-login\n…", "inject": "request.json.signature" },
  "capture": { "loginToken": "json.token" },   // 从响应 JSON 取值，供后续 case ${loginToken}
  "sseListen": { "token": "${token_acc0000000001_d2}", "openBefore": "read-receipt-c1-d1", "timeoutMs": 2000 },

  // —— 期望 ——（见 §4；非 HTTP 用例用 frames/expect.enum 等）
  "expect": { "status": 200, "ok": true, "json": { } },
  "frames": [ { "kind": "hello" } ],   // frames pack：期望的 data 帧序列（黄金帧）

  "asserts": ["json.conversation.unread == 1"],
  "notes": "…"                         // 给实现者的语义说明（含协议依据/N2 编号）
}
```

- **顺序执行**：同一 pack 内 cases **按数组顺序**执行、共享状态；`capture` 变量跨 case 可见。packs 之间默认**互相独立**（各自 fresh DB + `given` 载入）。
- **`requiresTestHook`**（tag）：该 case 需要 harness 注入固定时钟/nonce（`mocks`）才能逐字节复现；无测试钩子的实现可跳过，但**不得视为通过**（计入 skipped）。
- **协议缺口**：本版起 fixtures 不再含 `pendingProtocol` 字段（4.1.0 已全部销项，见 §9）。协议未冻结的断言不得进入 fixtures：必须先回填草案/v0.4 规范再补 case。
- **`setup`**：描述性前置动作（`config`/`adminBan`/`fillDeviceLimit`/`fillDeviceRequests`/`revokeDevice`/`fillConnectionLimit`/`fillAttachmentQuota`/`fillDriveQuota`/`fillHarnesses`/`createGroup`/`createSecondHarness`/`createAttachedAttachment`/`createPendingAttachments`/`setReadOnlyMode`/`setStorageFull`/`faultInject`/`seedIdempotencyKey`/`seedPinnedAccount`…）。harness 可执行则执行（可经 `setup.provides` 声明新 token 别名）；不可执行时该 case 只做「status+code」静态对拍。
  - `seedPinnedAccount`（4.3.0 起，4.4.0 扩展）：按 `accountId/deviceId/pubkey/recoveryPubkey/nickname/roles` 直插固定账号+设备+角色行（schema v4 必填 `recovery_pubkey`/`fingerprint`），供 auth/01 固定签名重放；case 结束删除。
  - `fillDeviceRequests`（4.4.0）：直插 pending device_requests 行（`pending[]` 的 `pubkey/fp/roles/name/platform`），用于 pending 上限/幂等矩阵；固定 `dr9NN` 审计 ID，不推进号段，case 结束删除。
  - `revokeDevice`（4.4.0）：直插吊销指定设备（`device_already_registered` 矩阵前置），case 结束恢复。
- **`signWith`**（auth 用）：harness 先展开 `canonical` 内占位符，再 `ed25519(seed, UTF-8(canonical))`，以 **base64url 无填充**写入 `inject` 路径（默认 `request.json.signature`；4.4.0 支持嵌套路径如 `request.json.recoveryProof.signature`、`probe.json.proof.signature`）。seed 是公开测试向量，等价于「客户端测试设备/恢复密钥」。
- **`mocks.challenge`**：harness 通过测试钩子让 `/auth/challenge` 对指定 `(accountId,deviceId)` 返回固定 `nonce/at/expiresAt` 并存入服务端挑战表；`mocks.clockMs` 固定服务端时钟（4.2.0 起也接受 `"$now+N"`）。恢复 challenge（`/auth/recover/challenge`）不需要 `mocks`：其 `nonce/at` 由响应 `capture` 后直接用于签名。
- **`sseListen`**：在 `openBefore` 指定的 case **执行前**用 `token` 建立 SSE 连接，收集帧直到 `timeoutMs`；`expect.sse` 断言帧子序列（有序），`expect.sse: []` 断言窗口内**无帧**。4.4.0 起用于 `device_request` created/resolved 与 `closed{account_recovered}`。

---

## 4 `expect` 断言结构

```jsonc
"expect": {
  "status": 200,                  // HTTP 状态码
  "ok": true,                     // 信封成功标志（失败恒 false）
  "json": { },                    // 部分深匹配：对象只校验出现的键；数组要求长度相等且逐元素部分匹配
  "jsonExact": { },               // 完整深匹配（仅固定小响应使用，如 mocks.challenge 响应）
  "jsonKeys": {                   // 顶层键形状（信封类 case）
    "required": ["ok", "code", "message"],
    "optional": ["details"]
  },
  "jsonAbsent": ["token", "pubkey"],   // 禁止出现的键/路径（防回显、防多字段）
  "details": { "scope": "attachments" }, // 失败信封 details 的部分匹配（sugar == json.details 部分匹配）
  "headers": { "Retry-After": "${anyIntAsString}" },
  "expectBodySha256": "…",        // 响应原始字节的 sha256（仅下载类端点；草案 §12）
  "sse": [ { "kind": "read" } ],       // 期望帧（有序列）；[] = 无帧
  "forbiddenKinds": ["read", "typing"],// 窗口内禁止出现的帧 kind（与 sse 可并用）
  "wire": { },                         // 线格式契约断言对象（帧编码规则）
  "enum": { "field": "closed.reason", "values": [], "exact": true }, // 枚举全集对拍
  "order": { "prefix": [], "reconnectPrefix": [] },                  // 帧顺序契约
  "verify": { "valid": true, "pubkeyBase64url": "…" },               // 纯密码学向量
  "canonical": { "utf8": "…", "hex": "…", "utf8ByteLength": 76 },    // canonical 精确字节
  "clientExpect": { "status": 401, "code": "invalid_credentials" }   // 纯向量→API 错误码映射
}
```

**部分匹配规则**（`json`/`details`/`jsonExact` 共同）：
1. 对象：只要求期望中出现的键存在且值匹配；额外键默认允许（`jsonExact` 除外）。`null` 也是值，必须显式匹配。
2. 数组：**长度必须相等**，逐元素按同规则匹配；顺序敏感。
3. 数字：JSON number 精确相等；时间类允许写 `$now` 占位符（见 §5）由 harness 展开。
4. 布尔/字符串：精确相等。

**`headers` 与 `expectBodySha256`**（4.2.0 起使用）：
- `headers` 的值可写精确字符串、占位符或 `/regex/`（如 `Content-Disposition` 的动态 `filename*`、`Content-Length` 精确字节数）；未列出的头不参与断言。
- `expectBodySha256` 对 **HTTP 响应原始字节** 做 sha256 断言（下载类端点专用）；fixtures 用 `bodyBase64` 上传小负载并给出其哈希，实现不得转码/追加字节。

**`sse` 帧期望两种形式**：
- 字面帧对象：对 `data:` JSON 做部分深匹配（`{"kind":"hello","protocol":4}`）。
- 汇总帧（含保留键）：`{"kind":"message","conversationId":"c1","count":500,"firstSeq":101,"lastSeq":600}` = 期望连续 500 条 message 帧、seq 覆盖区间；`{"raw":": keep-alive"}` = 注释心跳行。

**`asserts` DSL**（可选，字符串数组；`json` = 响应 JSON 根，`frames` = 已收集的 SSE 帧数组）：
- 路径：`a.b[0].c`；值：JSON 字面量、占位符、`/regex/`。
- 运算符：`==`、`!=`、`=~ /re/`、`>`、`>=`、`<`、`<=`、`&&`；`length` 为数组/字符串属性。
- 函数：`absent(path)`、`has(path)`。
- 例：`"json.messages.length == 2"`、`"json.requestToken =~ /^[A-Za-z0-9_-]{22}$/"`、`"absent(json.requests[0].requestToken)"`。

---

## 5 占位符规则

所有字符串值在 **harness 使用前**统一展开（递归 JSON，先 seed/token/capture，再 `$now`）：

| 占位符 | 含义 |
|---|---|
| `$now` | 本次运行的基准毫秒时间戳。harness 应把服务端时钟固定为该值（测试构建注入），使断言精确；无法固定时按 ±5000ms 容差比较。 |
| `$now+N` / `$now-N` | 基准 ± N 毫秒（仅整数）。 |
| `${token_acc0000000001}` | `seed/base.json` 的 `tokenAliases` 映射；当前别名：`token_acc0000000001`、`token_acc0000000001_d2`、`token_acc0000000001_h1`、`token_acc0000000002`、`token_acc0000000003`。setup 新建的 harness 可在该 case 的 `setup.provides` 里声明新 token 别名（如 `token_acc0000000001_h2`）。 |
| `${<capture>}` | 之前 case 的 `capture` 变量。4.4.0 常用：`${accountId}`、`${serverTime}`、`${challengeNonce}/${challengeAt}`、`${loginToken}/${rotatedToken}`、`${drRequestId}/${drToken}/${drDeviceId}/${drFingerprint}`（新设备 pending）、`${recoveredToken}/${recoveredDeviceId}`（找回）、`${pwToken}`（密码登录）。 |
| `${longText4001}` | harness 生成：4001 个 Unicode 码点的 ASCII 字符串（测 text 上限 4000）。 |
| `${sinceTooManyItems}` | harness 生成：`c1:0,c2:0,...` 共 101 项（测 since ≤100）。 |
| `${tooManyMentions33}` | harness 生成：33 个 `MemberRef` 的 JSON 数组（测 mentions ≤32）。 |
| `${anyInt}` / `${anyIntAsString}` | 断言占位：任意整数 / 其字符串（如 `details.retryAfterMs`、`Retry-After`）。 |
| `${seed.*}` | 预留：按 seed 路径取值（例 `${seed.cursors...}`）；P1 最小集未使用。 |

**动态 id**：注册 accountId、设备 ID、device-requests 的 `requestId/requestToken/deviceId/fingerprint`、附件/网盘文件/群/邀请 id 均由服务端生成、**不写进 seed**（也禁止写死）——一律用 `capture` 串联后续 case 的路径/请求体；跨 pack 不共享 capture（packs 互相独立、各自 fresh DB）。恢复 challenge 的 `nonce/at` 同样来自响应 capture（不依赖测试钩子）。

**类型保持**：若字符串**整体**就是一个占位符（如 `"at": "${challengeAt}"`），展开后保留被捕获值的 JSON 类型（数字/对象/数组）；若占位符嵌在文本中（`"Bearer ${regToken}"`），按字符串插值。

---

## 6 `seed/base.json` 载入规则

1. harness 在**全新数据库**上按 arrays 载入：`accounts` → `devices`（含 `device_roles`）→ `tokenAliases`/`tokens` → `socialPrivacy` → `friendships` → `harnesses` → `agents` → `conversations`+`members` → `messages` → `cursors`。
2. `idSequences` = 各类已分配的最大序号；后续新建对象的 ID 由此推进（例：seed 后建会话 = `c3`，新消息 = `m8`，好友申请 = `fr1`）。
3. seed 内所有数据均为**固定 ID + `$now` 相对时间**；`unreadDerived` 只是「未读公式的文档化期望」，harness 可据此自检但不写入数据库。
4. `tokenAliases` 是 `${token_*}` 的唯一来源；token 是固定测试串，**任何环境下都不可用于真实服务**。
5. `rev` 为账号共享结构版本初始值（seed=100）；用于 `hello.rev` 断言。
6. **v0.4 / schema v4 口径（4.4.0 起）**：
   - `accounts` 每项必须有 `recoveryPubkey`（base64url 43，公开测试恢复公钥）；不得再有 `recovery_hash`/明文恢复码。
   - `devices` 每项必须有 `fingerprint`（SHA-256(raw pubkey)[0:8] 的 16 位小写 hex，与公钥一一对应）与 `roles`（`["app"]`/`["harness"]`/`["app","harness"]`）；harness 载入时写入 `device_roles`。
   - 设备公钥均 base64url(32 字节)（43 字符）；同一账号内唯一，跨账号允许重复（seed 中 d2/d4、d1/d5 即跨账号重复）。
   - `tokens` 的 `role` 必须落在该设备的 `roles` 内（seeded token 才能通过登录/中间件语义）。
   - `cursors` 的键是 `(accountId, deviceId, conversationId)`。

---

## 7 三端共用方式

| 端 | 用法 |
|---|---|
| **Go 服务端（P1）** | 表驱动测试读 pack → 展开占位符 → 发 HTTP/开 SSE → 按 `expect` 断言。服务端是被测对象；`setup`/`mocks` 由测试构建的测试钩子实现（时钟、nonce、限流计数、故障注入）。 |
| **Rust core（P2）** | 同一份 JSON 反序列化为 DTO（`serde`），用于：① 字段名/枚举/可空性 round-trip；② 本地 DB 写入后再读出的相等性；③ 对 `expect.json` 的响应样例解析（不发明新字段）。v0.4 新增 DTO：`recoveryPubkey/recoveryProof`、`roles/fingerprint`、device-request 状态机、`device_request` 帧、恢复 challenge/canonical。 |
| **桥接（P5）** | 只用 `auth/`（harness 用户批准入网、登录/设备）、`conversations/01`（发送 + `asAgentId`）、`sse/`（帧解析、since 补拉、device_request 帧容忍）、`errors/`（错误码映射）子集；其余 pack 可忽略。 |

**兼容要求**：三端对 `ignore` 未知字段/未知 `details` 键的行为必须一致；fixtures 新增字段不得让旧实现失败（除 `expect` 断言外，客户端必须容忍未知键）。v0.4 的 rc6→新客户端/服务端为断裂升级（旧配对码/明文恢复码客户端必须同批升级，见 v0.4 §14）。

---

## 8 校验方式（只读）

```powershell
# JSON 语法
node -e "for (const f of process.argv.slice(1)) JSON.parse(require('fs').readFileSync(f,'utf8'))" <file...>
# 或
python -c "import json,sys; [json.load(open(f,encoding='utf-8')) for f in sys.argv[1:]]" <file...>
```

CI 要求（P1 起）：① 全部 JSON 可解析；② `pack` 与相对路径一致；③ `fixturesVersion` 一致（当前 `4.4.1`）；④ `errors/01` 的每个 `(status,code)` 与 v0.4 规范 §9.3 一致（并同步实现错误矩阵 `api.StatusForCode`）且同一 code 只有一个 status（4.4.0 起无 `invalid_username`/`username_taken`/`invalid_pairing_code`；新增 `invalid_proof`/`invalid_recovery_pubkey`/`invalid_roles`/`device_request_not_found`/`device_request_exists`/`device_request_already_resolved`/`device_already_registered`/`forbidden_device`）；⑤ 不存在 `pendingProtocol` 字段（4.1.0 起已全部销项；新增协议缺口须先回填草案/v0.4 规范，或在 §9 待补项登记后只做「存在/子集」断言）；⑥ 汇总应与下方登记一致：**15 个 JSON（1 seed + 14 pack）/ 508 case**、每个 pack 内 case 名唯一、`requiresTestHook` 用例可被单独跳过（不计通过）。

> 草案 `protocol-v4-草案.md` §1.5 的机器矩阵尚未并入 v0.4 §9.3 的新码（登录系统实现已先行）；4.4.0 的 `errors/01` 以 **v0.4 规范 §9.3 + 实现矩阵**为准，待草案回填后保持同值。

---

## 9 更新规则（协议变更必须同步）

1. **触发**：草案/分册/v0.4 规范任何字段、端点、错误码、帧、枚举、上限、状态码变化 → 同 PR 修改受影响的 fixtures。
2. **版本**：`fixturesVersion` 采用 `4.<protocolMinor>.<fixturesPatch>`：协议语义变更 +1 minor；仅补用例/修错 +1 patch。**所有 pack 的 `fixturesVersion` 必须一致**（4.4.0 是登录与设备信任 v0.4 语义变更：删配对码/明文恢复码、canonical 含 role、新增密码登录/pending/恢复种子/device_roles/device_request 帧；schema 基线升 v4，protocol 仍为 4）。
3. **新增错误码**：必须同时补 `errors/01-envelope-and-matrix.json` 的矩阵行（status+code），禁止只改文档（v0.4 §9.3/§1.6）。
4. **删除/改判**：不得静默删除 case；改断言必须更新 `notes` 并在下表登记。协议缺口销项流程：先回填草案/v0.4 规范，再把 fixtures 改为正式断言、删除 `pendingProtocol` 字段，并在变更记录登记。
5. **禁止**：写入真实密钥/token/种子/口令；写入实现代码；把 fixtures 内容当运行时配置。

### 变更记录

| fixturesVersion | 日期 | 变更 |
|---|---|---|
| `4.0.0` | 2026-12-12 | 初始 P1 最小集（task-40）：seed + auth 向量/注册登录（含 `/readyz`）+ 会话创建发送/分页回执 + SSE 帧/重连 + 错误信封矩阵（56 行/52 码）+ 社交 R2 预留；断言对齐草案 v1.1-修订稿（B13 成员语义已冻结为非成员 404，`/info`+`/readyz` P1 冻结结构）。 |
| `4.1.0` | 2026-12-12 | P1-D（task-45）N2 12 项协议缺口裁决回填（草案 §0.5）：删除全部 `pendingProtocol`（`auth/02`、`conversations/01–02`、`errors/01`、`social/01`、`sse/02` 共 12 处）并改正式断言——`/readyz.checks` 固定 7 项顺序、`/auth/register`+`POST /conversations` 成功 200、`hasMore` = 本请求方向还有更多、`beforeSeq+afterSeq` → 400 `invalid_seq`、配对码→pubkey→设备名→上限、签名结构非法先于 nonce、`details.requestId/direction/state`、`since` 空项/尾逗号与 >100 项 → 400 `invalid_since`、补发去回显；`matrix-auth-invalid-pubkey` 更名 `matrix-auth-pairing-before-pubkey`（两者同非法时先报 `invalid_pairing_code`）；版本指针同步草案 v1.1 / `00-约定.md` v0.3。 |
| `4.2.0` | 2026-12-13 | P1 Batch 2 fixtures 扩容（task-53）：新增 6 个 pack / **203 case**（`attachments/01-upload-bind-download` 34、`drive/01-list-folders-files` 51、`harness/01-register-attach` 44、`groups/01-create-invite` 51（R2 预留）、`info/01-readyz-info` 9、`conversations/03-typing` 14），覆盖草案 §4.7 typing、§7 群、§8 harness/attach、§9 附件/网盘、§10.1 `/info`+`/readyz`；全部既有 pack 的 `fixturesVersion` 同步升 `4.2.0`。新增 DSL：`expectBodySha256`、`headers` 值支持 `/regex/`、`mocks.clockMs` 支持 `"$now+N"`、`setup` 动作 `createPendingAttachments`/`fillDriveQuota`/`fillHarnesses`。 |
| `4.3.0` | 2026-12-13 | 账号系统 v0.3 同步（task-100）：删除 `username` 字段/断言与 `invalid_username`/`username_taken` 错误码；seed 账号改为固定 13 字符 Crockford base32（无 account 号段）；注册不再断言固定 accountId（capture + 正则断言）；`auth/01` canonical/签名向量按新 accountId/deviceId 重算；`auth/02` 重写并新增找回闭环（recover 成功/新 token 可用/旧 token 401/旧码作废/错码/未知账号/旧格式 accountId/新密码规则/洪水后仍成功）+ 默认昵称 + 旧 username 字段被忽略；`conversations/01` 增加 mention name 发送时快照断言；`errors/01` 删除 username 矩阵行、challenge 限流改为账号+IP 双桶；共 433 case（+11 net）。 |
| `4.4.0` | 2026-12-14 | 登录与设备信任 v0.4 同步（fixtures task）：**删除**配对码/`/auth/pairings`/`POST /auth/devices` 正流程与明文 `recoveryCode` 用例（保留 2 个负例锁死「已删除」行为）；seed 升 schema v4（账号 `recoveryPubkey`、设备 `fingerprint`+`roles`→`device_roles`，删恢复码/配对码）；`auth/01` 重写为 v4 向量（恢复种子 26 字符 Crockford 位序 + HKDF 派生 + 指纹 + 六个 canonical 域：login 含 role、password-login、recovery-proof、device-request roles 字典序、approve-device、recover；`signWith` 支持嵌套 inject）；`auth/02` 重写（注册恢复持有证明、不返回恢复码、**pending create 请求体嵌套 `device{}`**、密码登录、新设备 pending 全链路 + SSE `device_request` created/resolved、requestToken 轮换/上限、拒绝/终态幂等、恢复种子找回闭环、只带 recoveryPubkey 的 seed-only challenge/recover、旧种子/旧 token/旧密码失效、反枚举、失败不改状态）；`harness/01` canonical 补 role=harness；`sse/01` 新增 `device_request` 黄金帧与 event 枚举；`errors/01` 增/改 v0.4 §9.3 矩阵行（`invalid_proof`/`invalid_recovery_pubkey`/`invalid_roles`/`device_request_*`/`device_already_registered`/`forbidden_role` 换端点/删除 endpoints 404，pending probe 同步嵌套 `device{}`）；共 **508 case**（+75 net：auth/01 +11、auth/02 +54、errors/01 +7、sse/01 +3）。 |
| `4.4.1` | 2026-12-14 | 修正 pending create DTO 形状：`POST /auth/device-requests` 请求体从扁平 `newDevicePubkey/deviceName/platform` 改为嵌套 `device{pubkey,name,platform}`，与 v0.4 §6.1、注册请求一致；`auth/02` 7 个 create 请求与 `errors/01` pending probe 同步；Go/core 实现对齐；canonical 字节不变；case 数不变（508），contracttest 427 passed。 |

### N2 缺口销项记录（4.1.0：12 处 `pendingProtocol` 已全部关闭）

原 12 处 `pendingProtocol`（7 类）已按 `P0-修复复核.md` §3.2 的建议裁决回填 `protocol-v4-草案.md`（汇总见草案 §0.5），fixtures 4.1.0 改为正式断言并删除字段：

| 原缺口 | 裁决落点 | fixtures 对齐 |
|---|---|---|
| 注册/建会话成功状态码 | 草案 §10：`/auth/register`、`POST /conversations` 成功 **200** | `auth/02`、`conversations/01` 断言 200（notes 标 N2 #2/#3） |
| 失败信封携带业务字段 | 草案 §1.2：`details.requestId/direction/state` 入白名单 | `social/01` 断言 `details.requestId`/`direction`、`details.state`（N2 #8/#9） |
| 分页互斥与 `hasMore` | 草案 §4.5：同现 400 `invalid_seq`；`hasMore` = 本请求方向还有更多 | `conversations/02` 两个 case（N2 #4/#5） |
| `/stream since` 边界 | 草案 §5.6：空项/尾逗号、>100 项均 400 `invalid_since` | `sse/02` 两个 case（N2 #10/#11） |
| 补发去回显 | 草案 §5.4/§5.6：补发与实时一致过滤 | `sse/02 reconnect-harness-since-own-echo-filter`（N2 #12） |
| 校验顺序 | 草案 §2.2（配对码→pubkey→设备名→上限）、§2.3（签名结构非法先于 nonce，400 `invalid_signature`） | `errors/01`：`matrix-auth-invalid-signature`（N2 #6/#7）；配对码顺序随 4.4.0 删除配对码链路改为「roles→pubkey」 |
| `/readyz.checks` 顺序 | 草案 §10.1：固定 `db,schema,dataDir,disk,wal,backup,sse` | `auth/02 readyz-public` 增加 7 项顺序断言（N2 #1） |

> 规则：协议未冻结项不得进入 fixtures（`pendingProtocol` 机制自 4.1.0 起停用）。

### 冲突记录（4.4.0：v0.4 规范与生产实现不一致处；fixtures 以生产代码为准）

| # | 项 | v0.4 规范 | 生产实现（fixtures 断言） | 处理 |
|---|---|---|---|---|
| 1 | pending 终态轮询 | §6.3：rejected/expired 对外 404 + `details.reason` | `GET /auth/device-requests/{id}` 返回 200 `{state:"rejected"}`；过期时返回 200 `{state:"expired"}`（仅 token 错/缺 404） | `auth/02 device-request-poll-rejected` 按实现断言 200+state；待规范/实现统一后改判 |
| 2 | 密码登录显式 harness role | §5：请求若显式声明 harness role → 403 `forbidden_role` | `PasswordLoginRequest` 无 `role` 字段，未知字段被忽略，按 app 登录成功 | fixtures 不断言该路径；待实现补 DTO 后补 case |
| 3 | requestToken 承载 | §6.3：header `X-Device-Request-Token` | 同时接受 `X-Device-Request-Token` 与过渡期 `Authorization: Bearer <requestToken>` | fixtures 只断言正本 header；兼容路径不作契约 |
| 4 | roles canonical 序列化 | 手写交接建议「固定字典序逗号串」（H2），v0.4 规范正文未逐字冻结 | 实现冻结为：只允许 app/harness、去重、字典序（app<harness）、单逗号连接 | `auth/01 canonical-device-request-roles-order` 锁定实现口径；待规范回填 |
| 5 | `device_request_not_found` 的 `details.reason` | §9.3 写 `details.reason=missing/expired` | 实现统一 404 `device_request_not_found`，不带 `details` | fixtures 只断言 status+code（§4 details 不强制） |
| 6 | 同 pending 幂等创建的 roles 差异 | §6.1：同 accountId+pubkey pending 幂等（未提 roles 差异） | 同公钥同 roles → 200 轮换 token；同公钥不同 roles → 409 `device_request_exists` | `auth/02` 只测同 roles 幂等；`errors/01 matrix-auth-invalid-roles-before-pubkey` 覆盖 roles 非法 |

### 待补项（4.4.0 登记：协议/实现未冻结，fixtures 只做「存在/子集」断言）

| # | 待补项 | 现状 | fixtures 处理 |
|---|---|---|---|
| 1 | `/auth/login/password` 显式 harness role 的 403 | 实现 DTO 无 role 字段（见冲突 #2） | 未覆盖，待实现补 case |
| 2 | pending 终态轮询错误形状 | 规范 404+reason vs 实现 200+state（见冲突 #1） | 按实现记录，待统一 |
| 3 | `/auth/me` 的 `device.roles` 形状 | v0.4 §7 只冻结设备列表字段；`/me` 的 device 是无 roles 的变体（实现输出 `roles:null`） | 不断言 `/auth/me` 的 roles |
| 4 | `details.field` 取值 | 草案 §1.2 只定义字段名，未冻结各场景取值 | 只断言 `has(json.details.field)` |
| 5 | 恢复/device-request 失败桶限流阈值 | v0.4 §11 只给「IP 优先 + 全局」「账号桶只统计」原则；默认值由 config 决定 | fixtures 用高阈值配置，不断言阈值数字 |
| 6 | typing 非法 `state` 错误码 / harness 发出 typing 的 `member` 身份 / typing 回发同账号其它设备 | 草案 §4.7 与 03 §7 未完全一致（4.2.0 起） | 只断言 state 枚举与「同账号 d2 收帧、harness 不收」 |
| 7 | `currentHarnessId` 位置 / `detachedAgents[]` 元素形状 | 05 §4.1/§8.1 只写字段名 | 只断言 status+code / 数组长度 |
| 8 | 恢复后旧 harness 角色/桥接重新入网语义 | v0.4 §3.3 说旧 harness 随旧设备失效、桥接需重新入网 | fixtures 只断言设备/ token/ pending 失效，不测桥接重入网 |

> 销项流程不变：先回填草案/v0.4 规范，再把对应 case 改为正式断言并在变更记录登记。

---

## 10 相关文档

- 协议：`docs/pod-app/rust-rewrite/protocol/protocol-v4-草案.md`（§1.2 信封、§1.5 矩阵、§2.3 canonical、§4 消息、§5 SSE、§12 fixtures 索引）
- 登录/设备信任：`docs/pod-app/rust-rewrite/protocol/登录与设备信任规范-v0.4.md`（§3 恢复种子、§5 密码登录、§6 pending/批准、§7 设备管理、§9 端点/错误码/SSE、§14 版本）
- 账号系统：`docs/pod-app/rust-rewrite/protocol/账号系统规范-v0.3.md`（v0.4 待出：recovery_pubkey、无恢复码）
- 约定：`docs/pod-app/rust-rewrite/protocol/00-约定.md` v0.3
- 评审：`docs/pod-app/rust-rewrite/P0-一致性评审.md`（§5-1 fixtures 缺口、§6.1 P1 清单）
- 服务端测试策略：`docs/pod-app/rust-rewrite/server/05-文件运维与测试.md`
