# internal/contracttest · Go fixtures 对拍执行器（P1 Batch 3，fixtures 4.4.1）

本包把 `testdata/fixtures/v4/`（15 个 JSON / 508 case，`fixturesVersion=4.4.1`）跑在**真实装配的
Go 服务**上：进程内 `httptest` + 真实 `store`（`t.TempDir()`）+ 真实 `api`/`auth`/`domain`/`sse`/
`files`/`drive`/`access`，输出通过/失败/跳过/blocked 清单。它是 P1 退出标准的输入之一。

## 1 运行方式

```powershell
# 全量（508 case，约 6–8s；auth/02 的 Argon2 恢复/密码登录占大头）
go test ./internal/contracttest -v

# 按 pack / case 过滤（子测试名 = <pack slug>/<case name>）
go test ./internal/contracttest -run 'TestFixtures/auth' -v
go test ./internal/contracttest -run 'TestFixtures/auth/02-register-login/device-request' -v
go test ./internal/contracttest -run 'TestFixtures/sse/01-frames/device-request-created' -v
go test ./internal/contracttest -run 'TestFixtures/errors/01-envelope-and-matrix/matrix-auth-device-request-exists' -v

# 命令行入口（进程内模式，同 go test 引擎）
go run ./cmd/fixturecheck
go run ./cmd/fixturecheck -pack auth -json ..\..\tmp\contracttest\fixtures-run.json
go run ./cmd/fixturecheck -list

# 对运行中服务（外部模式）：只跑不需要 seed 载入、且不依赖测试直插的 pack
go run ./cmd/fixturecheck -base-url http://127.0.0.1:8800
```

`go test` 会额外把统计写入 `../../../../tmp/contracttest/fixtures-run.json`（工作区根 `tmp/`），
可用环境变量 `CONTRACTTEST_OUTPUT` 覆盖；CLI 用 `-json` 指定。

## 2 文件结构

| 文件 | 职责 |
|---|---|
| `fixtures.go` | fixtures 递归加载与结构校验：文件数 15、pack 名与相对路径一致、`fixturesVersion`/`protocol` 一致、pack 内 case 名唯一、case 总数 508（@fixtures README §8 CI 要求） |
| `expand.go` | 占位符展开：`$now`/`$now±N`（expect 侧保留 `TimeInt` 容差标记）、`${token_*}`、`${capture}`、`${longText4001}`/`${sinceTooManyItems}`/`${tooManyMentions33}`、`${anyInt}`/`${anyIntAsString}`、seed `$now` 展开 |
| `env.go` | 进程内真实服务装配（克隆 `cmd/pod-server/main.go` 的依赖图）、可推进 `FakeClock`、可注入失败项的 `/readyz` 探测器、Principal/事件/补发/access Runtime 适配器、进程内直调 handler 与真实 SSE 执行；认证事件发射器与 `cmd/pod-server/emit.go` 同口径（v0.4 起含 `device_request` 帧与 `account_deleted/account_recovered` 断连） |
| `seed.go` | `seed/base.json` v4 载入（账号 `recovery_pubkey`、设备 `fingerprint` + `roles`→`device_roles`，按 fixtures README §6 顺序）、setup 动作执行（账号/设备/会话/消息/附件/配额/`device_requests` 的测试直插、`revokeDevice`、限流耗尽、时钟/挑战注入、合成消息等） |
| `expect.go` | JSON 部分深匹配 / `jsonExact` / `jsonKeys` / `jsonAbsent` / `details`、`headers`（精确/`/regex/`/`${anyIntAsString}`）、`expectBodySha256`、`asserts` DSL（`==`/`!=`/`=~`/`>`/`>=`/`<`/`<=`/`&&`/`length`/`absent()`/`has()`） |
| `sse.go` | 真实 SSE 连接读取（data-only、忽略 `:` 心跳）、有序子序列帧匹配、汇总帧（`count/firstSeq/lastSeq`）、`forbiddenKinds`、`sseListen` 监听（含 v0.4 `device_request` 帧） |
| `vectors.go` | `auth/01` 纯密码学向量：Ed25519 seed→pubkey→验签、v0.4 六类 canonical 精确字节（login 含 role / password-login / recovery-proof / device-request / approve-device / recover）、恢复种子 26 字符 Crockford 位序 + HKDF-SHA256 派生、设备指纹、改一字节失败、签名结构合法性与 `clientExpect` 错误码映射、`materials` 自校验 |
| `staticframes.go` | `sse/01` 帧黄金样例与契约静态校验：8 类帧形状（4.4.0 新增 `device_request`）、`closed.reason` 13 项 / `friend.sub` 8 项 / `device_request.event` 2 项 / `typing.state` 等枚举、线格式（data-only/禁 `event:/id:/retry:`）、帧顺序契约 |
| `runner.go` | pack/case 编排：R2 跳过、blocked 判定（缺失端点/依赖缺失能力/前置 blocked）、mocks 时钟作用域、setup、request/expect/asserts/capture、`signWith`（4.4.0 支持嵌套 inject 路径，如 `request.json.recoveryProof.signature`）、结果分类与统计 |
| `run_all_test.go` | `TestFixtures`：逐 pack / 逐 case 子测试（`-run` 过滤生效），结果分类映射为 PASS/SKIP/FAIL 并落 `fixtures-run.json` |
| `cmd/fixturecheck/main.go` | 命令行入口（进程内/`-base-url` 外部模式、`-list`、`-json`） |

## 3 执行语义（与 fixtures README 对齐）

- **pack 隔离**：每个 pack 一个临时 dataDir + 全新 SQLite（`store.Open` + `Setup`）与全新服务实例；
  `given: ["seed/base"]` 的 pack 先载入 seed；同一 pack 内 case **顺序执行**、共享 DB/capture/SSE 监听。
- **mocks**：`mocks.clockMs` 注入 auth/domain/api/sse/files/drive 全部时钟；`"$now+N"` 相对本次运行基准。
  时钟作用域 = 该 case（以及其后「重放固定挑战 nonce」的固定签名 case，避免挑战被判过期）；
  其余 case 复位到 `$now`，防止固定过去时钟影响后续真实时间语义（如 SSE 握手 deadline）。
  `mocks.challenge`：`/auth/challenge` 用例注入确定性 CSPRNG（返回固定 nonce）；直接登录用例把固定挑战
  写入 `auth.Service.Challenges().Seed(...)`。恢复 challenge 不走 mocks：nonce/at 由响应 capture 后签名
  （v0.4 §3.3）。
- **requiresTestHook**：本执行器提供真实测试钩子（时钟/挑战/限流/就绪故障注入/setup 直插），
  auth/02（含 v0.4 固定向量 replay）、attachments、drive、typing 的 requiresTestHook 用例均**真实执行并通过**，不跳过。
- **setup**：可执行则真实执行（含撤消）；`setReadOnlyMode`/`setStorageFull`/`faultInject(store)`
  没有实现侧钩子，按 fixtures README §3「不可执行时只做 status+code 静态对拍」处理（见 §5）。
  4.4.0 新增 setup：`fillDeviceRequests`（直插 pending device_requests 行，用于 pending 上限/重复矩阵）、
  `revokeDevice`（设备已吊销重复注册矩阵）；`seedPinnedAccount` 扩展为 schema v4（recovery_pubkey/
  fingerprint/device_roles）。
- **v0.4 登录/设备信任**（4.4.0）：seed 载入 schema v4 字段；`auth/02` 的注册恢复持有证明、密码登录、
  device-requests 全链路、恢复种子找回用例均真实执行（Argon2 生产默认参数，整包约 5–6s）。
- **R2**：`phase=R2` 的 `groups/01`（51）与 `social/01`（22）整 pack 跳过（fixtures README：R2 预留，不阻塞 P1）。
- **blocked**：请求/前置依赖的端点未注册时（未认证探测返回 `404 not_found`），该 case 记
  `blocked-by-endpoints` 并跳过（不删、不改 fixture；实现补齐后自动转执行）。

### 3.1 测试专用缝（仅本包使用，生产代码不依赖）

- **seed/setup 直插 SQL**：fixtures 要求固定 ID/时间/版本（c1/m1/rev=100、600 条合成消息、填满配额等），
  只能绕过业务用例直写 SQLite。本包在 `seed.go` 内用独立 `database/sql` 连接（`modernc.org/sqlite`）
  直插，属于**测试装配缝**；`internal/store` 仍是生产代码唯一 SQL 所在（S1 §6.2 硬规则不适用于测试数据装载）。
- **进程内直调 handler**：非 SSE 请求走 `httptest.NewRecorder + http.Handler.ServeHTTP`（可模拟
  `bodySynthetic` 的声明长度、缺失 `Content-Length` 的 chunked 语义）；`GET /stream` 200 与 SSE 监听走真实
  `httptest.Server` 网络连接。
- **access Runtime 适配器**：`env.go` 内按 `cmd/pod-server/emit.go` 同口径把 `access.Runtime` 映射到
  `sse.Hub`（harness 在线/attach 刷新/删除断连/state 广播）。

## 4 当前结果（2026-12-14，fixtures 4.4.1）

```
go test ./internal/contracttest -v
contracttest 统计: total=508 passed=427 failed=0 skippedR2=73 blocked=8 skippedHook=0
```

| 分类 | 数量 | 说明 |
|---|---|---|
| passed | 427 | 服务器真实执行（含 3 例 status+code 静态对拍，见 §5） |
| failed | 0 | 无真失败 |
| skipped-r2 | 73 | `groups/01` 51 + `social/01` 22（phase=R2，fixtures README 允许 P1 整体跳过） |
| blocked | 8 | `errors/01` 中依赖 R2 端点的矩阵行：social 4（`/friends*`）+ groups 4（`/groups*`）；R2 域不在 P1 范围，实现后自动转执行 |
| skipped-hook | 0 | 无 |

分 pack 通过情况（P1 除上述 blocked 外全绿）：auth/01 20、auth/02 108、attachments 34、conversations/01 25、
conversations/02 30、conversations/03 14、drive 51、errors/01 55/63（8 blocked、3 static）、harness/01 44、
info 9、sse/01 21、sse/02 14。auth/02 在 4.4.0 重写为 v0.4（注册恢复持有证明、密码登录、新设备 pending
全链路 + `device_request` 帧、恢复种子找回闭环、固定向量 replay）；auth/01 重写为 v4 向量；sse/01 新增
`device_request` 黄金帧与 event 枚举；errors/01 同步 v0.4 §9.3 矩阵行（含已删除配对码端点 404）。

## 5 无实现钩子的 3 个矩阵用例（status+code 静态对拍）

| case | 期望 | 处理 |
|---|---|---|
| `matrix-files-unavailable` | 503 `unavailable` | 实现无只读模式开关；静态校验错误矩阵映射（`api.StatusForCode`）与 status 一致 |
| `matrix-files-storage-full` | 507 `storage_full` | 同上（无全局水位注入钩子） |
| `matrix-files-internal` | 500 `internal` | 同上（无 store 故障注入钩子） |

这三例不是 `requiresTestHook`，fixtures README §3 允许「不可执行时只做 status+code 静态对拍」；报告里单独标注，
不计入 requiresTestHook 跳过。

## 6 已修 fixtures 笔误（本执行器记录，fixtures 变更）

MIME 白名单取值：草案 §3.3 明确「沿用 v3 `files.js` 的 mime 扩展名白名单」，v3 `MIME_BY_EXT` 对文本类给出
`text/plain; charset=utf-8` 等带 charset 的值；Batch 2 fixtures 的 8 处期望写成了 `text/plain`（缺 charset）。
已按 v3 权威值修正（不改断言语义、只对齐权威取值）：

- `attachments/01-upload-bind-download.json` 3 处：文件 `mime`、下载 `Content-Type`（text/plain）
- `drive/01-list-folders-files.json` 5 处：上传文件 `mime`、列表/导入/下载 `Content-Type`（text/plain）

其余 fixtures 未改动（4.2.0 的 422 case 保持原判；4.3.0 仅按账号系统 v0.3 同步；4.4.0 按登录与设备信任
v0.4 重写 auth/seed/errors/sse/harness，见 fixtures README 变更记录与「冲突记录」）。

## 7 执行器暴露并已由实现修复的偏差（记录）

首轮全量执行时 failed 11，均为实现与草案/fixtures 偏差（非执行器问题），已由 `task-61`（b3-endpoints）修复，
现全部通过；保留记录供评审追溯：

| # | 偏差 | 权威依据 |
|---|---|---|
| 1 | 消息附件绑定错误码：不存在/非属主应 `404 not_found`；同消息重复 id / >10 应 `400 invalid_request`(+reason)；实现曾统一 `400 invalid_attachments` | 06 §4.2-2 |
| 2 | 会话列表/详情 `lastMessage.sender.name` 缺失（摘要未回填 sender 快照） | 草案 §4（Sender 快照 A6） |
| 3 | `GET /drive?limit=0` 返回 200 默认值；应 `400 invalid_limit` | 草案 §1.5/§9.3 |
| 4 | 消息请求体 >1 MiB 返回 `400 invalid_json`；应 `413 payload_too_large` | A13、草案 §1.5 |
| 5 | dm_user 好友关系删除后仍可发消息（200）；应 `403 conversation_read_only` | 草案 §1.5/§4.3（A1） |
| 6 | harness 幂等注册路径先返回 `created:false`，未先校验 type/name/capabilities（应 400） | 05 §2（注册校验先于幂等） |

## 8 已知限制

- **外部模式（`-base-url`）**：无法在运行中服务上载入 `seed/base`（无测试直插端口），依赖 seed 的 pack 记
  `blocked`；`bodySynthetic` 用例不支持（需进程内直调声明长度）；建议外部模式只做部署冒烟。
- **心跳/长时间窗口**：`sse/01 heartbeat-comment-line` 与线格式为静态契约校验，不等待 15s 心跳；连接类用例的
  读帧窗口按 fixtures `timeoutMs`/补发边界截断。`device_request` 帧经真实 SSE 通道验证（`sseListen`），
  但断线补发语义按 v0.4 §9.4「不补发」由静态契约表达。
- **requiresTestHook 标签**：本客户端实现具备真实钩子所以无需跳过；若后续换实现无钩子，执行器会按
  `setup-hook-unavailable`/缺失 mocks 记 `skipped-hook`（不视为通过）。
- **R2 端点**：`groups`/`social` 域未实现时，`errors/01` 中其矩阵行保持 blocked（8 例）；实现后自动转执行。
- **v0.4 规范与实现冲突**：pending 终态轮询 404+reason vs 实现 200+state、密码登录显式 harness role 等
  6 项已登记在 fixtures README「冲突记录」，fixtures 以生产代码为准。
