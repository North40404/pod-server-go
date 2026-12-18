# internal/auth 集成说明（P1 Batch 2 · task-46）

> 本文件只描述**怎么把 auth 包接进正在成型的 Go 服务端**，不是协议文档。
> 协议权威：`docs/pod-app/rust-rewrite/protocol/protocol-v4-草案.md` §2/§1.5/§5.5、
> `protocol/01-auth-identity.md`、`server/04-认证与权限.md`。

## 1 已交付内容（本包）

| 文件 | 内容 |
|---|---|
| `canonical.go` | 冻结 canonical `pod-v4-login\n<accountId>\n<deviceId>\n<nonce>\n<at>`、ed25519 签发/验签、base64url(无填充) 严格编解码 |
| `challenge.go` | 内存挑战 nonce：32B CSPRNG、TTL 120s、一次性、同对 3 个（挤掉最旧）、每 IP 300（超限 429）、并发安全、30s 清扫 |
| `pairing.go` | 配对码后端端口 + 内存实现：8 字符 Crockford base32、TTL 120s、一次性、每账号 3 个、大小写/连字符归一 |
| `token.go` | 32B token → sha256 hex、恒时比较、状态判定、同设备同 role 单活跃 token 的签发（事务内先 supersede 再 insert） |
| `device.go` | 配对码创建、凭码增补设备（顺序冻结：配对码→pubkey→设备名→上限）、设备列表/改名/吊销 |
| `middleware.go` | Bearer 鉴权中间件（固定校验顺序）、Principal/context、角色门禁、X-Device-Id 可选校验 |
| `limiter.go` | 内存滑动窗口限流 + S4 §4.2 默认阈值（注册/挑战/登录/配对） |
| `password.go` / `password_argon2.go` | PasswordHasher 端口 + Argon2id PHC 实现（m=64MiB,t=3,p=2,salt16,key32） |
| `recovery.go` / `validate.go` | 恢复口令（20 字符 Crockford、5 组显示、sha256 摘要）与字段规则校验 |
| `service.go` / `dto.go` / `errors.go` / `events.go` / `repo.go` | 用例服务、线上 DTO、协议错误、SSE 事件、持久化端口与 store 适配器 |
| `internal/api/auth_handlers.go` | `/auth/*` 的 `http.HandlerFunc` 集合 + `Server.NewAuth` + 中间件/角色门禁访问器（**不注册路由**） |

## 2 main 装配（示例）

```go
import (
    "pod-server-go/internal/api"
    "pod-server-go/internal/auth"
    "pod-server-go/internal/store"
)

// 1) store 缺口查询（见 §3）：实现 auth.Extras。
repo := auth.NewRepository(db, storeExtras{})

// 2) 认证服务。
authService, err := auth.NewService(auth.ServiceOptions{
    Repo:            repo,
    Config:          auth.ConfigFrom(cfg),
    Logger:          logger,
    Passwords:       auth.NewArgon2idHasher(0, 0, 0, 0, 0), // 默认参数；或传配置值
    Emit:            sseHub.OnAuthEvent,                     // 见 §5（可为 nil）
    FirstInviteCode: firstRunInvite,                         // 见 §6
})
if err != nil { /* 启动失败 */ }
defer authService.Close() // 停止挑战 nonce 清扫 goroutine

// 3) 传给 api（api.New 的 Options 由集成任务扩展，加入 AuthDeps 或 authService）。
```

## 3 store 缺口：`auth.Extras`（必须补，否则相关端点 500）

`internal/store/queries.go` 现有函数已覆盖 token/设备/账号的主链路；以下 5 个查询尚未提供，
由集成任务在 `internal/store` 新增（**只读/写各表的设备与账号列**），再写 ~15 行 adapter 注入。
签名约定与 store 现有风格一致（接收 `store.Querier`，可传 `*store.DB` 或 `*store.Tx`）：

```go
// CountAccounts：账号数上限与「空库首账号例外」用。
func CountAccounts(ctx context.Context, q Querier) (int, error) // SELECT count(*) FROM accounts WHERE deleted_at IS NULL
func ListDevices(ctx context.Context, q Querier, accountID string) ([]Device, error)
    // SELECT id, account_id, pubkey, name, platform, created_at, last_seen_at, revoked_at
    //   FROM devices WHERE account_id = ? ORDER BY created_at, id
func FindDeviceByPubkey(ctx context.Context, q Querier, accountID, pubkey string) (*Device, error)
    // SELECT ... FROM devices WHERE account_id = ? AND pubkey = ?（含已吊销行；调用方只用于 409 判重）
func UpdateDeviceName(ctx context.Context, q Querier, accountID, deviceID, name string, now int64) error
    // UPDATE devices SET name = ? WHERE account_id = ? AND id = ?
func RevokeDeviceTokens(ctx context.Context, q Querier, accountID, deviceID string, now int64) (int, error)
    // UPDATE tokens SET revoked_at = ? WHERE account_id = ? AND device_id = ? AND revoked_at IS NULL
```

adapter（放在 `cmd/pod-server` 或 store 包，任选其一）：

```go
type storeExtras struct{}
func (storeExtras) CountAccounts(ctx context.Context, q store.Querier) (int, error) { return store.CountAccounts(ctx, q) }
func (storeExtras) ListDevices(ctx context.Context, q store.Querier, accountID string) ([]store.Device, error) { return store.ListDevices(ctx, q, accountID) }
func (storeExtras) FindDeviceByPubkey(ctx context.Context, q store.Querier, accountID, pubkey string) (*store.Device, error) { return store.FindDeviceByPubkey(ctx, q, accountID, pubkey) }
func (storeExtras) UpdateDeviceName(ctx context.Context, q store.Querier, accountID, deviceID, name string, now int64) error { return store.UpdateDeviceName(ctx, q, accountID, deviceID, name, now) }
func (storeExtras) RevokeDeviceTokens(ctx context.Context, q store.Querier, accountID, deviceID string, now int64) (int, error) { return store.RevokeDeviceTokens(ctx, q, accountID, deviceID, now) }
```

未注入（`UnsupportedExtras`）时：注册（`registration.maxAccounts>0` 或首账号例外）、
`GET /auth/devices`、`POST /auth/devices`、`PATCH/DELETE /auth/devices/{id}` 返回 500 internal；
挑战/登录/轮换/登出/me 仍可用（它们只依赖现有 store 函数）。**禁止**在 auth 内拼 SQL（S1 §6.2）。

## 4 go.mod 依赖（lead 处理）

`password_argon2.go` 使用 `golang.org/x/crypto/argon2`（P1-A `go.mod` 注释已登记为 Batch 2 auth 预留依赖）。
`go.mod`/`go.sum` 不在本任务写入范围，集成构建前需：

```powershell
go get golang.org/x/crypto   # 或 go mod tidy（同时下载 modernc.org/sqlite）
```

若决定不引入该依赖：删除 `password_argon2.go`，在 `ServiceOptions.Passwords` 注入自研实现；
未注入时 `Register` 返回 500 internal（fail closed，不影响其它端点）。

## 5 SSE 断连事件（先落库、后断连）

`ServiceOptions.Emit` 接收 `auth.Event`（见 `events.go`），取值与草案 §5.5 `closed.reason` 对齐：

| Kind | 触发 | Hub 动作建议 |
|---|---|---|
| `token_replaced` | 同 (deviceId, role) 再登录 | 关该 device+role 上**除 `TokenID`（新 token）外**的连接 |
| `token_rotated` | `/auth/token/rotate` | 关旧 token 连接（按 device+role，保留 `TokenID`） |
| `logout` | `/auth/logout` | 关 `TokenID`（被吊销的当前 token）对应连接 |
| `device_revoked` | `DELETE /auth/devices/{id}` | 关该设备全部连接（Role 为空） |

认证层**不 import sse**：由集成层把 `Emit` 接到 Hub；事件在数据库事务提交后发出（顺序契约）。

## 6 首启一次性邀请码

`registration.mode=code` 且 `registration.inviteCode` 为空时，由 main 在首启生成并打印
「空库首个账号」一次性邀请码，然后：

```go
authService.SetFirstInviteCode(code)          // 或 NewService 时传 FirstInviteCode
```

首个账号注册成功后自动失效（`firstAccountInvite` 仅在活动账号数为 0 时被接受）。
邀请码比较为恒时比较；`registration.maxAccounts` 超限返回 403 registration_closed。

## 7 路由与中间件挂载

- 挂载顺序（S1 §3.2 固定）：`requestId → 日志 → recover → CORS → [鉴权 → 限流] → handler`；
  `authHandlers.Middleware()` 放在 CORS 之后；`/auth/register|challenge|login|devices(POST)` 是公开端点，
  **不要**套鉴权中间件；其余 `/auth/*` 套 `authHandlers.Middleware()`。
- app-only 端点（pairings、PATCH/DELETE devices）再套 `authHandlers.RequireRole(auth.RoleApp)`。
- 完整路由挂载示例见 `internal/api/auth_handlers.go` 文件末尾注释；
  **本任务不注册路由**，由集成任务统一加进 `api.New`。
- 限流在 handler/service 内实现（`Check*IP` 在 body 解析前调用；account/device 维度在解析后、验签前）。
  IP 由 `api.Server.clientIP` 提供（沿用 `trustProxy` 语义，S4 §4.1）。

## 8 本任务未覆盖（后续任务/批次）

`/auth/recover`、`/auth/password`、`/auth/recovery/rotate`、`/auth/account/delete`、
admin 封禁/解封、SSE 实际断连：不在 task-46 交付范围；它们复用本包的
`PasswordHasher`/`RecoveryDigest`/`revokeToken`/事件与 `CheckTokenUsable` 等原语。

## 9 契约 fixtures 测试钩子（`requiresTestHook`）

fixtures 执行器需要三个钩子，auth 包已预留：

- **固定时钟**（`mocks.clockMs`、`$now`）：`ServiceOptions.Now` 注入固定时钟，`api.Options.Now` 同步；
- **固定挑战**（`mocks.challenge`）：`authService.Challenges().Seed(auth.Challenge{AccountID, DeviceID, Nonce, At, ExpiresAt})`；
- **限流耗尽/重置**（`setup.exhaustRateLimit`）：`authService.Limiter()` 暴露内存限流器，
  可按已知键调用 `Allow/Reset`（键前缀见 `limiter.go` 的 `limiterKey*` 常量）。

这三者仅供测试/契约对拍，生产装配不要使用。

## 10 测试待跑项（本机未构建，lead 集成点执行）

```powershell
go test ./internal/auth/...   # 纯内存单测：canonical fixtures、nonce 重放/过期/上限、token 轮换、
                              # 限流、中间件 401/403/device_mismatch、注册/设备/配对
go test ./internal/store/...  # 既有 store 测试（需 modernc.org/sqlite 已下载）
go vet ./... && gofmt -l .
```

fixtures 对拍（auth/01、auth/02）需要集成任务实现 fixtures 执行器与测试钩子（固定时钟/nonce、限流重置）。
