// 本文件是 P1 Batch 2 的路由装配与身份适配（api 包唯一的路由总表）：
//
//   - Deps 汇总各业务域的 handler 依赖，由 main 构造后经 api.Options.Deps 注入；
//   - RegisterRoutes 把基础端点、/auth/*、会话/消息、GET /stream、附件与网盘按固定顺序挂到
//     标准库 ServeMux（Go 1.22 方法模式），未匹配请求统一 404 not_found（草案 §1.5/§10）；
//   - Principal 统一：鉴权中间件（auth.Middleware）写入 context 的 *auth.Principal 是唯一身份来源，
//     本文件的适配器把它映射为 domain.Identity（app/harness）、files.FilesPrincipal 与
//     StreamPrincipal；业务 handler 不得自行解析 Authorization 或采信 body 身份字段；
//   - 中间件顺序固定（S1 §3.2）：requestId → 访问日志 → panic 恢复 → CORS → [鉴权 → 角色门禁] → handler，
//     其中「鉴权 → 角色门禁」只包在需要登录的路由上（公开端点不套鉴权）。
package api

import (
	"context"
	"net/http"
	"strconv"

	"pod-server-go/internal/auth"
	"pod-server-go/internal/domain"
)

// Deps 是 api 层各业务域 handler 的依赖束；全部由 main 装配，api 不 import store/sse 的具体实现。
type Deps struct {
	// Auth 是 /auth/* handler 依赖（Service 必填时注册认证路由）。
	Auth AuthDeps
	// Conv 是会话/消息 handler 依赖。
	Conv ConvDeps
	// Groups 是群聊管理端点依赖（group-chat-contract v1）。
	Groups GroupDeps
	// Files 是附件/网盘 handler 依赖。
	Files FilesDeps
	// Stream 是 GET /stream 的 SSE 握手依赖。
	Stream StreamDeps
	// Access 是 P5 接入域（harness/agents/sync）handler 依赖。
	Access AccessDeps
}

// registerRoutes 注册全部端点（由 api.New 在构造 handler 后调用）。
//
// 路由分组（草案 §10 端点总索引）：
//
//	公开：GET /（非协议首页）、GET /healthz、GET /readyz、GET /info、GET /metrics（已注入 provider 时）、
//	      POST /auth/register、POST /auth/challenge、POST /auth/login、POST /auth/devices、
//	      POST /auth/recover
//	鉴权：GET/POST /auth/devices、PATCH/DELETE /auth/devices/{deviceId}、POST /auth/devices/{deviceId}/purge、
//	      POST /auth/pairings、
//	      POST /auth/token/rotate、POST /auth/logout、GET /auth/me、POST /auth/account/delete、
//	      /conversations*、GET /stream、/attachments*、/drive*、
//	      /harnesses*（角色门禁见下）、/agents*、GET /sync
//
// app-only（再套 RequireRole(app)）：POST /auth/pairings、PATCH/DELETE /auth/devices/{deviceId}、
// POST /auth/devices/{deviceId}/purge、
// POST /auth/account/delete、GET /harnesses、POST/PATCH/DELETE /agents*（GET /agents 同）、
// /groups*（群聊一期六个管理端点，见 group_handlers.go）。
// GET /attachments/cleanup-preview 与 POST /attachments/cleanup（attachment-cleanup v0；单独套 appOnly）。
// harness-only（再套 RequireRole(harness)）：POST /harnesses、PATCH /harnesses/{id}、
// POST /harnesses/{id}/heartbeat、POST /agents/{id}/attach。
func (s *Server) registerRoutes(mux *http.ServeMux) {
	// ① 基础端点（P1-A 已实现）。
	// 根路径必须是 "GET /{$}" 精确匹配：ServeMux 的 "GET /" 是通配子树模式，会把未知路径吞进根 handler。
	mux.Handle("GET /{$}", http.HandlerFunc(s.handleRoot))
	mux.Handle("GET /healthz", http.HandlerFunc(s.handleHealthz))
	mux.Handle("GET /readyz", http.HandlerFunc(s.handleReadyz))
	mux.Handle("GET /info", http.HandlerFunc(s.handleInfo))
	// /metrics：只读运维指标（Prometheus 文本，公开；未注入 provider 时不注册）。
	if s.metrics != nil {
		mux.Handle("GET /metrics", http.HandlerFunc(s.handleMetrics))
	}

	// ② 认证域：公开端点不套鉴权，其余套「鉴权 →（角色门禁）→ handler」。
	if s.auth != nil {
		mux.Handle("POST /auth/register", http.HandlerFunc(s.auth.Register))
		mux.Handle("POST /auth/challenge", http.HandlerFunc(s.auth.Challenge))
		mux.Handle("POST /auth/login", http.HandlerFunc(s.auth.Login))
		mux.Handle("POST /auth/login/password", http.HandlerFunc(s.auth.PasswordLogin))
		mux.Handle("POST /auth/device-requests", http.HandlerFunc(s.auth.CreateDeviceRequest))
		mux.Handle("GET /auth/device-requests/{requestId}", http.HandlerFunc(s.auth.PollDeviceRequest))
		mux.Handle("GET /auth/devices", s.authMiddleware(s.appOnly(http.HandlerFunc(s.auth.ListDevices))))
		mux.Handle("GET /auth/device-requests",
			s.authMiddleware(s.appOnly(http.HandlerFunc(s.auth.ListDeviceRequests))))
		mux.Handle("POST /auth/device-requests/{requestId}/approve",
			s.authMiddleware(s.appOnly(http.HandlerFunc(s.auth.ApproveDeviceRequest))))
		mux.Handle("POST /auth/device-requests/{requestId}/reject",
			s.authMiddleware(s.appOnly(http.HandlerFunc(s.auth.RejectDeviceRequest))))
		mux.Handle("PATCH /auth/devices/{deviceId}", s.authMiddleware(s.appOnly(http.HandlerFunc(s.auth.RenameDevice))))
		mux.Handle("DELETE /auth/devices/{deviceId}", s.authMiddleware(s.appOnly(http.HandlerFunc(s.auth.RevokeDevice))))
		mux.Handle("POST /auth/devices/{deviceId}/purge", s.authMiddleware(s.appOnly(http.HandlerFunc(s.auth.PurgeDevice))))
		mux.Handle("POST /auth/token/rotate", s.authMiddleware(http.HandlerFunc(s.auth.RotateToken)))
		mux.Handle("POST /auth/logout", s.authMiddleware(http.HandlerFunc(s.auth.Logout)))
		mux.Handle("GET /auth/me", s.authMiddleware(http.HandlerFunc(s.auth.Me)))
		mux.Handle("PATCH /auth/me", s.authMiddleware(s.appOnly(http.HandlerFunc(s.auth.UpdateProfile))))
		// 找回公开（恢复口令 + 强限流）；注销仅 app（harness → 403 forbidden_role）。
		mux.Handle("POST /auth/recover/challenge", http.HandlerFunc(s.auth.RecoverChallenge))
		mux.Handle("POST /auth/recover", http.HandlerFunc(s.auth.Recover))
		mux.Handle("POST /auth/account/delete",
			s.authMiddleware(s.appOnly(http.HandlerFunc(s.auth.DeleteAccount))))
	}

	// ③ 会话/消息（全部需鉴权；成员/角色判定在 domain）。
	if s.conv != nil {
		for pattern, handler := range s.conv.Routes() {
			mux.Handle(pattern, s.authMiddleware(handler))
		}
	}

	// ③-2 群聊一期管理端点（app-only；成员/owner 判定在 domain/store 事务）。
	if s.groups != nil {
		for pattern, handler := range s.groups.Routes() {
			mux.Handle(pattern, s.authMiddleware(s.appOnly(handler)))
		}
	}

	// ④ SSE（鉴权在 handler 前完成；补发读取经 StreamDeps.Replay 注入）。
	if s.stream != nil {
		mux.Handle("GET /stream", s.authMiddleware(s.stream))
	}

	// ⑤ 附件与网盘（全部需鉴权；静态段 /usage、/cleanup-preview 由 ServeMux 的「更具体优先」匹配，
	// 无需注册顺序）。cleanup 两路由单独再套 appOnly：harness token 必须 403 forbidden_role，
	// 不能只依赖 FilesHandlers.Routes 的 authMiddleware。
	if s.files != nil {
		for pattern, handler := range s.files.Routes() {
			if pattern == filesRouteCleanupPreview || pattern == filesRouteCleanup {
				mux.Handle(pattern, s.authMiddleware(s.appOnly(handler)))
				continue
			}
			mux.Handle(pattern, s.authMiddleware(handler))
		}
	}

	// ⑥ P5 接入域（harness/agent/sync）：角色门禁按端点矩阵（草案 §10）。
	if s.access != nil {
		h := s.access
		// harness 自身端点（harnessToken only）。
		mux.Handle("POST /harnesses", s.authMiddleware(s.harnessOnly(http.HandlerFunc(h.RegisterHarness))))
		mux.Handle("PATCH /harnesses/{id}", s.authMiddleware(s.harnessOnly(http.HandlerFunc(h.PatchHarness))))
		mux.Handle("POST /harnesses/{id}/heartbeat",
			s.authMiddleware(s.harnessOnly(http.HandlerFunc(h.Heartbeat))))
		mux.Handle("POST /agents/{id}/attach",
			s.authMiddleware(s.harnessOnly(http.HandlerFunc(h.AttachAgent))))
		// app 端点。
		mux.Handle("GET /harnesses", s.authMiddleware(s.appOnly(http.HandlerFunc(h.ListHarnesses))))
		mux.Handle("POST /agents", s.authMiddleware(s.appOnly(http.HandlerFunc(h.CreateAgent))))
		mux.Handle("GET /agents", s.authMiddleware(s.appOnly(http.HandlerFunc(h.ListAgents))))
		mux.Handle("PATCH /agents/{id}", s.authMiddleware(s.appOnly(http.HandlerFunc(h.PatchAgent))))
		mux.Handle("DELETE /agents/{id}", s.authMiddleware(s.appOnly(http.HandlerFunc(h.DeleteAgent))))
		// app owner 或 harness 自身（服务层再校验归属）。
		mux.Handle("GET /harnesses/{id}", s.authMiddleware(http.HandlerFunc(h.GetHarness)))
		mux.Handle("DELETE /harnesses/{id}", s.authMiddleware(http.HandlerFunc(h.DeleteHarness)))
		mux.Handle("GET /harnesses/{id}/acks", s.authMiddleware(http.HandlerFunc(h.ListHarnessAcks)))
		// app 可见性裁剪 / 承载 harness（服务层校验）。
		mux.Handle("GET /agents/{id}", s.authMiddleware(http.HandlerFunc(h.GetAgent)))
		mux.Handle("POST /agents/{id}/detach", s.authMiddleware(http.HandlerFunc(h.DetachAgent)))
		// 结构文档（app/harness 均可）。
		mux.Handle("GET /sync", s.authMiddleware(http.HandlerFunc(h.Sync)))
	}

	// ⑦ 兜底：未匹配请求统一 404 not_found（草案 §1.5 通用行；无版本前缀、不返回 HTML）。
	// 草案只定义 404（「未知路由统一 404 not_found」），未定义 405；方法不匹配同样落到本兜底。
	mux.Handle("/", http.HandlerFunc(s.handleNotFound))
}

// authMiddleware 把鉴权中间件应用到单个路由；未装配认证域时退化为 401（fail closed）。
func (s *Server) authMiddleware(next http.Handler) http.Handler {
	if s.authMW == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.writeAuthFailure(w, r, auth.InvalidTokenFailure())
		})
	}
	return s.authMW(next)
}

// appOnly 把 app 角色门禁应用到 app-only 路由；未装配认证域时退化为 401。
func (s *Server) appOnly(next http.Handler) http.Handler {
	if s.appOnlyMW == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.writeAuthFailure(w, r, auth.InvalidTokenFailure())
		})
	}
	return s.appOnlyMW(next)
}

// harnessOnly 把 harness 角色门禁应用到 harness-only 路由；未装配认证域时退化为 401。
func (s *Server) harnessOnly(next http.Handler) http.Handler {
	if s.harnessOnlyMW == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.writeAuthFailure(w, r, auth.InvalidTokenFailure())
		})
	}
	return s.harnessOnlyMW(next)
}

// ---- 身份适配：auth.Principal（唯一可信来源）→ 各域身份类型 ----

// defaultIdentityPrincipal 把 auth.PrincipalFromContext 映射为 domain.Identity。
// HarnessID 需要 harness 注册表查询，由 main 注入带查询的 Principal 覆盖（见 cmd/pod-server）。
func defaultIdentityPrincipal(r *http.Request) (domain.Identity, bool) {
	principal, ok := auth.PrincipalFromContext(r.Context())
	if !ok {
		return domain.Identity{}, false
	}
	return domain.Identity{
		AccountID: principal.AccountID,
		DeviceID:  principal.DeviceID,
		Role:      string(principal.Role),
	}, true
}

// defaultFilesPrincipal 把 auth.PrincipalFromContext 映射为 files.FilesPrincipal。
func defaultFilesPrincipal(r *http.Request) (FilesPrincipal, bool) {
	principal, ok := auth.PrincipalFromContext(r.Context())
	if !ok {
		return FilesPrincipal{}, false
	}
	return FilesPrincipal{
		AccountID: principal.AccountID,
		DeviceID:  principal.DeviceID,
		Role:      string(principal.Role),
	}, true
}

// defaultStreamPrincipal 把 auth.PrincipalFromContext 映射为 GET /stream 的 StreamPrincipal。
// TokenID 用 tokens 内部流水号的十进制形式（Hub 的 byToken 索引与断连事件同源）。
func defaultStreamPrincipal(ctx context.Context) (StreamPrincipal, bool) {
	principal, ok := auth.PrincipalFromContext(ctx)
	if !ok {
		return StreamPrincipal{}, false
	}
	return StreamPrincipal{
		AccountID: principal.AccountID,
		DeviceID:  principal.DeviceID,
		Role:      string(principal.Role),
		TokenID:   strconv.FormatInt(principal.TokenID, 10),
	}, true
}
