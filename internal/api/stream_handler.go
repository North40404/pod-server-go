// 本文件实现 `GET /stream`（SSE 握手 + 补发交接），是 api 层与 internal/sse 的唯一连接点。
//
// 为什么单独成文件、不在本批注册路由：task-48 约束「不改 api 既有文件/路由」，路由挂载与
// api.New 的构造签名由 Batch 2 集成任务统一处理。集成方式（在鉴权中间件之后挂载）：
//
//	deps := api.StreamDeps{
//	    Hub:     hub,                    // internal/sse.New(...)
//	    Replay:  replaySource,           // store/domain 实现的 sse.ReplaySource
//	    Rev:     store.GetRev,           // hello.rev（可选）
//	    HarnessAgents: harnessAgents,    // harness hello.agents[]（可选）
//	    // Principal 默认从 context 取 WithStreamPrincipal 写入的身份；
//	    // 若 auth 中间件用自己的 context key，可注入适配函数。
//	}
//	stream, err := api.NewStreamHandler(deps)
//	mux.Handle("GET /stream", stream)
//
// 握手顺序（S3 §3.1）：鉴权（auth 中间件）→ 上限（sse.Register，超限 429）→ 写响应头 →
// hello（首帧）→ 补发 message*（≤replayMax）→ state{replay_complete} → Handoff 给 writer →
// 等待连接结束。开流后的异常只断流或走 closed 帧，不再写 JSON 错误信封。
package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"pod-server-go/internal/sse"
)

// 错误码（取自草案 §1.5；局部常量避免与其它 handler 文件的码常量重名）。
const (
	streamCodeInvalidToken         = "invalid_token"
	streamCodeInvalidSince         = "invalid_since"
	streamCodeTooManyConns         = "too_many_connections"
	streamCodeHarnessNotRegistered = "harness_not_registered"
	streamDefaultRetryAfterMs      = int64(1000)
	streamDefaultHarnessBeatSec    = 30 // P5 §2.4：harness HTTP 心跳 30s
	streamDefaultOfflineAfter      = 90 // P5 §2.4：lastSeenAt ≤ 90s 视为在线
)

// StreamPrincipal 是 GET /stream 使用的已鉴权身份（由 auth 中间件解析 token 后写入 context）。
type StreamPrincipal struct {
	// AccountID 是 token 绑定账号（u{n}）。
	AccountID string
	// DeviceID 是 token 绑定设备（d{n}）。
	DeviceID string
	// Role 是 "app" | "harness"。
	Role string
	// HarnessID 仅 role=harness 非空（h{n}）。
	HarnessID string
	// TokenID 是 token 流水号/摘要（供 sse byToken 索引与吊销断连）。
	TokenID string
	// Agents 是 harness 当前 attached 的 agent（a{n}）；app 为空。
	Agents []string
}

// streamPrincipalKey 是 StreamPrincipal 的 context key 类型（避免与其它包/文件冲突）。
type streamPrincipalKey struct{}

// WithStreamPrincipal 把已鉴权身份写入 context；auth 中间件鉴权成功后调用（或在
// StreamDeps.Principal 中做适配映射）。
func WithStreamPrincipal(ctx context.Context, principal StreamPrincipal) context.Context {
	return context.WithValue(ctx, streamPrincipalKey{}, principal)
}

// StreamPrincipalFromContext 从 context 取 StreamPrincipal；不存在时返回 false。
func StreamPrincipalFromContext(ctx context.Context) (StreamPrincipal, bool) {
	principal, ok := ctx.Value(streamPrincipalKey{}).(StreamPrincipal)
	return principal, ok
}

// StreamDeps 是 GET /stream 的注入依赖，全部由 Batch 2 集成任务在 main 装配。
type StreamDeps struct {
	// Hub 是 SSE 连接管理与广播中心（必填）。
	Hub *sse.Hub
	// Replay 是补发消息只读数据源（必填，由 store/domain 实现 sse.ReplaySource）。
	Replay sse.ReplaySource
	// Rev 读取 hello.rev（可选；为空时按 0 下发，集成时应注入 store.GetRev）。
	Rev func(ctx context.Context) (int64, error)
	// HarnessAgents 读取 harness 当前 attached 的 agent（可选；为空时用 principal.Agents）。
	HarnessAgents func(ctx context.Context, harnessID string) ([]string, error)
	// Principal 从 context 解析身份（可选；默认 StreamPrincipalFromContext）。
	Principal func(ctx context.Context) (StreamPrincipal, bool)
	// Now 是时钟注入点（可选；默认 time.Now）。
	Now func() time.Time
	// Logger 是结构化日志（可选；默认 slog.Default）。
	Logger *slog.Logger
	// RetryAfterMs 是 429/503 的建议重试毫秒（部署常量，默认为 1000ms）。
	RetryAfterMs int64
	// HarnessHeartbeatIntervalSec / HarnessOfflineAfterSec 是 harness hello 扩展字段
	//（P5 §2.4 默认 30/90；与 SSE 注释心跳 15s 相互独立）。
	HarnessHeartbeatIntervalSec int
	HarnessOfflineAfterSec      int
}

// withDefaults 补齐可选依赖的默认值。
func (d StreamDeps) withDefaults() StreamDeps {
	if d.Principal == nil {
		d.Principal = StreamPrincipalFromContext
	}
	if d.Now == nil {
		d.Now = time.Now
	}
	if d.Logger == nil {
		d.Logger = slog.Default()
	}
	if d.RetryAfterMs <= 0 {
		d.RetryAfterMs = streamDefaultRetryAfterMs
	}
	if d.HarnessHeartbeatIntervalSec <= 0 {
		d.HarnessHeartbeatIntervalSec = streamDefaultHarnessBeatSec
	}
	if d.HarnessOfflineAfterSec <= 0 {
		d.HarnessOfflineAfterSec = streamDefaultOfflineAfter
	}
	return d
}

// StreamHandler 是 `GET /stream` 的标准库 handler（不依赖 *Server，便于集成任务直接挂 mux）。
type StreamHandler struct {
	deps StreamDeps
}

// NewStreamHandler 构造 handler；Hub/Replay 必填（补发数据源缺失时拒绝构造，而非静默降级）。
func NewStreamHandler(deps StreamDeps) (*StreamHandler, error) {
	if deps.Hub == nil {
		return nil, errors.New("api: StreamDeps.Hub 不能为 nil")
	}
	if deps.Replay == nil {
		return nil, errors.New("api: StreamDeps.Replay 不能为 nil（补发读取由 store/domain 实现 sse.ReplaySource）")
	}
	return &StreamHandler{deps: deps.withDefaults()}, nil
}

// ServeHTTP 实现 SSE 建连握手与补发交接（S3 §3.1；帧编码/背压/心跳全部在 internal/sse）。
func (h *StreamHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	// 1) 鉴权结论来自 auth 中间件；本 handler 不解析 Authorization，也不接受 query token。
	principal, ok := h.deps.Principal(ctx)
	if !ok || principal.AccountID == "" || principal.DeviceID == "" {
		h.writeFailure(w, http.StatusUnauthorized, streamCodeInvalidToken, "未认证", nil)
		return
	}
	role := sse.Role(principal.Role)
	if role != sse.RoleApp && role != sse.RoleHarness {
		h.writeFailure(w, http.StatusUnauthorized, streamCodeInvalidToken, "未认证", nil)
		return
	}
	if role == sse.RoleHarness && principal.HarnessID == "" {
		// 建连前置：设备已有 harness（草案 §8.5；无 harness → 400 harness_not_registered）。
		h.writeFailure(w, http.StatusBadRequest, streamCodeHarnessNotRegistered, "设备尚未注册 harness", nil)
		return
	}

	// 2) since 解析失败 → 400 invalid_since，整请求拒绝（草案 §5.6）。
	sinceItems, err := sse.ParseSince(r.URL.Query().Get("since"))
	if err != nil {
		h.writeFailure(w, http.StatusBadRequest, streamCodeInvalidSince, "since 参数非法",
			&ErrorDetails{Field: "since"})
		return
	}

	// 3) 开流前的只读依赖：hello.rev 与 harness.agents[]；失败仍可用 JSON 错误信封（尚未开流）。
	rev := int64(0)
	if h.deps.Rev != nil {
		rev, err = h.deps.Rev(ctx)
		if err != nil {
			h.writeUnavailable(w, r, err)
			return
		}
	}
	agents := append([]string(nil), principal.Agents...)
	if role == sse.RoleHarness && h.deps.HarnessAgents != nil {
		agents, err = h.deps.HarnessAgents(ctx, principal.HarnessID)
		if err != nil {
			h.writeUnavailable(w, r, err)
			return
		}
	}

	// 4) 原子占配额并登记连接（超限 429 / 优雅退出 503；仍未写响应头，可返回 JSON）。
	sink := newStreamSink(w)
	conn, err := h.deps.Hub.Register(ctx, sse.Principal{
		AccountID: principal.AccountID,
		DeviceID:  principal.DeviceID,
		Role:      role,
		HarnessID: principal.HarnessID,
		TokenID:   principal.TokenID,
		Agents:    agents,
	}, sink)
	if err != nil {
		h.writeRegisterFailure(w, r, err)
		return
	}
	defer h.deps.Hub.Unregister(conn)

	// 5) 写响应头并 flush：此后错误只能断流或走 closed 帧（S3 §3.1）。
	header := w.Header()
	header.Set("Content-Type", "text/event-stream; charset=utf-8")
	header.Set("Cache-Control", "no-cache, no-transform")
	header.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	if err := sink.Flush(); err != nil {
		conn.AbortHandshake()
		return
	}

	// 6) 首帧必须是 hello（app/harness 字段集不同，草案 §5.2）。
	replaying := len(sinceItems) > 0
	var hello sse.HelloFrame
	if role == sse.RoleHarness {
		hello = sse.NewHarnessHello(sse.Principal{
			AccountID: principal.AccountID, DeviceID: principal.DeviceID, Role: role,
			HarnessID: principal.HarnessID, TokenID: principal.TokenID, Agents: agents,
		}, rev, h.deps.Now().UnixMilli(), replaying,
			h.deps.HarnessHeartbeatIntervalSec, h.deps.HarnessOfflineAfterSec)
	} else {
		hello = sse.NewAppHello(sse.Principal{
			AccountID: principal.AccountID, DeviceID: principal.DeviceID, Role: role,
			TokenID: principal.TokenID,
		}, rev, h.deps.Now().UnixMilli(), replaying)
	}
	helloBytes, err := sse.EncodeFrame(hello)
	if err != nil {
		h.logAbort(r, conn, "构造 hello 帧失败", err)
		conn.AbortHandshake()
		return
	}
	if err := conn.WriteHandshake(helloBytes); err != nil {
		h.logAbort(r, conn, "写 hello 失败", err)
		conn.AbortHandshake()
		return
	}

	// 7) 补发：handler 直写 message*（≤replayMax/会话），期间实时帧只进队列；
	//    补发结束发 state{replay_complete}，再 Handoff 按水位刷队列（S3 §10.2）。
	handshakeCtx, cancel := context.WithTimeout(conn.Context(), h.deps.Hub.HandshakeTimeout())
	if replaying {
		if err := sse.Replay(handshakeCtx, conn, h.deps.Replay, sinceItems); err != nil {
			cancel()
			// 补发中 DB 读错 → 直接断流、不发 closed（S3 §12.2）；客户端重连带 since 补拉。
			h.logAbort(r, conn, "补发失败，直接断流（不发 closed）", err)
			conn.AbortHandshake()
			return
		}
		replayComplete, err := sse.NewStateFrame(rev, sse.StateReplayComplete)
		if err != nil {
			cancel()
			h.logAbort(r, conn, "构造 replay_complete 失败", err)
			conn.AbortHandshake()
			return
		}
		encoded, err := sse.EncodeFrame(replayComplete)
		if err != nil {
			cancel()
			h.logAbort(r, conn, "编码 replay_complete 失败", err)
			conn.AbortHandshake()
			return
		}
		if err := conn.WriteHandshake(encoded); err != nil {
			cancel()
			h.logAbort(r, conn, "写 replay_complete 失败", err)
			conn.AbortHandshake()
			return
		}
	}
	cancel()

	// 8) harness 重连重叠：新连接完成 hello+补发后静默结束同 harness 更旧连接（S3 §3.2）。
	if role == sse.RoleHarness {
		h.deps.Hub.EndOlderHarnessConns(conn)
	}

	// 9) 移交写权给 writer goroutine，等待连接结束（心跳/实时帧/closed 帧由 sse 负责）。
	if err := conn.Handoff(); err != nil {
		h.logAbort(r, conn, "移交写权失败", err)
		conn.AbortHandshake()
		return
	}
	<-conn.Done()
}

// writeRegisterFailure 把 sse.Register 错误映射为建连前 JSON 信封（S3 §12.1）。
func (h *StreamHandler) writeRegisterFailure(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, sse.ErrLimitReached):
		h.writeFailure(w, http.StatusTooManyRequests, streamCodeTooManyConns, "连接数超限",
			&ErrorDetails{RetryAfterMs: &h.deps.RetryAfterMs})
	case errors.Is(err, sse.ErrHubClosed):
		h.writeFailure(w, http.StatusServiceUnavailable, CodeUnavailable, "服务未就绪",
			&ErrorDetails{RetryAfterMs: &h.deps.RetryAfterMs})
	case errors.Is(err, sse.ErrInvalidPrincipal):
		h.writeFailure(w, http.StatusUnauthorized, streamCodeInvalidToken, "未认证", nil)
	default:
		h.deps.Logger.Error("sse 注册连接失败", "request_id", requestIDFrom(r), "err", err)
		h.writeFailure(w, http.StatusInternalServerError, CodeInternal, "服务器内部错误", nil)
	}
}

// writeUnavailable 在开流前依赖（rev/harness agents）读取失败时返回 503 unavailable。
func (h *StreamHandler) writeUnavailable(w http.ResponseWriter, r *http.Request, err error) {
	h.deps.Logger.Error("sse 开流前依赖读取失败", "request_id", requestIDFrom(r), "err", err)
	h.writeFailure(w, http.StatusServiceUnavailable, CodeUnavailable, "服务暂不可用",
		&ErrorDetails{RetryAfterMs: &h.deps.RetryAfterMs})
}

// logAbort 记录握手/补发失败（不记 token 与消息正文）。
func (h *StreamHandler) logAbort(r *http.Request, conn *sse.Conn, message string, err error) {
	h.deps.Logger.Warn(message, "request_id", requestIDFrom(r), "conn_id", conn.ID(),
		"account_id", conn.AccountID(), "role", string(conn.Role()), "err", err)
}

// writeFailure 输出建连前失败信封（草案 §1.2；与 api 既有 writeFailure 语义一致，但本 handler
// 不依赖 *Server，因此在本文件内实现，复用同一 failureResponse/ErrorDetails 类型与矩阵）。
func (h *StreamHandler) writeFailure(w http.ResponseWriter, status int, code, message string, details *ErrorDetails) {
	if details != nil && details.RetryAfterMs != nil &&
		(status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable) {
		w.Header().Set("Retry-After", retryAfterSeconds(*details.RetryAfterMs))
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(failureResponse{
		OK: false, Code: code, Message: message, Details: details,
	}); err != nil {
		h.deps.Logger.Debug("sse 失败信封写入失败（客户端可能已断开）", "err", err)
	}
}

// streamSSESink 是 sse.Sink 的 *http.ResponseWriter 适配：写、flush 与连接级写 deadline。
type streamSSESink struct {
	writer     http.ResponseWriter
	controller *http.ResponseController
}

// newStreamSink 用 http.ResponseController 包装 ResponseWriter（可穿透中间件 statusRecorder 的
// Unwrap），保留 Flush 与 SetWriteDeadline 能力（S1 §3.2/S3 §3.4）。
func newStreamSink(w http.ResponseWriter) *streamSSESink {
	return &streamSSESink{writer: w, controller: http.NewResponseController(w)}
}

// Write 写原始帧/心跳字节。
func (s *streamSSESink) Write(p []byte) (int, error) {
	return s.writer.Write(p)
}

// Flush 立即下发（反代关闭缓冲依赖逐帧 flush）。
func (s *streamSSESink) Flush() error {
	return s.controller.Flush()
}

// SetWriteDeadline 设置本次写 deadline；底层不支持（如 httptest.ResponseRecorder）时按
// http.ErrNotSupported 忽略，不阻断写流。
func (s *streamSSESink) SetWriteDeadline(deadline time.Time) error {
	if err := s.controller.SetWriteDeadline(deadline); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	return nil
}
