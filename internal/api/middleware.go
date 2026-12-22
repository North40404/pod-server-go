// 本文件是中间件链与顺序的唯一实现（S1 §3.2：顺序显式固定，避免每个 handler 自己拼鉴权）。
package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"net/http"
	"runtime/debug"
	"strings"
	"time"
)

// middleware 是标准库风格的中间件签名。
type middleware func(http.Handler) http.Handler

// chain 按声明顺序包装 handler：chain(h, a, b) 的执行顺序为 a → b → h。
func chain(final http.Handler, middlewares ...middleware) http.Handler {
	for index := len(middlewares) - 1; index >= 0; index-- {
		final = middlewares[index](final)
	}
	return final
}

// middleware 返回固定顺序的中间件链：requestId → 访问日志 → panic 恢复 → CORS。
// Batch 2 在 CORS 之后追加「鉴权 → 限流」（S1 §3.2），顺序不得随意调整。
func (s *Server) middleware() []middleware {
	return []middleware{s.requestID, s.accessLog, s.recoverPanic, s.cors}
}

// ctxKey 是本包的 context key 类型，避免与其它包冲突。
type ctxKey int

// ctxKeyRequestID 是请求号在 context 中的键。
const ctxKeyRequestID ctxKey = iota

// requestID 生成/透传请求号并回写 X-Request-Id。
// 协议失败信封没有请求号字段，排障按响应头关联日志（S1 §3.5）。
func (s *Server) requestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimSpace(r.Header.Get("X-Request-Id"))
		if !validRequestID(id) {
			id = newRequestID()
		}
		w.Header().Set("X-Request-Id", id)
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), ctxKeyRequestID, id)))
	})
}

// accessLog 每请求一条结构化日志：method/route/status/dur_ms/ip。
// route 取 ServeMux 匹配到的模式（Go 1.23+ Request.Pattern），避免原始路径导致日志高基数；
// 不记 token/密码/正文（S1 §3.5 脱敏要求）。
func (s *Server) accessLog(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		recorder := &statusRecorder{ResponseWriter: w}
		next.ServeHTTP(recorder, r)

		route := r.Pattern
		if route == "" {
			route = "unmatched"
		}
		s.log.Info("http_request",
			"request_id", requestIDFrom(r),
			"method", r.Method,
			"route", route,
			"status", recorder.statusCode(),
			"dur_ms", time.Since(start).Milliseconds(),
			"ip", s.clientIP(r),
		)
	})
}

// recoverPanic 兜底 handler panic：记录堆栈并返回 500 internal，保证单请求异常不拖垮进程（S1 §8）。
func (s *Server) recoverPanic(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			recovered := recover()
			if recovered == nil {
				return
			}
			if recovered == http.ErrAbortHandler {
				panic(recovered) // 保留标准库的主动中止语义（不输出 500）
			}
			s.log.Error("http_handler_panic",
				"request_id", requestIDFrom(r),
				"route", r.Pattern,
				"panic", fmt.Sprint(recovered),
				"stack", string(debug.Stack()),
			)
			s.writeFailure(w, r, http.StatusInternalServerError, CodeInternal, "服务器内部错误", nil)
		}()
		next.ServeHTTP(w, r)
	})
}

// cors 处理跨域：默认允许任意来源（桌面/Android 壳与本地调试），可在配置中收紧 server.corsOrigins。
// 鉴权走 Authorization 头而非 Cookie，因此不启用 Allow-Credentials（不对 "*" 放开凭证）。
func (s *Server) cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if origin := r.Header.Get("Origin"); origin != "" {
			switch {
			case s.corsWildcard():
				w.Header().Set("Access-Control-Allow-Origin", "*")
			case s.corsAllowed(origin):
				w.Header().Set("Access-Control-Allow-Origin", origin)
				w.Header().Add("Vary", "Origin")
			}
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PATCH, PUT, DELETE, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers",
				"Authorization, Content-Type, X-File-Name, X-Folder-Id, X-Upload-Id, X-Device-Id, X-Device-Request-Token, X-Request-Id")
			w.Header().Set("Access-Control-Max-Age", "600")
		}
		// 预检请求在进入路由前直接结束；非预检 OPTIONS 仍走路由（当前统一 404）。
		if r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != "" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// corsWildcard 判断配置是否允许任意来源。
func (s *Server) corsWildcard() bool {
	for _, allowed := range s.cfg.Server.CORSOrigins {
		if allowed == "*" {
			return true
		}
	}
	return false
}

// corsAllowed 判断来源是否在配置白名单内（精确匹配）。
func (s *Server) corsAllowed(origin string) bool {
	for _, allowed := range s.cfg.Server.CORSOrigins {
		if allowed == origin {
			return true
		}
	}
	return false
}

// clientIP 返回调用方 IP：默认只信任 RemoteAddr；仅当 trustProxy=true 时才采纳
// X-Forwarded-For 首个地址（S1 §4.1：默认关闭，防止伪造 IP 绕过登录限流）。
func (s *Server) clientIP(r *http.Request) string {
	if s.cfg.TrustProxy {
		if forwarded := r.Header.Get("X-Forwarded-For"); forwarded != "" {
			if first := strings.TrimSpace(strings.Split(forwarded, ",")[0]); first != "" {
				return first
			}
		}
	}
	if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		return host
	}
	return r.RemoteAddr
}

// requestIDFrom 从 context 取请求号；不存在时返回空串。
func requestIDFrom(r *http.Request) string {
	id, _ := r.Context().Value(ctxKeyRequestID).(string)
	return id
}

// validRequestID 只接受调用方透传的简单安全字符（8-128 位），否则重新生成，避免日志注入。
func validRequestID(id string) bool {
	if len(id) < 8 || len(id) > 128 {
		return false
	}
	for _, char := range id {
		switch {
		case char >= 'a' && char <= 'z', char >= 'A' && char <= 'Z', char >= '0' && char <= '9',
			char == '-', char == '_':
		default:
			return false
		}
	}
	return true
}

// newRequestID 生成 16 字符十六进制请求号（crypto/rand，不参与安全判定）。
func newRequestID() string {
	var buffer [8]byte
	if _, err := rand.Read(buffer[:]); err != nil {
		return "req-fallback"
	}
	return hex.EncodeToString(buffer[:])
}

// statusRecorder 记录响应状态码，并透传 Flush/Unwrap，保证 SSE 写流不被中间件破坏（S1 §3.2）。
type statusRecorder struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

// WriteHeader 记录首个状态码并透传（重复 WriteHeader 由标准库自行忽略）。
func (r *statusRecorder) WriteHeader(status int) {
	if !r.wroteHeader {
		r.status = status
		r.wroteHeader = true
	}
	r.ResponseWriter.WriteHeader(status)
}

// Write 在未显式写头时按 200 记录，然后透传字节。
func (r *statusRecorder) Write(payload []byte) (int, error) {
	if !r.wroteHeader {
		r.WriteHeader(http.StatusOK)
	}
	return r.ResponseWriter.Write(payload)
}

// Flush 透传 http.Flusher，供 SSE 使用。
func (r *statusRecorder) Flush() {
	if flusher, ok := r.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

// Unwrap 供 http.ResponseController 逐层取到底层 ResponseWriter。
func (r *statusRecorder) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}

// statusCode 返回最终响应状态码，未显式 WriteHeader 时按 200 记录。
func (r *statusRecorder) statusCode() int {
	if r.status == 0 {
		return http.StatusOK
	}
	return r.status
}
