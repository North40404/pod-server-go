// Package api 实现 pod-server 的 HTTP 外壳：路由表、中间件链、响应信封、错误映射与运维端点。
//
// 设计（S1 §3.2/§5）：
//   - 标准库 net/http + ServeMux（Go 1.22 方法模式、Go 1.23 起用 Request.Pattern 取路由），不引入 Web 框架；
//   - 公共件固定为 middleware.go（中间件链与顺序）、reply.go（信封与 JSON 输出）、errors.go（错误码→状态码矩阵）、
//     health.go（/healthz、/readyz）、info.go（/info）；业务路由总表在 router.go（Batch 2 集成任务）。
//
// 中间件顺序固定（S1 §3.2；鉴权/角色门禁只包在需要登录的路由上）：
//
//	requestId → 访问日志 → panic 恢复 → CORS → [鉴权 → 角色门禁] → handler
//
// 实现边界（S1 §6.2 硬规则）：本包不出现 database/sql、不直接读写文件字节；
// 依赖全部由 main 装配（api.Options.Deps），handler 只依赖接口，便于用 net/http/httptest + fake 做单测。
// 协议契约以 protocol-v4-草案.md 为唯一权威：失败信封 §1.2、错误码矩阵 §1.5、
// 端点总索引 §10、/info 与 /readyz 冻结结构 §10.1。
package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"pod-server-go/internal/auth"
	"pod-server-go/internal/buildinfo"
	"pod-server-go/internal/config"
)

// ProtocolVersion 是 /info.protocol 的唯一取值，也是版本闸门（草案 §1.1/§10.1：客户端不匹配即停止）。
const ProtocolVersion = 4

// Readiness 由 main 注入，是 /readyz 的只读自检提供者。
// P1-A 使用骨架占位实现；Batch 2 接入 store/sse 后替换为真实探测（db/schema/dataDir/disk/wal/backup/sse）。
type Readiness interface {
	// Checks 返回各检查项结果；未返回的规范检查项按失败处理（不静默当就绪）。
	Checks(ctx context.Context) []Check
}

// Options 是构造 Server 所需的只读依赖；全部由 main 装配，本包不读文件/环境变量。
type Options struct {
	// Config 是生效配置（只读）。
	Config config.Config
	// Build 是构建期版本信息（ldflags 注入）。
	Build buildinfo.Info
	// Logger 是结构化日志；为空时使用 slog.Default()。
	Logger *slog.Logger
	// Readiness 是 /readyz 探测器；为空时所有检查按失败处理（返回 503）。
	Readiness Readiness
	// Metrics 是 /metrics 的只读文本提供者；为空时不注册 /metrics（P1-A 单测可省略）。
	Metrics MetricsProvider
	// Now 是时钟注入点（测试固定时间用）；为空时使用 time.Now。
	Now func() time.Time
	// Deps 是各业务域 handler 的依赖束（Batch 2 起由 main 注入；缺失的域不注册路由）。
	Deps Deps
}

// Server 持有 HTTP 层依赖与路由表。
type Server struct {
	cfg   config.Config
	build buildinfo.Info
	log   *slog.Logger
	ready Readiness
	// metrics 是 /metrics 的只读文本提供者（nil 表示未装配，不注册路由）。
	metrics MetricsProvider
	now     func() time.Time

	// 各业务域 handler（nil 表示该域未装配，路由不注册）。
	auth   *AuthHandlers
	conv   *ConvHandlers
	groups *GroupHandlers
	files  *FilesHandlers
	stream *StreamHandler
	access *AccessHandlers
	// 统一鉴权/角色门禁中间件（由 auth.Service 构造，全部业务路由共用）。
	authMW        func(http.Handler) http.Handler
	appOnlyMW     func(http.Handler) http.Handler
	harnessOnlyMW func(http.Handler) http.Handler

	handler http.Handler
}

// New 构造 HTTP 层并注册路由；返回的 Server 通过 Handler 交给 http.Server。
func New(opts Options) (*Server, error) {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	server := &Server{
		cfg:     opts.Config,
		build:   opts.Build,
		log:     opts.Logger,
		ready:   opts.Readiness,
		metrics: opts.Metrics,
		now:     opts.Now,
	}
	if err := server.buildHandlers(opts.Deps); err != nil {
		return nil, err
	}

	mux := http.NewServeMux()
	server.registerRoutes(mux)
	server.handler = chain(mux, server.middleware()...)
	return server, nil
}

// buildHandlers 按 Deps 构造各域 handler 与统一鉴权中间件；依赖缺失时早失败（启动即暴露配置错误）。
//
// 约定：
//   - 未注入 Service 的域不注册路由（api 包仍可单独构造，便于 httptest 单测）；
//   - 注入部分依赖（如只有 Hub 没有 Replay）视为装配错误，直接返回 error 而不是静默降级。
func (s *Server) buildHandlers(deps Deps) error {
	if deps.Auth.Service != nil {
		authHandlers, err := s.NewAuth(deps.Auth)
		if err != nil {
			return fmt.Errorf("api: 构造认证 handler: %w", err)
		}
		authMiddleware, err := authHandlers.Middleware()
		if err != nil {
			return fmt.Errorf("api: 构造鉴权中间件: %w", err)
		}
		appOnly, err := authHandlers.RequireRole(auth.RoleApp)
		if err != nil {
			return fmt.Errorf("api: 构造角色门禁中间件: %w", err)
		}
		harnessOnly, err := authHandlers.RequireRole(auth.RoleHarness)
		if err != nil {
			return fmt.Errorf("api: 构造 harness 角色门禁中间件: %w", err)
		}
		s.auth = authHandlers
		s.authMW = authMiddleware
		s.appOnlyMW = appOnly
		s.harnessOnlyMW = harnessOnly
	}

	if deps.Conv.Conversations != nil || deps.Conv.Messages != nil {
		if deps.Conv.Principal == nil {
			deps.Conv.Principal = defaultIdentityPrincipal
		}
		s.conv = NewConvHandlers(s, deps.Conv)
	}

	if deps.Groups.Service != nil {
		if deps.Groups.Principal == nil {
			deps.Groups.Principal = defaultIdentityPrincipal
		}
		s.groups = NewGroupHandlers(s, deps.Groups)
	}

	if deps.Files.Files != nil || deps.Files.Drive != nil {
		if deps.Files.Principal == nil {
			deps.Files.Principal = defaultFilesPrincipal
		}
		if deps.Files.Logger == nil {
			deps.Files.Logger = s.log
		}
		if deps.Files.Now == nil {
			deps.Files.Now = s.now
		}
		s.files = NewFilesHandlers(s, deps.Files)
	}

	// P5 接入域（harness/agent/sync）：依赖为 *access.Service，由 main 装配。
	if deps.Access.Service != nil {
		s.access = NewAccessHandlers(s, deps.Access)
	}

	switch {
	case deps.Stream.Hub == nil && deps.Stream.Replay == nil:
		// SSE 未装配：不注册 /stream。
	case deps.Stream.Hub == nil || deps.Stream.Replay == nil:
		return errors.New("api: StreamDeps 需要同时注入 Hub 与 Replay")
	default:
		if deps.Stream.Principal == nil {
			deps.Stream.Principal = defaultStreamPrincipal
		}
		if deps.Stream.Logger == nil {
			deps.Stream.Logger = s.log
		}
		if deps.Stream.Now == nil {
			deps.Stream.Now = s.now
		}
		stream, err := NewStreamHandler(deps.Stream)
		if err != nil {
			return fmt.Errorf("api: 构造 /stream handler: %w", err)
		}
		s.stream = stream
	}
	return nil
}

// Handler 返回挂好中间件链的 http.Handler，由 main 交给 http.Server。
func (s *Server) Handler() http.Handler {
	return s.handler
}

// Close 释放 HTTP 层资源；优雅退出时在 http.Server.Shutdown 之后调用。
// P1-A 暂无可释放资源；Batch 2 在此关闭 SSE Hub（向全部连接推 closed 帧）并等待后台 goroutine。
func (s *Server) Close(_ context.Context) error {
	return nil
}

// rootResponse 是根路径的轻量身份响应（非协议端点，字段自定）。
type rootResponse struct {
	OK        bool     `json:"ok"`
	Name      string   `json:"name"`
	Version   string   `json:"version"`
	Protocol  int      `json:"protocol"`
	Endpoints []string `json:"endpoints"`
}

// handleRoot 是根路径的轻量身份响应。
// v4 端点总索引未列 "/"（草案 §10 只列了废弃路径），是否保留内置首页归 P6 端点表（S1 §4 占位）；
// 此处只返回最小 JSON，不返回 HTML。endpoints 只列「已装配」的运维端点（/metrics 未注入时不列）。
func (s *Server) handleRoot(w http.ResponseWriter, r *http.Request) {
	endpoints := []string{"/info", "/healthz", "/readyz"}
	if s.metrics != nil {
		endpoints = append(endpoints, "/metrics")
	}
	s.writeJSON(w, r, http.StatusOK, rootResponse{
		OK:        true,
		Name:      s.cfg.ServerName,
		Version:   s.build.Version,
		Protocol:  ProtocolVersion,
		Endpoints: endpoints,
	})
}

// handleNotFound 把未匹配请求统一为 404 not_found（草案 §1.5 通用行；不返回 HTML、不回显路径）。
func (s *Server) handleNotFound(w http.ResponseWriter, r *http.Request) {
	s.writeFailure(w, r, http.StatusNotFound, CodeNotFound, "接口不存在", nil)
}
