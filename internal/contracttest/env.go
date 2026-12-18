package contracttest

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"pod-server-go/internal/access"
	"pod-server-go/internal/api"
	"pod-server-go/internal/auth"
	"pod-server-go/internal/buildinfo"
	"pod-server-go/internal/config"
	"pod-server-go/internal/domain"
	"pod-server-go/internal/drive"
	"pod-server-go/internal/files"
	"pod-server-go/internal/sse"
	"pod-server-go/internal/store"
)

// 进程内执行常量。
const (
	// directRemoteAddr 是进程内直接调用 handler 时伪造的客户端地址（限流键稳定性用）。
	directRemoteAddr = "192.0.2.1:1234"
	// directHost 是进程内直接调用 handler 的伪 base URL。
	directHost = "http://inproc"
)

// FakeClock 是可推进的毫秒时钟（注入 auth/domain/api/files/drive/sse，mocks.clockMs 用）。
type FakeClock struct {
	mu sync.Mutex
	ms int64
}

// NewFakeClock 构造固定时刻的时钟。
func NewFakeClock(ms int64) *FakeClock { return &FakeClock{ms: ms} }

// Now 返回当前注入时间（UTC）。
func (c *FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return time.UnixMilli(c.ms).UTC()
}

// Millis 返回当前注入毫秒。
func (c *FakeClock) Millis() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ms
}

// Set 设置当前注入毫秒。
func (c *FakeClock) Set(ms int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ms = ms
}

// ReadinessStub 是可注入失败项的就绪探测器（info pack 的 faultInject readyz 用）。
type ReadinessStub struct {
	mu       sync.Mutex
	failures map[string]string
}

// NewReadinessStub 构造全部通过的探测器。
func NewReadinessStub() *ReadinessStub {
	return &ReadinessStub{failures: make(map[string]string)}
}

// checksOrder 与 api 的 /readyz 固定七项一致（草案 §10.1）。
var checksOrder = []string{"db", "schema", "dataDir", "disk", "wal", "backup", "sse"}

// Checks 实现 api.Readiness。
func (r *ReadinessStub) Checks(_ context.Context) []api.Check {
	r.mu.Lock()
	defer r.mu.Unlock()
	checks := make([]api.Check, 0, len(checksOrder))
	for _, name := range checksOrder {
		check := api.Check{Name: name, OK: true}
		if detail, failed := r.failures[name]; failed {
			check.OK = false
			check.Detail = detail
		}
		checks = append(checks, check)
	}
	return checks
}

// Fail 让指定检查项失败。
func (r *ReadinessStub) Fail(name, detail string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failures[name] = detail
}

// Clear 清除全部注入失败。
func (r *ReadinessStub) Clear() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failures = make(map[string]string)
}

// EnvOptions 是 Env 构造参数。
type EnvOptions struct {
	// BaseNow 是本次运行的基准毫秒时间戳（$now）。
	BaseNow int64
	// Logger 是可选的日志器（默认丢弃所有日志）。
	Logger *slog.Logger
	// MutateConfig 是 pack 前置配置的修改函数。
	MutateConfig func(*config.Config)
	// BaseURL 非空时表示对运行中服务的外部模式（不打开本地 store/服务）。
	BaseURL string
}

// Env 是「真实 Go 服务 + fixtures 执行上下文」。
type Env struct {
	// external 表示外部服务模式（--base-url）。
	external bool
	// BaseURL 是外部服务地址（external 模式）。
	BaseURL string

	// Cfg 是当前生效配置。
	Cfg config.Config
	// DataDir 是临时数据目录（external 模式为空）。
	DataDir string
	// DB 是真实 SQLite 连接（external 模式为 nil）。
	DB *store.DB
	// rawDB 是测试专用直连（seed/setup 直插 SQL；见 README「测试专用缝」）。
	rawDB *sql.DB
	// Clock 是注入时钟。
	Clock *FakeClock
	// Hub 是 SSE Hub。
	Hub *sse.Hub
	// Auth 是认证服务。
	Auth *auth.Service
	// Conv 是会话服务。
	Conv *domain.ConversationService
	// Msg 是消息服务。
	Msg *domain.MessageService
	// MsgLimiter 是消息/typing 限流器。
	MsgLimiter *domain.RateLimiter
	// Files 是聊天附件服务。
	Files *files.Service
	// Drive 是网盘服务。
	Drive *drive.Service
	// Access 是 P5 接入域服务（harness/agents/sync）。
	Access *access.Service
	// Readiness 是 /readyz 探测器（可注入失败）。
	Readiness *ReadinessStub

	// Log 是日志器。
	Log *slog.Logger
	// BaseNow 是运行基准毫秒。
	BaseNow int64

	apiServer *api.Server
	holder    *handlerHolder
	http      *httptest.Server
	authRand  io.Reader
}

// handlerHolder 是可热替换的 http.Handler（setup 改变配置后重建路由层）。
type handlerHolder struct {
	mu      sync.RWMutex
	handler http.Handler
}

// ServeHTTP 实现 http.Handler。
func (h *handlerHolder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mu.RLock()
	handler := h.handler
	h.mu.RUnlock()
	handler.ServeHTTP(w, r)
}

// Handler 返回当前路由层 handler。
func (h *handlerHolder) Handler() http.Handler {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.handler
}

// set 原子替换路由层 handler。
func (h *handlerHolder) set(handler http.Handler) {
	h.mu.Lock()
	h.handler = handler
	h.mu.Unlock()
}

// NewEnv 构造进程内真实服务（临时 dataDir + 真实 store/api/auth/domain/sse/files/drive）。
func NewEnv(options EnvOptions) (*Env, error) {
	baseNow := options.BaseNow
	if baseNow == 0 {
		baseNow = time.Now().UnixMilli()
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	env := &Env{Log: logger, BaseNow: baseNow, Clock: NewFakeClock(baseNow), Readiness: NewReadinessStub()}
	if options.BaseURL != "" {
		env.external = true
		env.BaseURL = strings.TrimRight(options.BaseURL, "/")
		return env, nil
	}

	dataDir, err := os.MkdirTemp("", "pod-contracttest-*")
	if err != nil {
		return nil, fmt.Errorf("创建临时数据目录: %w", err)
	}
	env.DataDir = dataDir

	cfg := config.Default()
	cfg.DataDir = dataDir
	cfg.Server.Listen = "127.0.0.1:0"
	cfg.Registration.Mode = config.ModeOpen
	cfg.Registration.MaxAccounts = 0
	if options.MutateConfig != nil {
		options.MutateConfig(&cfg)
	}
	env.Cfg = cfg

	db, err := store.Open(cfg.DataDir, store.Options{})
	if err != nil {
		_ = os.RemoveAll(dataDir)
		return nil, fmt.Errorf("打开 store: %w", err)
	}
	env.DB = db
	if err := db.Setup(context.Background()); err != nil {
		_ = db.Close()
		_ = os.RemoveAll(dataDir)
		return nil, fmt.Errorf("store 迁移: %w", err)
	}
	rawDSN := "file:" + filepath.ToSlash(db.Path()) +
		"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"
	rawDB, err := sql.Open("sqlite", rawDSN)
	if err != nil {
		_ = db.Close()
		_ = os.RemoveAll(dataDir)
		return nil, fmt.Errorf("打开测试直连: %w", err)
	}
	rawDB.SetMaxOpenConns(2)
	env.rawDB = rawDB

	env.Hub = sse.New(sse.Config{Logger: logger, Now: env.Clock.Now})
	env.holder = &handlerHolder{}
	if err := env.buildServices(); err != nil {
		_ = rawDB.Close()
		_ = db.Close()
		_ = os.RemoveAll(dataDir)
		return nil, err
	}
	env.http = httptest.NewServer(env.holder)
	return env, nil
}

// HTTPURL 返回真实 HTTP 服务地址（进程内模式）。
func (e *Env) HTTPURL() string {
	if e.external {
		return e.BaseURL
	}
	return e.http.URL
}

// RawDB 返回测试直连（seed/setup 直插 SQL 用）。
func (e *Env) RawDB() *sql.DB { return e.rawDB }

// Rebuild 按当前配置重建业务服务与路由层（保持同一 DB/Hub/临时目录；用于 config setup 与限流复位）。
func (e *Env) Rebuild(mutate func(*config.Config)) error {
	if e.external {
		return fmt.Errorf("外部模式不支持重建服务")
	}
	cfg := e.Cfg
	mutate(&cfg)
	e.Cfg = cfg
	return e.buildServices()
}

// buildServices 装配全部业务服务与 HTTP 路由层。
func (e *Env) buildServices() error {
	if e.Auth != nil {
		_ = e.Auth.Close()
	}
	repo := auth.NewRepository(e.DB, store.AuthExtras{})
	authService, err := auth.NewService(auth.ServiceOptions{
		Repo:           repo,
		Config:         auth.ConfigFrom(e.Cfg),
		Logger:         e.Log,
		Now:            e.Clock.Now,
		Random:         e.authRand,
		Passwords:      auth.NewArgon2idHasher(0, 0, 0, 0, 0),
		Emit:           newAuthEventEmitter(e.Hub, e.Log),
		AccountAdmin:   auth.NewAccountAdmin(e.DB),
		DeviceRequests: auth.NewDeviceRequestAdmin(e.DB),
	})
	if err != nil {
		return fmt.Errorf("构造 auth.Service: %w", err)
	}
	e.Auth = authService

	domainRepo := store.NewRepo(e.DB)
	conversationService := domain.NewConversationService(domainRepo, domainRepo,
		domain.WithConversationClock(e.Clock.Now),
		domain.WithConversationEvents(newDomainEmitter(e.Hub, e.Log)))
	e.Conv = conversationService

	limiter := domain.NewRateLimiter(e.Clock.Now, domain.RateLimits{})
	e.MsgLimiter = limiter
	e.Msg = domain.NewMessageService(domainRepo, domainRepo, domainRepo, domainRepo,
		domain.WithMessageClock(e.Clock.Now),
		domain.WithMessageEvents(newDomainEmitter(e.Hub, e.Log)),
		domain.WithRateLimiter(limiter))

	filesService, err := files.NewService(files.Config{
		DataDir:      e.Cfg.DataDir,
		FileMaxBytes: e.Cfg.Limits.FileMaxBytes,
		QuotaBytes:   e.Cfg.Limits.AttachmentQuotaBytes,
		PendingTTL:   time.Duration(e.Cfg.Limits.AttachmentPendingTTLMs) * time.Millisecond,
		Logger:       e.Log,
		Now:          e.Clock.Now,
	}, store.NewFilesRepo(e.DB))
	if err != nil {
		return fmt.Errorf("构造 files.Service: %w", err)
	}
	e.Files = filesService

	driveService, err := drive.NewService(drive.Config{
		DataDir:          e.Cfg.DataDir,
		FileMaxBytes:     e.Cfg.Limits.DriveFileMaxBytes,
		QuotaBytes:       e.Cfg.Limits.DriveQuotaBytes,
		DefaultListLimit: e.Cfg.Limits.DriveListLimit.Default,
		MaxListLimit:     e.Cfg.Limits.DriveListLimit.Max,
		Logger:           e.Log,
		Now:              e.Clock.Now,
	}, store.NewDriveRepo(e.DB), api.NewChatAttachmentSource(filesService))
	if err != nil {
		return fmt.Errorf("构造 drive.Service: %w", err)
	}
	e.Drive = driveService

	accessService, err := access.New(access.Options{
		DB:      e.DB,
		Runtime: newAccessRuntime(e.Hub, e.Log),
		Logger:  e.Log,
		Now:     e.Clock.Now,
	})
	if err != nil {
		return fmt.Errorf("构造 access.Service: %w", err)
	}
	e.Access = accessService

	server, err := api.New(api.Options{
		Config:    e.Cfg,
		Build:     buildinfo.Current(),
		Logger:    e.Log,
		Readiness: e.Readiness,
		Now:       e.Clock.Now,
		Deps: api.Deps{
			Auth: api.AuthDeps{Service: authService, Config: e.Cfg, Logger: e.Log, Now: e.Clock.Now},
			Conv: api.ConvDeps{
				Conversations: conversationService,
				Messages:      e.Msg,
				Principal:     newIdentityPrincipal(e.DB, e.Log),
			},
			Files: api.FilesDeps{
				Files:     filesService,
				Drive:     driveService,
				Config:    e.Cfg,
				Logger:    e.Log,
				Now:       e.Clock.Now,
				Principal: newFilesPrincipal(e.DB, e.Log),
			},
			Stream: api.StreamDeps{
				Hub:    e.Hub,
				Replay: newReplaySource(domainRepo, e.Log),
				Rev:    func(ctx context.Context) (int64, error) { return store.GetRev(ctx, e.DB) },
				HarnessAgents: func(ctx context.Context, harnessID string) ([]string, error) {
					return store.ListHarnessAgents(ctx, e.DB, harnessID)
				},
				Principal: newStreamPrincipal(e.DB, e.Log),
				Now:       e.Clock.Now,
				Logger:    e.Log,
			},
			Access: api.AccessDeps{Service: accessService},
		},
	})
	if err != nil {
		return fmt.Errorf("构造 api.Server: %w", err)
	}
	e.apiServer = server
	e.holder.set(server.Handler())
	return nil
}

// SetAuthRandom 设置认证服务随机源（mocks.challenge 固定 nonce 用）并重建服务。
func (e *Env) SetAuthRandom(reader io.Reader) error {
	e.authRand = reader
	return e.buildServices()
}

// Close 释放 Env 资源。
func (e *Env) Close() {
	if e.external {
		return
	}
	if e.http != nil {
		e.http.Close()
	}
	if e.Hub != nil {
		e.Hub.CloseAll(sse.ClosedServerShutdown, sse.DefaultShutdownBudget)
	}
	if e.Auth != nil {
		_ = e.Auth.Close()
	}
	if e.rawDB != nil {
		_ = e.rawDB.Close()
	}
	if e.DB != nil {
		_ = e.DB.Close()
	}
	if e.DataDir != "" {
		_ = os.RemoveAll(e.DataDir)
	}
}

// ------------------------------------------------ HTTP 请求执行

// PreparedRequest 是占位符展开后的请求。
type PreparedRequest struct {
	Method       string
	Path         string
	Headers      map[string]string
	BodyKind     string // json|raw|base64|synthetic|none
	JSONBody     any
	RawBody      []byte
	SyntheticLen int64
	// DeclaredLength > 0 表示模拟真实客户端自动发送 Content-Length（无显式头时）。
	DeclaredLength int64
}

// Response 是执行结果。
type Response struct {
	Status        int
	Header        http.Header
	Body          []byte
	JSON          any
	HasJSON       bool
	ContentLength int64
	// Frames 是 SSE 响应收集到的 data 帧（streamMode 执行时）。
	Frames []map[string]any
}

// Execute 执行一个已展开请求；streamMode 为 true 时按 SSE 读帧直到 stop 返回 true/超时。
func (e *Env) Execute(request PreparedRequest, streamMode bool, stop func(frames []map[string]any) bool, timeout time.Duration) (*Response, error) {
	if streamMode {
		return e.executeStream(request, stop, timeout)
	}
	if e.external {
		return e.executeExternal(request)
	}
	return e.executeDirect(request)
}

// executeDirect 通过进程内 handler 直接调用（可模拟缺失 Content-Length / 合成大 body）。
func (e *Env) executeDirect(request PreparedRequest) (*Response, error) {
	body, _, err := e.buildBody(request)
	if err != nil {
		return nil, err
	}
	httpRequest, err := http.NewRequest(request.Method, directHost+request.Path, body)
	if err != nil {
		return nil, fmt.Errorf("构造请求 %s %s: %w", request.Method, request.Path, err)
	}
	if body == nil {
		httpRequest.Body = nil
		httpRequest.ContentLength = 0
	} else {
		// 默认模拟「未显式声明 Content-Length」（chunked）：fixtures 的缺 CL 负例依赖该语义。
		httpRequest.ContentLength = -1
		if request.BodyKind == "synthetic" {
			httpRequest.ContentLength = request.SyntheticLen
		}
		if request.DeclaredLength > 0 {
			httpRequest.ContentLength = request.DeclaredLength
		}
	}
	httpRequest.RemoteAddr = directRemoteAddr
	for name, value := range request.Headers {
		if strings.EqualFold(name, "Content-Length") {
			parsed, parseErr := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
			if parseErr != nil {
				return nil, fmt.Errorf("请求头 Content-Length 非法 %q: %w", value, parseErr)
			}
			httpRequest.ContentLength = parsed
			continue
		}
		httpRequest.Header.Set(name, value)
	}
	if httpRequest.Header.Get("Content-Type") == "" && request.BodyKind == "json" {
		httpRequest.Header.Set("Content-Type", "application/json")
	}
	// 带超时保护：若某个非流式用例意外触发了 SSE 长连接（handler 不返回），不能挂死测试。
	type directOutcome struct{ recorder *httptest.ResponseRecorder }
	done := make(chan directOutcome, 1)
	handler := e.holder.Handler()
	go func() {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httpRequest)
		done <- directOutcome{recorder: recorder}
	}()
	var recorder *httptest.ResponseRecorder
	select {
	case outcome := <-done:
		recorder = outcome.recorder
	case <-time.After(15 * time.Second):
		return nil, fmt.Errorf("handler 15s 未返回（%s %s 可能误开了流式响应）", request.Method, request.Path)
	}
	result := &Response{
		Status:        recorder.Code,
		Header:        recorder.Header().Clone(),
		Body:          recorder.Body.Bytes(),
		ContentLength: contentLengthOf(recorder.Header(), int64(recorder.Body.Len())),
	}
	e.decodeJSONBody(result)
	return result, nil
}

// executeExternal 通过真实 HTTP 访问运行中的服务（--base-url 模式）。
func (e *Env) executeExternal(request PreparedRequest) (*Response, error) {
	if request.BodyKind == "synthetic" {
		return nil, fmt.Errorf("--base-url 模式不支持 bodySynthetic（应由进程内模式执行）")
	}
	body, _, err := e.buildBody(request)
	if err != nil {
		return nil, err
	}
	httpRequest, err := http.NewRequest(request.Method, e.BaseURL+request.Path, body)
	if err != nil {
		return nil, fmt.Errorf("构造请求 %s %s: %w", request.Method, request.Path, err)
	}
	for name, value := range request.Headers {
		httpRequest.Header.Set(name, value)
	}
	if httpRequest.Header.Get("Content-Type") == "" && request.BodyKind == "json" {
		httpRequest.Header.Set("Content-Type", "application/json")
	}
	client := &http.Client{Timeout: 30 * time.Second}
	httpResponse, err := client.Do(httpRequest)
	if err != nil {
		return nil, fmt.Errorf("请求 %s %s: %w", request.Method, request.Path, err)
	}
	defer func() { _ = httpResponse.Body.Close() }()
	data, err := io.ReadAll(httpResponse.Body)
	if err != nil {
		return nil, fmt.Errorf("读取响应: %w", err)
	}
	result := &Response{
		Status:        httpResponse.StatusCode,
		Header:        httpResponse.Header.Clone(),
		Body:          data,
		ContentLength: contentLengthOf(httpResponse.Header, httpResponse.ContentLength),
	}
	e.decodeJSONBody(result)
	return result, nil
}

// buildBody 按请求体种类构造 body 与 Content-Length（无显式长度时用 -1 模拟 chunked）。
func (e *Env) buildBody(request PreparedRequest) (io.Reader, int64, error) {
	switch request.BodyKind {
	case "json":
		data, err := marshalJSON(request.JSONBody)
		if err != nil {
			return nil, 0, fmt.Errorf("序列化请求 JSON: %w", err)
		}
		return bytes.NewReader(data), int64(len(data)), nil
	case "raw":
		return bytes.NewReader(request.RawBody), int64(len(request.RawBody)), nil
	case "base64":
		return bytes.NewReader(request.RawBody), int64(len(request.RawBody)), nil
	case "synthetic":
		return io.LimitReader(zeroReader{}, request.SyntheticLen), request.SyntheticLen, nil
	default:
		return nil, 0, nil
	}
}

// contentLengthOf 取响应 Content-Length（头优先，其次 fallback）。
func contentLengthOf(header http.Header, fallback int64) int64 {
	if value := header.Get("Content-Length"); value != "" {
		if parsed, err := strconv.ParseInt(value, 10, 64); err == nil {
			return parsed
		}
	}
	return fallback
}

// decodeJSONBody 尝试把响应 body 解析为 JSON（UseNumber 保留整数精度）。
func (e *Env) decodeJSONBody(result *Response) {
	if len(result.Body) == 0 {
		return
	}
	trimmed := bytes.TrimSpace(result.Body)
	if len(trimmed) == 0 || (trimmed[0] != '{' && trimmed[0] != '[') {
		return
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.UseNumber()
	var decoded any
	if err := decoder.Decode(&decoded); err != nil {
		return
	}
	result.JSON = decoded
	result.HasJSON = true
}

// executeStream 打开真实 SSE 连接读帧（/stream 200 用例与 sseListen 用）。
func (e *Env) executeStream(request PreparedRequest, stop func(frames []map[string]any) bool, timeout time.Duration) (*Response, error) {
	if request.BodyKind != "none" && request.BodyKind != "" {
		return nil, fmt.Errorf("/stream 请求不接受 body")
	}
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	client := &http.Client{Timeout: 0}
	var httpResponse *http.Response
	var lastBody []byte
	var lastStatus int
	for attempt := 0; attempt < 20; attempt++ {
		streamContext, cancel := context.WithTimeout(context.Background(), timeout+15*time.Second)
		httpRequest, err := http.NewRequest(request.Method, e.HTTPURL()+request.Path, nil)
		if err != nil {
			cancel()
			return nil, fmt.Errorf("构造 /stream 请求: %w", err)
		}
		for name, value := range request.Headers {
			httpRequest.Header.Set(name, value)
		}
		httpRequest = httpRequest.WithContext(streamContext)
		httpResponse, err = client.Do(httpRequest)
		if err != nil {
			cancel()
			return nil, fmt.Errorf("/stream 请求: %w", err)
		}
		if httpResponse.StatusCode == http.StatusOK {
			connection := newSSEConnection(httpResponse.Body)
			go connection.run()
			frames, _ := connection.wait(stop, timeout)
			_ = httpResponse.Body.Close()
			cancel()
			return &Response{Status: http.StatusOK, Header: httpResponse.Header.Clone(), Frames: frames, ContentLength: -1}, nil
		}
		lastStatus = httpResponse.StatusCode
		lastBody, _ = io.ReadAll(httpResponse.Body)
		_ = httpResponse.Body.Close()
		cancel()
		// 前序连接可能还在服务端注销中 → 429 短暂重试（避免用例间连接上限竞态）。
		if httpResponse.StatusCode != http.StatusTooManyRequests && httpResponse.StatusCode != http.StatusServiceUnavailable {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	result := &Response{Status: lastStatus, Body: lastBody}
	e.decodeJSONBody(result)
	return result, nil
}

// errorsIsNotFound 判断错误链是否包含 domain/store 的「记录不存在」。
func errorsIsNotFound(err error) bool {
	return errors.Is(err, domain.ErrNotFound) || errors.Is(err, store.ErrNotFound)
}

// ------------------------------------------------ Principal / 事件 / 补发装配（与 cmd/pod-server 同口径）

// newAccessRuntime 把接入域（harness/agent）的通知端口适配为 sse.Hub 调用。
func newAccessRuntime(hub *sse.Hub, logger *slog.Logger) access.Runtime {
	return &accessRuntime{hub: hub, logger: logger}
}

// accessRuntime 是 access.Runtime 的 SSE 实现。
type accessRuntime struct {
	hub    *sse.Hub
	logger *slog.Logger
}

// HarnessOnline 实现 access.Runtime：是否存在活 harness SSE。
func (r *accessRuntime) HarnessOnline(harnessID string) bool {
	return r.hub.HasLiveHarnessConn(harnessID)
}

// HarnessAgentsChanged 实现 access.Runtime：attach/detach 后重建 harness 订阅集。
func (r *accessRuntime) HarnessAgentsChanged(harnessID string, agentIDs []string, _ []string) {
	updated := r.hub.UpdateHarnessAgents(harnessID, agentIDs)
	r.logger.Debug("sse.harness_agents_updated", "harness_id", harnessID,
		"agents", len(agentIDs), "conns", updated)
}

// HarnessDeleted 实现 access.Runtime：删除 harness 后向其连接推 closed{harness_deleted}。
func (r *accessRuntime) HarnessDeleted(harnessID string) {
	r.hub.CloseBy(sse.ConnFilter{HarnessID: harnessID, Role: sse.RoleHarness}, sse.ClosedHarnessDeleted)
}

// StateChanged 实现 access.Runtime：结构变化推 state{rev_changed}（app+harness 连接）。
func (r *accessRuntime) StateChanged(accountIDs []string, rev int64) {
	if _, err := r.hub.PublishState(accountIDs, rev, sse.StateRevChanged); err != nil {
		r.logger.Warn("SSE state 广播失败", "frame", "state", "err", err)
	}
}

// AppStateChanged 实现 access.Runtime：只向 app 连接推 state{rev_changed}（删除 agent 用，
// 不通知 harness：不调用 UpdateHarnessAgents、不下发 state）。
func (r *accessRuntime) AppStateChanged(accountIDs []string, rev int64) {
	if _, err := r.hub.PublishAppState(accountIDs, rev, sse.StateRevChanged); err != nil {
		r.logger.Warn("SSE state(app) 广播失败", "frame", "state", "err", err)
	}
}

// newIdentityPrincipal 返回 domain.Identity 适配器（harness 身份补 HarnessID）。
func newIdentityPrincipal(db *store.DB, logger *slog.Logger) func(*http.Request) (domain.Identity, bool) {
	return func(request *http.Request) (domain.Identity, bool) {
		principal, ok := auth.PrincipalFromContext(request.Context())
		if !ok {
			return domain.Identity{}, false
		}
		identity := domain.Identity{
			AccountID: principal.AccountID,
			DeviceID:  principal.DeviceID,
			Role:      string(principal.Role),
		}
		if principal.Role == auth.RoleHarness {
			harnessID, err := store.LookupHarnessID(request.Context(), db, principal.AccountID, principal.DeviceID)
			if err != nil {
				logger.Warn("解析 harness 身份失败（fail closed）", "err", err)
				return domain.Identity{}, false
			}
			identity.HarnessID = harnessID
		}
		return identity, true
	}
}

// newFilesPrincipal 返回 files.FilesPrincipal 适配器。
func newFilesPrincipal(db *store.DB, logger *slog.Logger) func(*http.Request) (api.FilesPrincipal, bool) {
	return func(request *http.Request) (api.FilesPrincipal, bool) {
		principal, ok := auth.PrincipalFromContext(request.Context())
		if !ok {
			return api.FilesPrincipal{}, false
		}
		filesPrincipal := api.FilesPrincipal{
			AccountID: principal.AccountID,
			DeviceID:  principal.DeviceID,
			Role:      string(principal.Role),
		}
		if principal.Role == auth.RoleHarness {
			harnessID, err := store.LookupHarnessID(request.Context(), db, principal.AccountID, principal.DeviceID)
			if err != nil {
				logger.Warn("解析 harness 身份失败（fail closed）", "err", err)
				return api.FilesPrincipal{}, false
			}
			agents, err := store.ListHarnessAgents(request.Context(), db, harnessID)
			if err != nil {
				logger.Warn("读取 harness agent 列表失败（fail closed）", "err", err)
				return api.FilesPrincipal{}, false
			}
			if len(agents) > 0 {
				filesPrincipal.AgentID = agents[0]
			}
		}
		return filesPrincipal, true
	}
}

// newStreamPrincipal 返回 GET /stream 的 StreamPrincipal 适配器。
func newStreamPrincipal(db *store.DB, logger *slog.Logger) func(context.Context) (api.StreamPrincipal, bool) {
	return func(requestContext context.Context) (api.StreamPrincipal, bool) {
		principal, ok := auth.PrincipalFromContext(requestContext)
		if !ok {
			return api.StreamPrincipal{}, false
		}
		streamPrincipal := api.StreamPrincipal{
			AccountID: principal.AccountID,
			DeviceID:  principal.DeviceID,
			Role:      string(principal.Role),
			TokenID:   strconv.FormatInt(principal.TokenID, 10),
		}
		if principal.Role == auth.RoleHarness {
			harnessID, err := store.LookupHarnessID(requestContext, db, principal.AccountID, principal.DeviceID)
			if err != nil {
				logger.Warn("解析 harness 身份失败（fail closed）", "err", err)
				return api.StreamPrincipal{}, false
			}
			agents, err := store.ListHarnessAgents(requestContext, db, harnessID)
			if err != nil {
				logger.Warn("读取 harness agent 列表失败（fail closed）", "err", err)
				return api.StreamPrincipal{}, false
			}
			streamPrincipal.HarnessID = harnessID
			streamPrincipal.Agents = agents
		}
		return streamPrincipal, true
	}
}

// newAuthEventEmitter 把认证事件映射为 Hub 断连/广播（与 cmd/pod-server/emit.go 同口径；
// v0.4 起含 device_request 帧与 account_deleted/account_recovered 断连语义）。
func newAuthEventEmitter(hub *sse.Hub, logger *slog.Logger) auth.EmitFunc {
	return func(event auth.Event) {
		switch event.Kind {
		case auth.EventTokenReplaced, auth.EventTokenRotated:
			reason := sse.ClosedTokenReplaced
			if event.Kind == auth.EventTokenRotated {
				reason = sse.ClosedTokenRotated
			}
			hub.CloseBy(sse.ConnFilter{
				AccountID: event.AccountID,
				DeviceID:  event.DeviceID,
				Role:      sse.Role(event.Role),
			}, reason)
		case auth.EventTokenRevoked:
			hub.CloseBy(sse.ConnFilter{TokenID: strconv.FormatInt(event.TokenID, 10)}, sse.ClosedTokenRevoked)
		case auth.EventLogout:
			hub.CloseBy(sse.ConnFilter{TokenID: strconv.FormatInt(event.TokenID, 10)}, sse.ClosedLogout)
		case auth.EventDeviceRevoked:
			hub.CloseBy(sse.ConnFilter{AccountID: event.AccountID, DeviceID: event.DeviceID}, sse.ClosedDeviceRevoked)
		case auth.EventStateChanged:
			if event.Rev <= 0 {
				return
			}
			if _, err := hub.PublishState([]string{event.AccountID}, event.Rev, sse.StateRevChanged); err != nil {
				logger.Warn("SSE state 广播失败", "frame", "state", "err", err)
			}
		case auth.EventAccountDeleted:
			hub.CloseBy(sse.ConnFilter{AccountID: event.AccountID}, sse.ClosedAccountDeleted)
		case auth.EventAccountRecovered:
			hub.CloseBy(sse.ConnFilter{AccountID: event.AccountID}, sse.ClosedAccountRecovered)
		case auth.EventDeviceRequestCreated, auth.EventDeviceRequestResolved:
			if event.DeviceRequest == nil {
				logger.Warn("device_request 事件缺少负载，忽略", "kind", string(event.Kind))
				return
			}
			eventName := "created"
			if event.Kind == auth.EventDeviceRequestResolved {
				eventName = "resolved"
			}
			payload := event.DeviceRequest
			frame, err := sse.NewDeviceRequestFrame(eventName, payload.RequestID, string(payload.State),
				payload.DeviceID, payload.NewDevicePubkey, payload.Fingerprint,
				payload.Roles, payload.ExpiresAt, 0)
			if err != nil {
				logger.Warn("device_request SSE 帧构造失败", "err", err)
				return
			}
			if _, err := hub.PublishDeviceRequest([]string{event.AccountID}, frame); err != nil {
				logger.Warn("device_request SSE 广播失败", "err", err)
			}
		default:
			logger.Warn("未知认证事件，忽略", "kind", string(event.Kind))
		}
	}
}

// newDomainEmitter 把领域事件映射为 SSE 广播（与 cmd/pod-server/emit.go 同口径）。
func newDomainEmitter(hub *sse.Hub, logger *slog.Logger) domain.EventHandler {
	return func(event domain.Event) {
		switch event.Kind {
		case domain.EventMessageCommitted:
			publishDomainMessage(hub, logger, event)
		case domain.EventReadReceipt:
			if event.Read == nil {
				return
			}
			_, err := hub.PublishRead(sse.ReadRouting{
				AccountID:      event.Read.AccountID,
				ConversationID: event.ConversationID,
				ReadSeq:        event.Read.ReadSeq,
				DeviceID:       event.Read.DeviceID,
				At:             event.Read.At,
			})
			logPublishError(logger, "read", err)
		case domain.EventTyping:
			if event.Typing == nil {
				return
			}
			_, err := hub.PublishTyping(sse.TypingRouting{
				ConversationID:  event.ConversationID,
				Member:          sse.MemberRef{Kind: event.Typing.Member.Kind, ID: event.Typing.Member.ID},
				State:           sse.TypingState(event.Typing.State),
				ExpiresAt:       event.Typing.ExpiresAt,
				AccountIDs:      event.Targets.AccountIDs,
				ExcludeDeviceID: event.Targets.OriginDeviceID,
			})
			logPublishError(logger, "typing", err)
		case domain.EventStateChanged:
			_, err := hub.PublishState(event.Targets.AccountIDs, event.Rev, sse.StateRevChanged)
			logPublishError(logger, "state", err)
		}
	}
}

// publishDomainMessage 把已提交消息序列化为 message 帧并广播。
func publishDomainMessage(hub *sse.Hub, logger *slog.Logger, event domain.Event) {
	if event.Message == nil {
		return
	}
	payload, err := json.Marshal(event.Message)
	if err != nil {
		logger.Error("序列化消息帧失败", "err", err)
		return
	}
	agentIDs := make([]string, 0, len(event.Targets.Agents))
	for _, binding := range event.Targets.Agents {
		if binding.AgentID != "" {
			agentIDs = append(agentIDs, binding.AgentID)
		}
	}
	senderID := ""
	if event.Message.Sender.ID != nil {
		senderID = *event.Message.Sender.ID
	}
	_, publishErr := hub.PublishMessage(sse.MessageRouting{
		ConversationID:   event.ConversationID,
		Seq:              event.Message.Seq,
		Sender:           sse.SenderRef{Kind: event.Message.Sender.Kind, ID: senderID},
		AccountIDs:       event.Targets.AccountIDs,
		AgentIDs:         agentIDs,
		ExcludeDeviceID:  event.Targets.OriginDeviceID,
		ExcludeHarnessID: event.Targets.SenderHarnessID,
	}, payload)
	logPublishError(logger, "message", publishErr)
}

// logPublishError 只对真实错误记日志（无目标连接不是错误）。
func logPublishError(logger *slog.Logger, kind string, err error) {
	if err != nil {
		logger.Warn("SSE 广播失败", "frame", kind, "err", err)
	}
}

// replaySource 实现 sse.ReplaySource（与 cmd/pod-server/replay.go 同口径）。
type replaySource struct {
	repo   *store.Repo
	logger *slog.Logger
}

// newReplaySource 构造补发数据源。
func newReplaySource(repo *store.Repo, logger *slog.Logger) sse.ReplaySource {
	return &replaySource{repo: repo, logger: logger}
}

// Replay 实现 sse.ReplaySource。
func (r *replaySource) Replay(ctx context.Context, request sse.ReplayRequest) ([]sse.ReplayMessage, error) {
	conversation, err := r.repo.GetConversation(ctx, request.ConversationID, request.AccountID, request.DeviceID)
	if err != nil {
		if errorsIsNotFound(err) {
			return nil, sse.ErrReplayIgnored
		}
		return nil, err
	}
	visible, err := r.visible(ctx, request)
	if err != nil {
		return nil, err
	}
	if !visible {
		return nil, sse.ErrReplayIgnored
	}
	limit := request.Limit
	if limit <= 0 || limit > sse.ReplayMax {
		limit = sse.ReplayMax
	}
	after := request.AfterSeq
	if window := conversation.LastSeq - int64(limit); window > after {
		after = window
	}
	page, err := r.repo.ListMessages(ctx, request.ConversationID, nil, &after, limit)
	if err != nil {
		if errorsIsNotFound(err) {
			return nil, sse.ErrReplayIgnored
		}
		return nil, err
	}
	messages := make([]sse.ReplayMessage, 0, len(page.Messages))
	for _, message := range page.Messages {
		if message.Seq <= request.AfterSeq {
			continue
		}
		payload, marshalErr := json.Marshal(message)
		if marshalErr != nil {
			return nil, marshalErr
		}
		senderID := ""
		if message.Sender.ID != nil {
			senderID = *message.Sender.ID
		}
		messages = append(messages, sse.ReplayMessage{
			ConversationID: message.ConversationID,
			Seq:            message.Seq,
			SenderKind:     message.Sender.Kind,
			SenderID:       senderID,
			Payload:        payload,
		})
	}
	return messages, nil
}

// visible 判断连接身份是否可见该会话。
func (r *replaySource) visible(ctx context.Context, request sse.ReplayRequest) (bool, error) {
	_ = ctx
	conversation, err := r.repo.GetConversation(context.Background(), request.ConversationID, request.AccountID, request.DeviceID)
	if err != nil {
		return false, nil
	}
	if request.Role != sse.RoleHarness {
		for _, member := range conversation.Members {
			if member.Kind == domain.KindAccount && member.ID == request.AccountID {
				return true, nil
			}
		}
		return false, nil
	}
	bindings, err := r.repo.ListAgentBindings(context.Background(), request.ConversationID)
	if err != nil {
		return false, err
	}
	for _, binding := range bindings {
		if binding.HarnessID == request.HarnessID {
			return true, nil
		}
	}
	return false, nil
}
