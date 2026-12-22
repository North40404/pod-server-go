// Command pod-server 是 Pod App 服务端的唯一入口：
// 解析 flag → 加载配置 → 初始化版本信息与结构化日志 → 打开存储并迁移 → 装配各业务域与 SSE Hub
// → 注册 HTTP 路由 → 信号驱动的优雅退出。
//
// 关键设计（S1 §3.6/§3.7/§5.2）：
//   - 装配只发生在 main：config / buildinfo / store / auth / domain / sse / files / drive / api
//     在这里串联，包之间不共享可变全局；
//   - 唯一允许 os.Exit 的位置；退出码 0 正常、1 启动/运行错误、2 用法错误；
//   - 不设全局 WriteTimeout（会误杀 SSE）；ReadHeaderTimeout / IdleTimeout 在此设置；
//   - 优雅退出顺序：停止接收新请求 → Hub 推 closed{server_shutdown} → http.Server.Shutdown →
//     清理 HTTP 层 → 停止后台清扫 → 关闭 auth 后台任务 → 关闭 SQLite（WAL checkpoint）；
//   - 后台任务：files.Sweep 每 10 min 一次（启动时先扫一次）。
//
// 运行示例：pod-server -config .\config.local.json -data-dir .\data -port 8800
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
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

// 进程退出码（S1 §3.7）：0 正常、1 启动/运行错误、2 用法错误。
const (
	exitOK    = 0
	exitError = 1
	exitUsage = 2
)

// HTTP 超时（S1 §3.2）：不设全局 WriteTimeout（SSE 需要长写，由连接级写超时管理）。
const (
	readHeaderTimeout = 10 * time.Second
	idleTimeout       = 120 * time.Second
)

func main() {
	os.Exit(run())
}

// run 是真正的入口逻辑；返回退出码，便于 defer 与测试化（不在 main 里直接 os.Exit）。
func run() int {
	flags := flag.NewFlagSet("pod-server", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	var (
		configPath = flags.String("config", "", "配置文件路径（JSON，等价旧 relay.json）；留空表示只用默认值 + 环境变量")
		dataDir    = flags.String("data-dir", "", "数据目录（覆盖配置文件；相对路径按当前工作目录解析）")
		port       = flags.Int("port", 0, "HTTP 监听端口（覆盖配置文件；0 表示不覆盖）")
	)
	flags.Usage = func() {
		fmt.Fprintf(flags.Output(), "用法: pod-server [flags]\n")
		fmt.Fprintf(flags.Output(), "版本: %s\n\nflags:\n", buildinfo.String())
		flags.PrintDefaults()
	}
	if err := flags.Parse(os.Args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	if flags.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "pod-server: 不支持的参数: %s\n", strings.Join(flags.Args(), " "))
		flags.Usage()
		return exitUsage
	}

	cfg, report, err := config.Load(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "pod-server: %v\n", err)
		return exitError
	}
	if err := cfg.ApplyOverrides(config.Overrides{DataDir: *dataDir, Port: *port}); err != nil {
		fmt.Fprintf(os.Stderr, "pod-server: %v\n", err)
		flags.Usage()
		return exitUsage
	}

	logger := newLogger(cfg.Log)
	for _, key := range report.UnknownKeys {
		logger.Warn("配置文件中存在未知键（已忽略，向前兼容）", "key", key)
	}
	if len(report.EnvOverrides) > 0 {
		logger.Info("已应用环境变量覆盖", "keys", report.EnvOverrides)
	}
	logger.Info("pod-server 启动",
		"version", buildinfo.Version,
		"commit", buildinfo.Commit,
		"build_date", buildinfo.BuildDate,
		"go", runtime.Version(),
		"pid", os.Getpid(),
	)
	logger.Info("生效配置", "config", cfg.Redacted())

	if err := ensureDataDir(cfg.DataDir); err != nil {
		logger.Error("数据目录不可用", "data_dir", cfg.DataDir, "err", err)
		return exitError
	}

	startupCtx := context.Background()

	// ① 持久层：打开 SQLite → 迁移（前向-only）→ PRAGMA optimize。
	db, err := store.Open(cfg.DataDir, debugStoreOptions(logger))
	if err != nil {
		logger.Error("打开数据库失败", "data_dir", cfg.DataDir, "err", err)
		return exitError
	}
	defer closeDB(logger, db)
	if err := db.Setup(startupCtx); err != nil {
		logger.Error("数据库迁移失败", "err", err)
		return exitError
	}
	if err := db.Optimize(startupCtx); err != nil {
		logger.Warn("数据库 PRAGMA optimize 失败（不影响启动）", "err", err)
	}
	// ①-2 SQLite 版本核对（r-storage 1.0.0 建议）：只查询、记日志，低版本 WARN 不阻断启动；
	// 不擅自升级依赖（升级需联网并重新做全量验证）。版本同时注入 /metrics 与 /readyz 的 db detail。
	sqliteVersion, sqliteVersionOK := checkSQLiteVersion(startupCtx, db, logger)
	logger.Info("SQLite 就绪",
		"path", db.Path(),
		"schema_version", store.SchemaVersion,
		"sqlite_version", sqliteVersion,
		"sqlite_min_recommended", store.MinSQLiteVersion,
		"sqlite_version_ok", sqliteVersionOK,
	)

	// ② SSE Hub（进程内连接管理；关闭由 main 在优雅退出时触发）。
	hubConfig := sse.Config{Logger: logger}
	if sseDebugEnabled() {
		// 默认关闭的尾延迟分段埋点（POD_DEBUG_SSE=1 才开启）。
		hubConfig.Debug = &sse.DebugOptions{Logger: logger}
		logger.Warn("SSE 分段埋点已启用（仅排障用，生产默认关闭）")
	}
	hub := sse.New(hubConfig)
	defer hub.CloseAll(sse.ClosedServerShutdown, sse.DefaultShutdownBudget)
	// 默认关闭的调试入口：POD_DEBUG_PPROF=1 才在独立 loopback 端口注册 /debug/pprof/*。
	stopDebugServer := startDebugServer(hub, logger, db)
	defer stopDebugServer()

	// ③ 认证域：store 适配器 + Argon2id + 首启一次性邀请码 + SSE 断连事件。
	authService, err := auth.NewService(auth.ServiceOptions{
		Repo:           auth.NewRepository(db, store.AuthExtras{}),
		Config:         auth.ConfigFrom(cfg),
		Logger:         logger,
		Passwords:      auth.NewArgon2idHasher(0, 0, 0, 0, 0),
		Emit:           newAuthEventEmitter(hub, logger),
		AccountAdmin:   auth.NewAccountAdmin(db),
		DeviceRequests: auth.NewDeviceRequestAdmin(db),
	})
	if err != nil {
		logger.Error("构造认证服务失败", "err", err)
		return exitError
	}
	defer func() {
		if err := authService.Close(); err != nil {
			logger.Warn("关闭认证服务失败", "err", err)
		}
	}()
	applyFirstInviteCode(startupCtx, db, authService, cfg, logger)

	// ④ 领域层：会话/消息（事件回调接 SSE Hub）。
	domainRepo := store.NewRepo(db)
	emitter := newDomainEmitter(hub, logger)
	conversationService := domain.NewConversationService(domainRepo, domainRepo,
		domain.WithConversationEvents(emitter))
	messageService := domain.NewMessageService(domainRepo, domainRepo, domainRepo, domainRepo,
		domain.WithMessageEvents(emitter))
	groupService := domain.NewGroupService(domainRepo,
		domain.WithGroupEvents(emitter),
		domain.WithGroupHardMaxMembers(cfg.GroupMaxMembers))

	// ⑤ 文件域：聊天附件 + 网盘（网盘 import 的源 = 聊天附件服务）。
	filesService, err := files.NewService(files.Config{DataDir: cfg.DataDir,
		FileMaxBytes: cfg.Limits.FileMaxBytes,
		QuotaBytes:   cfg.Limits.AttachmentQuotaBytes,
		PendingTTL:   time.Duration(cfg.Limits.AttachmentPendingTTLMs) * time.Millisecond,
		Logger:       logger,
	}, store.NewFilesRepo(db))
	if err != nil {
		logger.Error("构造聊天附件服务失败", "err", err)
		return exitError
	}
	driveService, err := drive.NewService(drive.Config{
		DataDir:          cfg.DataDir,
		FileMaxBytes:     cfg.Limits.DriveFileMaxBytes,
		QuotaBytes:       cfg.Limits.DriveQuotaBytes,
		DefaultListLimit: cfg.Limits.DriveListLimit.Default,
		MaxListLimit:     cfg.Limits.DriveListLimit.Max,
		Logger:           logger,
	}, store.NewDriveRepo(db), api.NewChatAttachmentSource(filesService))
	if err != nil {
		logger.Error("构造网盘服务失败", "err", err)
		return exitError
	}

	// ⑥ P5 接入域：harness/agent/attach + /sync 结构文档（SSE 通知经 newAccessRuntime 接入 Hub）。
	accessService, err := access.New(access.Options{
		DB:      db,
		Runtime: newAccessRuntime(hub, logger),
		Logger:  logger,
	})
	if err != nil {
		logger.Error("构造接入域服务失败", "err", err)
		return exitError
	}

	retentionMetrics := newRetentionStats(cfg.Retention.Mode)

	// ⑦ HTTP 层：路由/中间件/信封 + 全部业务 handler（身份适配在 principal.go）。
	handler, err := api.New(api.Options{
		Config:    cfg,
		Build:     buildinfo.Current(),
		Logger:    logger,
		Readiness: newReadiness(cfg, db, hub, sqliteVersion, sqliteVersionOK),
		Metrics:   newServerMetrics(db, hub, sqliteVersion, sqliteVersionOK, retentionMetrics),
		Deps: api.Deps{
			Auth: api.AuthDeps{
				Service: authService,
				Config:  cfg,
				Logger:  logger,
				// 注销提交后清理附件/网盘 blob（S5 §4.3；失败留待对账，不影响注销结果）。
				PurgeAccount: func(purgeCtx context.Context, accountID string) error {
					_, filesErr := filesService.PurgeAccount(purgeCtx, accountID)
					_, driveErr := driveService.PurgeAccount(purgeCtx, accountID)
					return errors.Join(filesErr, driveErr)
				},
			},
			Conv: api.ConvDeps{
				Conversations: conversationService,
				Messages:      messageService,
				Principal:     newIdentityPrincipal(db, logger),
			},
			Groups: api.GroupDeps{
				Service:   groupService,
				Principal: newIdentityPrincipal(db, logger),
			},
			Files: api.FilesDeps{
				Files:  filesService,
				Drive:  driveService,
				Config: cfg,
				Logger: logger,
				// 进程级共享上传限流器（30/min/账号 + 并发2）；attachments/drive 两个上传路由共用这一实例。
				UploadLimiter: api.NewUploadLimiter(),
				Principal:     newFilesPrincipal(db, logger),
			},
			Stream: api.StreamDeps{
				Hub:       hub,
				Replay:    newReplaySource(domainRepo, logger),
				Rev:       func(ctx context.Context) (int64, error) { return store.GetRev(ctx, db) },
				Principal: newStreamPrincipal(db, logger),
				HarnessAgents: func(ctx context.Context, harnessID string) ([]string, error) {
					return store.ListHarnessAgents(ctx, db, harnessID)
				},
				Logger: logger,
			},
			Access: api.AccessDeps{Service: accessService},
		},
	})
	if err != nil {
		logger.Error("初始化 HTTP 层失败", "err", err)
		return exitError
	}

	// ⑦ 后台清扫：聊天附件 pending TTL / 中断上传（每 10 min，启动先扫一次）。
	gcCtx, stopGC := context.WithCancel(context.Background())
	defer stopGC()
	go runFilesSweepLoop(gcCtx, filesService, logger)

	var retWorker *retentionWorker
	if cfg.Retention.Mode == config.RetentionModeCleanup {
		retWorker = newRetentionWorker(domainRepo, filesService, cfg.Retention, logger, retentionMetrics)
		logger.Info("消息保留清理已启用",
			"mode", cfg.Retention.Mode,
			"max_messages_per_conversation", cfg.Retention.MaxMessagesPerConversation,
			"max_age_days", cfg.Retention.MaxAgeDays,
			"sweep_interval_minutes", cfg.Retention.SweepIntervalMinutes,
			"batch_size", cfg.Retention.BatchSize)
	} else {
		logger.Info("消息保留清理已关闭", "mode", cfg.Retention.Mode)
	}

	httpServer := &http.Server{
		Addr:              cfg.Server.Listen,
		Handler:           handler.Handler(),
		ReadHeaderTimeout: readHeaderTimeout,
		IdleTimeout:       idleTimeout,
		// 不设 WriteTimeout：SSE 长连接由连接级写超时管理（S1 §3.2）。
	}

	// 优雅退出：SIGINT（Windows Ctrl+C 同路径）与 SIGTERM（Linux/systemd）。
	shutdownSignal, stopSignal := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignal()

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- httpServer.ListenAndServe()
	}()
	logger.Info("HTTP 服务开始监听",
		"addr", cfg.Server.Listen,
		"protocol", api.ProtocolVersion,
		"registration_mode", cfg.Registration.Mode,
	)
	if retWorker != nil {
		go runRetentionLoop(gcCtx, retWorker, time.Duration(cfg.Retention.SweepIntervalMinutes)*time.Minute, logger)
	}

	select {
	case <-shutdownSignal.Done():
		logger.Info("收到退出信号，开始优雅退出", "timeout_sec", cfg.Server.ShutdownTimeoutSec)
	case err := <-serveErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("HTTP 服务异常退出", "err", err)
			return exitError
		}
		logger.Info("HTTP 监听已关闭")
	}

	// 优雅退出顺序：先关 SSE 连接（推 closed{server_shutdown}），再 Shutdown 等 handler 退出。
	hub.CloseAll(sse.ClosedServerShutdown, sse.DefaultShutdownBudget)
	shutdownTimeout := time.Duration(cfg.Server.ShutdownTimeoutSec) * time.Second
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Error("优雅退出超时，强制关闭", "err", err)
		_ = httpServer.Close()
		return exitError
	}
	if err := handler.Close(shutdownCtx); err != nil {
		logger.Warn("HTTP 层清理失败", "err", err)
	}
	stopGC()
	logger.Info("pod-server 已退出")
	return exitOK
}

// applyFirstInviteCode 处理「mode=code 且未配置邀请码」的首启一次性邀请码（auth/INTEGRATION.md §6）：
// 空库时生成并打印，首个账号注册成功后自动失效；非空库不生成（避免重启后打印无意义邀请码）。
func applyFirstInviteCode(ctx context.Context, db *store.DB, service *auth.Service, cfg config.Config, logger *slog.Logger) {
	if cfg.Registration.Mode != config.ModeCode || cfg.Registration.InviteCode != "" {
		return
	}
	count, err := store.CountAccounts(ctx, db)
	if err != nil {
		logger.Warn("读取账号数失败，跳过首启邀请码", "err", err)
		return
	}
	if count > 0 {
		return
	}
	code, err := newInviteCode()
	if err != nil {
		logger.Warn("生成首启邀请码失败", "err", err)
		return
	}
	service.SetFirstInviteCode(code)
	logger.Info("首次启动：已生成一次性邀请码（首个账号注册成功后失效）", "invite_code", code)
}

// newInviteCode 生成 16 位十六进制一次性邀请码（crypto/rand，不参与持久化凭证）。
func newInviteCode() (string, error) {
	var buffer [8]byte
	if _, err := rand.Read(buffer[:]); err != nil {
		return "", fmt.Errorf("生成邀请码失败: %w", err)
	}
	return hex.EncodeToString(buffer[:]), nil
}

// newLogger 按配置构造 slog：生产 JSON（journald 采集）、开发 text；级别 info 默认。
// slog 由 main 构造后注入各包，包内不取全局 logger（S1 §3.5）。
func newLogger(logConfig config.Log) *slog.Logger {
	level := slog.LevelInfo
	switch logConfig.Level {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	}
	options := &slog.HandlerOptions{Level: level}
	var handler slog.Handler
	if logConfig.Format == "text" {
		handler = slog.NewTextHandler(os.Stderr, options)
	} else {
		handler = slog.NewJSONHandler(os.Stderr, options)
	}
	return slog.New(handler)
}

// closeDB 关闭 SQLite（WAL checkpoint），失败只告警（进程即将退出）。
func closeDB(logger *slog.Logger, db *store.DB) {
	if err := db.Close(); err != nil {
		logger.Warn("关闭数据库失败", "err", err)
	}
}

// ensureDataDir 确保数据目录存在且可写（S1 §3.6：启动时检查，失败即早退出）。
func ensureDataDir(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("创建数据目录失败: %w", err)
	}
	probe, err := os.CreateTemp(dir, ".pod-server-write-probe-*")
	if err != nil {
		return fmt.Errorf("数据目录不可写: %w", err)
	}
	probePath := probe.Name()
	if err := probe.Close(); err != nil {
		return fmt.Errorf("数据目录写入探测失败: %w", err)
	}
	if err := os.Remove(probePath); err != nil {
		return fmt.Errorf("数据目录写入探测清理失败: %w", err)
	}
	return nil
}
