// Package config 负责 pod-server 的配置：内置默认值 → JSON 配置文件 → 环境变量 → 命令行 flag
// （优先级自低到高，S1 §3.6）。
//
// 配置文件沿用旧中继 relay.json 的运维习惯（一份 JSON，含数据目录、adminKey、注册门禁等），
// 键名采用 server/05 §3.4 的建议值；配置结构在启动后只读，由 main 注入其它包，
// 任何其它包不得自行读取文件或环境变量（S1 §3.6 访问方式）。
//
// 敏感项（adminKey、registration.inviteCode）不得写入日志；启动日志请使用 Config.Redacted。
// 未知键只告警不失败（向前兼容，S1 §3.6），报告见 LoadReport.UnknownKeys。
package config

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// 内置默认值（对齐 protocol-v4-草案 §9.4 与 server/05 §3.4；旧 relay.json 的 port=8800 仅作参考）。
const (
	DefaultServerName           = "Pod Relay"
	DefaultListen               = "127.0.0.1:8800"
	DefaultDataDir              = "data"
	DefaultShutdownTimeoutSec   = 15
	DefaultRegistrationMode     = ModeCode
	DefaultMaxAccounts          = 1 // R1 = 1（S4 §3.1）；0 表示不限制
	DefaultMaxDevicesPerAccount = 10
	DefaultNonceTTLMs           = 120000 // 挑战 nonce TTL 120s（S4 §3.2）
	DefaultLogLevel             = "info"
	DefaultLogFormat            = "json"
)

// limits 默认值（草案 §9.4 / server/05 §3.4，单位字节/毫秒）。
const (
	DefaultFileMaxBytes             int64 = 100 << 20 // 104857600
	DefaultAttachmentQuotaBytes     int64 = 1 << 30   // 1073741824
	DefaultAttachmentPendingTTLMs   int64 = 60 * 60 * 1000
	DefaultDriveFileMaxBytes        int64 = 100 << 20
	DefaultDriveQuotaBytes          int64 = 1 << 30
	DefaultMaxAttachmentsPerMessage       = 10
	DefaultDriveListLimit                 = 50
	DefaultDriveListLimitMax              = 200
)

// 消息保留清理默认值（服务端 retention 提案：cleanup 为新默认，full 为显式 opt-out）。
const (
	RetentionModeCleanup = "cleanup"
	RetentionModeFull    = "full"

	DefaultRetentionMode                       = RetentionModeCleanup
	DefaultRetentionMaxMessagesPerConversation = 1000
	DefaultRetentionMaxAgeDays                 = 30
	DefaultRetentionSweepIntervalMinutes       = 60
	DefaultRetentionBatchSize                  = 500
	// RetentionMaxBatchSize 是单次事务删除消息行的硬上限（S2 §7.1.5）。
	RetentionMaxBatchSize = 500

	// DefaultGroupHardMaxMembers 是群聊一期服务端可配置的成员硬上限（account+agent 合计）。
	// 群自身 maxMembers 一期固定 50；实际加入上限 = min(50, 硬上限)。
	DefaultGroupHardMaxMembers = 200
)

// 磁盘水位默认值（server/05 §3.4；blockRatio=1.0 表示仅告警、不拒绝上传）。
const (
	DefaultDiskWarnRatio     = 0.80
	DefaultDiskBlockRatio    = 0.90
	DefaultDiskCriticalRatio = 0.95
)

// 注册门禁取值（S4 §3.1：open | code | closed，默认 code）。
const (
	ModeOpen   = "open"
	ModeCode   = "code"
	ModeClosed = "closed"
)

// Config 是进程启动后只读的生效配置。
// 字段的 json 标签同时用于配置文件解析与启动日志输出（Redacted），改动需同步 server/05 §3.4 键表。
type Config struct {
	// ServerName 是 /info.name 与首页展示名。
	ServerName string `json:"serverName"`
	// Server 是 HTTP 监听与退出相关配置。
	Server ServerConfig `json:"server"`
	// DataDir 是数据目录（SQLite、附件、网盘）；相对路径按配置文件所在目录解析，无配置文件时按工作目录。
	DataDir string `json:"dataDir"`
	// AdminKey 是管理面密钥；留空表示 admin 面关闭（admin 面实现归 Batch 2）。
	AdminKey string `json:"adminKey"`
	// TrustProxy 为 true 时才采纳 X-Forwarded-For（S1 §4.1：默认关闭，防伪造 IP 绕过限流）。
	TrustProxy bool `json:"trustProxy"`
	// Registration 是注册门禁配置。
	Registration Registration `json:"registration"`
	// Auth 是认证相关配置。
	Auth Auth `json:"auth"`
	// Limits 是文件域上限，直接下发到 /info.limits（字段名与协议 §9.4 一致）。
	Limits Limits `json:"limits"`
	// Disk 是磁盘水位阈值，供 /readyz 的 disk 检查使用（Batch 2）。
	Disk Disk `json:"disk"`
	// Retention 是消息保留清理策略（服务端权威；默认 cleanup，full 显式 opt-out）。
	Retention Retention `json:"retention"`
	// GroupMaxMembers 是群聊服务端硬上限（account+agent 合计，默认 200；一期群本身上限固定 50）。
	// 只能服务端配置，不是群主可调；不改既有 /info.limits 协议形状。
	GroupMaxMembers int `json:"groupMaxMembers"`
	// Log 是日志配置。
	Log Log `json:"log"`
}

// ServerConfig 是 HTTP 监听与退出配置。
type ServerConfig struct {
	// Listen 是监听地址 host:port，默认 127.0.0.1:8800（公网 TLS 由 Caddy 反代终止，S1 §4.1）。
	Listen string `json:"listen"`
	// ShutdownTimeoutSec 是优雅退出等待上限（秒），默认 15。
	ShutdownTimeoutSec int `json:"shutdownTimeoutSec"`
	// CORSOrigins 是允许的浏览器来源；默认 ["*"]，本地调试/桌面壳可用，生产可收紧为具体来源。
	CORSOrigins []string `json:"corsOrigins"`
}

// Registration 是注册门禁配置（S4 §3.1）。
type Registration struct {
	// Mode 取值 open | code | closed，默认 code。
	Mode string `json:"mode"`
	// MaxAccounts 是账号数上限，0 表示不限制；R1 默认 1。
	MaxAccounts int `json:"maxAccounts"`
	// InviteCode 是 mode=code 的邀请码；留空表示未配置（首启一次性邀请码归 Batch 2 注册流程）。
	InviteCode string `json:"inviteCode"`
}

// Auth 是认证相关配置。
type Auth struct {
	// MaxDevicesPerAccount 是每账号设备上限，默认 10（S4 §3.3）。
	MaxDevicesPerAccount int `json:"maxDevicesPerAccount"`
	// NonceTTLMs 是挑战 nonce TTL（毫秒），默认 120000（S4 §3.2）。
	NonceTTLMs int64 `json:"nonceTtlMs"`
	// 以下限流覆盖仅用于测试/私有部署（0 = 使用 auth 默认阈值；账号系统 v0.3 §3.6）。
	// ChallengeIPPerMin 是 /auth/challenge 的 IP 维度（次/分钟）。
	ChallengeIPPerMin int `json:"challengeIpPerMin,omitempty"`
	// LoginIPPerMin 是 /auth/login 的 IP 维度（次/分钟）。
	LoginIPPerMin int `json:"loginIpPerMin,omitempty"`
	// LoginAccountPerWindow 是 /auth/login 的账号维度（次/15 分钟窗口）。
	LoginAccountPerWindow int `json:"loginAccountPerWindow,omitempty"`
	// RecoverIPPerHour 是 /auth/recover 的 IP 维度（次/小时）。
	RecoverIPPerHour int `json:"recoverIpPerHour,omitempty"`
	// RecoverGlobalPerHour 是 /auth/recover 的全站维度（次/小时）。
	RecoverGlobalPerHour int `json:"recoverGlobalPerHour,omitempty"`
	// DeviceRequestCreateIPPerMin 是 POST /auth/device-requests 的 IP 分钟桶（默认 10）。
	DeviceRequestCreateIPPerMin int `json:"deviceRequestCreateIpPerMin,omitempty"`
	// DeviceRequestCreateIPPerHour 是 POST /auth/device-requests 的 IP 小时桶（默认 30）。
	DeviceRequestCreateIPPerHour int `json:"deviceRequestCreateIpPerHour,omitempty"`
	// DeviceRequestCreateGlobalPerHour 是 POST /auth/device-requests 的全站桶（默认 300）。
	DeviceRequestCreateGlobalPerHour int `json:"deviceRequestCreateGlobalPerHour,omitempty"`
	// DeviceRequestCreateHarnessIPPerHour 是纯 harness 创建的 IP 桶（默认 3）。
	DeviceRequestCreateHarnessIPPerHour int `json:"deviceRequestCreateHarnessIpPerHour,omitempty"`
	// DeviceRequestPollPerMin 是每 request 的新设备 pending 轮询额度（默认 60）。
	DeviceRequestPollPerMin int `json:"deviceRequestPollPerMin,omitempty"`
	// DeviceRequestTrustedPerMin 是已认证 app 设备的 pending 列表/批准/拒绝共享额度（默认 60）。
	DeviceRequestTrustedPerMin int `json:"deviceRequestTrustedPerMin,omitempty"`
	// DeviceRequestAccountFailurePerHour 是错误密码的账号维度计数阈值（默认 20；只统计/告警，不拒绝）。
	DeviceRequestAccountFailurePerHour int `json:"deviceRequestAccountFailurePerHour,omitempty"`
}

// Limits 是文件域上限，字段名与 /info.limits 契约一致（草案 §9.4 / §10.1）。
type Limits struct {
	// FileMaxBytes 是聊天附件单文件上限，默认 100 MiB。
	FileMaxBytes int64 `json:"fileMaxBytes"`
	// AttachmentQuotaBytes 是账号聊天附件配额，默认 1 GiB。
	AttachmentQuotaBytes int64 `json:"attachmentQuotaBytes"`
	// AttachmentPendingTTLMs 是 pending 附件 TTL，默认 3600000 ms。
	AttachmentPendingTTLMs int64 `json:"attachmentPendingTtlMs"`
	// DriveFileMaxBytes 是网盘单文件上限，默认 100 MiB。
	DriveFileMaxBytes int64 `json:"driveFileMaxBytes"`
	// DriveQuotaBytes 是账号网盘配额，默认 1 GiB。
	DriveQuotaBytes int64 `json:"driveQuotaBytes"`
	// MaxAttachmentsPerMessage 是单条消息附件数上限，默认 10。
	MaxAttachmentsPerMessage int `json:"maxAttachmentsPerMessage"`
	// DriveListLimit 是网盘列表分页默认/上限，默认 50/200。
	DriveListLimit DriveListLimit `json:"driveListLimit"`
}

// DriveListLimit 是网盘列表分页默认值与上限。
type DriveListLimit struct {
	// Default 是默认条数，默认 50。
	Default int `json:"default"`
	// Max 是上限，默认 200。
	Max int `json:"max"`
}

// Retention 是服务端消息保留清理策略。mode=cleanup 时由后台 worker 按两阈值删最旧连续前缀；
// mode=full 表示显式 opt-out（永不按阈值删消息）。阈值 0 表示该维度不限。
type Retention struct {
	// Mode 取值 cleanup | full，默认 cleanup。
	Mode string `json:"mode"`
	// MaxMessagesPerConversation 是每会话最多保留的消息条数，默认 1000；0=不限。
	MaxMessagesPerConversation int `json:"maxMessagesPerConversation"`
	// MaxAgeDays 是按消息 at 超过 N 天清理的阈值，默认 30；0=不限。
	MaxAgeDays int `json:"maxAgeDays"`
	// SweepIntervalMinutes 是后台扫描间隔（分钟），默认 60。
	SweepIntervalMinutes int `json:"sweepIntervalMinutes"`
	// BatchSize 是单事务最多删除的消息行数，默认 500，硬上限 500。
	BatchSize int `json:"batchSize"`
}

// Disk 是磁盘水位阈值（比例 0-1；供 /readyz 的 disk 检查使用）。
type Disk struct {
	// WarnRatio 是告警水位，默认 0.80。
	WarnRatio float64 `json:"warnRatio"`
	// BlockRatio 是拒绝上传水位，默认 0.90；1.0 表示只告警不拒绝。
	BlockRatio float64 `json:"blockRatio"`
	// CriticalRatio 是严重水位，默认 0.95。
	CriticalRatio float64 `json:"criticalRatio"`
}

// Log 是日志配置（S1 §3.5：生产 JSON 输出给 journald，开发可用 text）。
type Log struct {
	// Level 取值 debug | info | warn | error，默认 info。
	Level string `json:"level"`
	// Format 取值 json | text，默认 json。
	Format string `json:"format"`
}

// LoadReport 记录加载过程中不影响启动、但应写入启动日志的信息（S1 §3.6）。
type LoadReport struct {
	// UnknownKeys 是配置文件中未识别的键路径（已忽略，向前兼容）。
	UnknownKeys []string
	// EnvOverrides 是实际生效的 POD_SERVER_* 环境变量名（敏感项只记键名、不记值）。
	EnvOverrides []string
}

// Default 返回全部内置默认值（不读取文件与环境变量）。
func Default() Config {
	return Config{
		ServerName: DefaultServerName,
		Server: ServerConfig{
			Listen:             DefaultListen,
			ShutdownTimeoutSec: DefaultShutdownTimeoutSec,
			CORSOrigins:        []string{"*"},
		},
		DataDir:    DefaultDataDir,
		AdminKey:   "",
		TrustProxy: false,
		Registration: Registration{
			Mode:        DefaultRegistrationMode,
			MaxAccounts: DefaultMaxAccounts,
			InviteCode:  "",
		},
		Auth: Auth{
			MaxDevicesPerAccount: DefaultMaxDevicesPerAccount,
			NonceTTLMs:           DefaultNonceTTLMs,
		},
		Limits: Limits{
			FileMaxBytes:             DefaultFileMaxBytes,
			AttachmentQuotaBytes:     DefaultAttachmentQuotaBytes,
			AttachmentPendingTTLMs:   DefaultAttachmentPendingTTLMs,
			DriveFileMaxBytes:        DefaultDriveFileMaxBytes,
			DriveQuotaBytes:          DefaultDriveQuotaBytes,
			MaxAttachmentsPerMessage: DefaultMaxAttachmentsPerMessage,
			DriveListLimit: DriveListLimit{
				Default: DefaultDriveListLimit,
				Max:     DefaultDriveListLimitMax,
			},
		},
		Disk: Disk{
			WarnRatio:     DefaultDiskWarnRatio,
			BlockRatio:    DefaultDiskBlockRatio,
			CriticalRatio: DefaultDiskCriticalRatio,
		},
		Retention: Retention{
			Mode:                       DefaultRetentionMode,
			MaxMessagesPerConversation: DefaultRetentionMaxMessagesPerConversation,
			MaxAgeDays:                 DefaultRetentionMaxAgeDays,
			SweepIntervalMinutes:       DefaultRetentionSweepIntervalMinutes,
			BatchSize:                  DefaultRetentionBatchSize,
		},
		GroupMaxMembers: DefaultGroupHardMaxMembers,
		Log:             Log{Level: DefaultLogLevel, Format: DefaultLogFormat},
	}
}

// Load 读取配置文件、叠加环境变量并完成校验（字段优先级：默认值 < 文件 < 环境变量）。
//
// path 为空表示不读文件（只用默认值 + 环境变量），便于本地零配置启动与测试；
// path 非空时文件必须存在且为合法 JSON，否则返回错误（显式路径不做静默忽略）。
// 相对 dataDir 按配置文件所在目录解析（S1 §3.6；无非空 path 时按当前工作目录）。
func Load(path string) (Config, LoadReport, error) {
	cfg := Default()
	report := LoadReport{}

	configDir := ""
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return Config{}, report, fmt.Errorf("读取配置文件 %q 失败: %w", path, err)
		}
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return Config{}, report, fmt.Errorf("解析配置文件 %q 失败（需为合法 JSON）: %w", path, err)
		}
		report.UnknownKeys = unknownKeys(raw, Config{})
		if abs, err := filepath.Abs(path); err == nil {
			configDir = filepath.Dir(abs)
		}
	}

	envOverrides, err := cfg.applyEnv()
	if err != nil {
		return Config{}, report, err
	}
	report.EnvOverrides = envOverrides

	if err := cfg.finalize(configDir); err != nil {
		return Config{}, report, err
	}
	return cfg, report, nil
}

// finalize 解析 dataDir 相对路径并执行校验。
func (c *Config) finalize(configDir string) error {
	if c.DataDir == "" {
		return fmt.Errorf("配置校验失败：dataDir 不能为空")
	}
	if !filepath.IsAbs(c.DataDir) {
		base := configDir
		if base == "" {
			workingDir, err := os.Getwd()
			if err != nil {
				return fmt.Errorf("解析 dataDir 失败（取当前工作目录）: %w", err)
			}
			base = workingDir
		}
		c.DataDir = filepath.Join(base, c.DataDir)
	}
	absolute, err := filepath.Abs(c.DataDir)
	if err != nil {
		return fmt.Errorf("解析 dataDir 绝对路径失败: %w", err)
	}
	c.DataDir = filepath.Clean(absolute)
	return c.Validate()
}

// Overrides 是命令行 flag 的覆盖值（优先级最高；零值表示不覆盖）。
type Overrides struct {
	// DataDir 覆盖数据目录；相对路径按当前工作目录解析（命令行约定）。
	DataDir string
	// Port 覆盖监听端口；0 表示不覆盖（保留配置中的 host，只替换端口）。
	Port int
}

// ApplyOverrides 应用命令行覆盖并重新校验；返回错误属于用法错误（CLI 退出码 2）。
func (c *Config) ApplyOverrides(overrides Overrides) error {
	if overrides.DataDir != "" {
		absolute, err := filepath.Abs(overrides.DataDir)
		if err != nil {
			return fmt.Errorf("解析 -data-dir 失败: %w", err)
		}
		c.DataDir = filepath.Clean(absolute)
	}
	if overrides.Port != 0 {
		host := "127.0.0.1"
		if parsedHost, _, err := net.SplitHostPort(c.Server.Listen); err == nil && parsedHost != "" {
			host = parsedHost
		}
		c.Server.Listen = net.JoinHostPort(host, strconv.Itoa(overrides.Port))
	}
	return c.Validate()
}

// Validate 校验生效配置的类型/范围/互斥项，返回首个错误的可读中文描述（S1 §3.6）。
// 数值边界中标注「骨架保护值」的是 P1-A 临时约束，S5 定稿后按配置键表调整。
func (c *Config) Validate() error {
	if strings.TrimSpace(c.ServerName) == "" {
		return fmt.Errorf("配置校验失败：serverName 不能为空")
	}
	if len(c.ServerName) > 64 {
		return fmt.Errorf("配置校验失败：serverName 长度 %d 超过 64", len(c.ServerName))
	}

	if _, portText, err := net.SplitHostPort(c.Server.Listen); err != nil {
		return fmt.Errorf("配置校验失败：server.listen=%q 不是合法的 host:port: %w", c.Server.Listen, err)
	} else if port, convErr := strconv.Atoi(portText); convErr != nil || port < 1 || port > 65535 {
		return fmt.Errorf("配置校验失败：server.listen 的端口 %q 超出 1-65535", portText)
	}
	if c.Server.ShutdownTimeoutSec < 1 || c.Server.ShutdownTimeoutSec > 300 {
		return fmt.Errorf("配置校验失败：server.shutdownTimeoutSec=%d 超出 1-300", c.Server.ShutdownTimeoutSec)
	}
	if len(c.Server.CORSOrigins) == 0 {
		return fmt.Errorf(`配置校验失败：server.corsOrigins 不能为空（默认 ["*"]）`)
	}
	for index, origin := range c.Server.CORSOrigins {
		if strings.TrimSpace(origin) == "" {
			return fmt.Errorf("配置校验失败：server.corsOrigins[%d] 不能为空", index)
		}
	}

	switch c.Registration.Mode {
	case ModeOpen, ModeCode, ModeClosed:
	default:
		return fmt.Errorf("配置校验失败：registration.mode=%q 必须是 %s / %s / %s 之一",
			c.Registration.Mode, ModeOpen, ModeCode, ModeClosed)
	}
	if c.Registration.MaxAccounts < 0 {
		return fmt.Errorf("配置校验失败：registration.maxAccounts=%d 不能为负数（0 表示不限制）", c.Registration.MaxAccounts)
	}
	// mode=code 且 inviteCode 为空是允许的：首启一次性邀请码由 Batch 2 注册流程生成并打印（S4 §3.1）。
	if c.Auth.MaxDevicesPerAccount < 1 || c.Auth.MaxDevicesPerAccount > 100 {
		return fmt.Errorf("配置校验失败：auth.maxDevicesPerAccount=%d 超出 1-100（默认 10，骨架保护值）",
			c.Auth.MaxDevicesPerAccount)
	}
	if c.Auth.NonceTTLMs < 1000 || c.Auth.NonceTTLMs > 600000 {
		return fmt.Errorf("配置校验失败：auth.nonceTtlMs=%d 超出 1000-600000（默认 120000）", c.Auth.NonceTTLMs)
	}

	if c.Limits.FileMaxBytes <= 0 {
		return fmt.Errorf("配置校验失败：limits.fileMaxBytes 必须为正数（默认 %d）", DefaultFileMaxBytes)
	}
	if c.Limits.AttachmentQuotaBytes <= 0 {
		return fmt.Errorf("配置校验失败：limits.attachmentQuotaBytes 必须为正数（默认 %d）", DefaultAttachmentQuotaBytes)
	}
	if c.Limits.AttachmentPendingTTLMs <= 0 {
		return fmt.Errorf("配置校验失败：limits.attachmentPendingTtlMs 必须为正数（默认 %d）", DefaultAttachmentPendingTTLMs)
	}
	if c.Limits.DriveFileMaxBytes <= 0 {
		return fmt.Errorf("配置校验失败：limits.driveFileMaxBytes 必须为正数（默认 %d）", DefaultDriveFileMaxBytes)
	}
	if c.Limits.DriveQuotaBytes <= 0 {
		return fmt.Errorf("配置校验失败：limits.driveQuotaBytes 必须为正数（默认 %d）", DefaultDriveQuotaBytes)
	}
	if c.Limits.MaxAttachmentsPerMessage < 1 {
		return fmt.Errorf("配置校验失败：limits.maxAttachmentsPerMessage 必须 ≥1（默认 %d）", DefaultMaxAttachmentsPerMessage)
	}
	if c.Limits.DriveListLimit.Default < 1 || c.Limits.DriveListLimit.Max < c.Limits.DriveListLimit.Default {
		return fmt.Errorf("配置校验失败：limits.driveListLimit 需满足 1 ≤ default ≤ max（当前 default=%d max=%d）",
			c.Limits.DriveListLimit.Default, c.Limits.DriveListLimit.Max)
	}
	if c.Limits.DriveListLimit.Max > 1000 {
		return fmt.Errorf("配置校验失败：limits.driveListLimit.max=%d 超过 1000（骨架保护值）", c.Limits.DriveListLimit.Max)
	}

	disk := c.Disk
	if disk.WarnRatio <= 0 || disk.WarnRatio > 1 ||
		disk.BlockRatio < disk.WarnRatio || disk.BlockRatio > 1 ||
		disk.CriticalRatio < disk.BlockRatio || disk.CriticalRatio > 1 {
		return fmt.Errorf("配置校验失败：disk 水位需满足 0 < warnRatio ≤ blockRatio ≤ criticalRatio ≤ 1（当前 %g/%g/%g）",
			disk.WarnRatio, disk.BlockRatio, disk.CriticalRatio)
	}

	switch c.Log.Level {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("配置校验失败：log.level=%q 必须是 debug / info / warn / error 之一", c.Log.Level)
	}
	switch c.Log.Format {
	case "json", "text":
	default:
		return fmt.Errorf("配置校验失败：log.format=%q 必须是 json / text 之一", c.Log.Format)
	}

	switch c.Retention.Mode {
	case RetentionModeCleanup, RetentionModeFull:
	default:
		return fmt.Errorf("配置校验失败：retention.mode=%q 必须是 %s / %s 之一", c.Retention.Mode, RetentionModeCleanup, RetentionModeFull)
	}
	if c.Retention.MaxMessagesPerConversation < 0 {
		return fmt.Errorf("配置校验失败：retention.maxMessagesPerConversation=%d 不能为负数（0 表示不限）", c.Retention.MaxMessagesPerConversation)
	}
	if c.Retention.MaxAgeDays < 0 || c.Retention.MaxAgeDays > 36500 {
		return fmt.Errorf("配置校验失败：retention.maxAgeDays=%d 超出 0-36500", c.Retention.MaxAgeDays)
	}
	if c.Retention.SweepIntervalMinutes < 1 {
		return fmt.Errorf("配置校验失败：retention.sweepIntervalMinutes=%d 必须 ≥1", c.Retention.SweepIntervalMinutes)
	}
	if c.Retention.BatchSize < 1 || c.Retention.BatchSize > RetentionMaxBatchSize {
		return fmt.Errorf("配置校验失败：retention.batchSize=%d 超出 1-%d", c.Retention.BatchSize, RetentionMaxBatchSize)
	}
	if c.Retention.Mode == RetentionModeCleanup && c.Retention.MaxMessagesPerConversation == 0 && c.Retention.MaxAgeDays == 0 {
		return fmt.Errorf("配置校验失败：retention.mode=cleanup 时 maxMessagesPerConversation 与 maxAgeDays 不能同时为 0")
	}

	if c.GroupMaxMembers < 1 || c.GroupMaxMembers > 10000 {
		return fmt.Errorf("配置校验失败：groupMaxMembers=%d 超出 1-10000（默认 %d）", c.GroupMaxMembers, DefaultGroupHardMaxMembers)
	}

	if c.AdminKey != "" && len(c.AdminKey) < 16 {
		return fmt.Errorf("配置校验失败：adminKey 至少 16 个字符（留空表示 admin 面关闭）")
	}
	return nil
}

// Redacted 返回脱敏副本，用于启动日志打印生效配置（S1 §3.6：敏感值打码、不落日志）。
func (c Config) Redacted() Config {
	c.AdminKey = maskSecret(c.AdminKey)
	c.Registration.InviteCode = maskSecret(c.Registration.InviteCode)
	return c
}

// maskSecret 对非空敏感值统一打码（不保留长度与前缀，避免侧信道）。
func maskSecret(value string) string {
	if value == "" {
		return ""
	}
	return "******"
}

// applyEnv 应用 POD_SERVER_* 白名单环境变量覆盖，返回实际生效的变量名。
// 值非法时直接返回错误（启动失败并指出变量名，S1 §3.6 校验要求）。
func (c *Config) applyEnv() ([]string, error) {
	bindings := []struct {
		name string
		set  func(string) error
	}{
		{"POD_SERVER_SERVER_NAME", func(value string) error { c.ServerName = value; return nil }},
		{"POD_SERVER_LISTEN", func(value string) error { c.Server.Listen = value; return nil }},
		{"POD_SERVER_SHUTDOWN_TIMEOUT_SEC", intBinding(&c.Server.ShutdownTimeoutSec)},
		{"POD_SERVER_DATA_DIR", func(value string) error { c.DataDir = value; return nil }},
		{"POD_SERVER_ADMIN_KEY", func(value string) error { c.AdminKey = value; return nil }},
		{"POD_SERVER_TRUST_PROXY", boolBinding(&c.TrustProxy)},
		{"POD_SERVER_REGISTRATION_MODE", func(value string) error {
			c.Registration.Mode = strings.ToLower(value)
			return nil
		}},
		{"POD_SERVER_REGISTRATION_MAX_ACCOUNTS", intBinding(&c.Registration.MaxAccounts)},
		{"POD_SERVER_INVITE_CODE", func(value string) error { c.Registration.InviteCode = value; return nil }},
		{"POD_SERVER_MAX_DEVICES_PER_ACCOUNT", intBinding(&c.Auth.MaxDevicesPerAccount)},
		{"POD_SERVER_NONCE_TTL_MS", int64Binding(&c.Auth.NonceTTLMs)},
		{"POD_SERVER_LOG_LEVEL", func(value string) error {
			c.Log.Level = strings.ToLower(value)
			return nil
		}},
		{"POD_SERVER_LOG_FORMAT", func(value string) error {
			c.Log.Format = strings.ToLower(value)
			return nil
		}},
		{"POD_SERVER_RETENTION_MODE", func(value string) error {
			c.Retention.Mode = strings.ToLower(value)
			return nil
		}},
		{"POD_SERVER_RETENTION_MAX_MESSAGES_PER_CONVERSATION", intBinding(&c.Retention.MaxMessagesPerConversation)},
		{"POD_SERVER_RETENTION_MAX_AGE_DAYS", intBinding(&c.Retention.MaxAgeDays)},
		{"POD_SERVER_RETENTION_SWEEP_INTERVAL_MINUTES", intBinding(&c.Retention.SweepIntervalMinutes)},
		{"POD_SERVER_RETENTION_BATCH_SIZE", intBinding(&c.Retention.BatchSize)},
		{"POD_SERVER_GROUP_MAX_MEMBERS", intBinding(&c.GroupMaxMembers)},
	}

	applied := make([]string, 0, len(bindings))
	for _, binding := range bindings {
		raw, ok := os.LookupEnv(binding.name)
		if !ok {
			continue
		}
		if err := binding.set(strings.TrimSpace(raw)); err != nil {
			return applied, fmt.Errorf("环境变量 %s 的值非法: %w", binding.name, err)
		}
		applied = append(applied, binding.name)
	}
	return applied, nil
}

// intBinding 把环境变量字符串解析到 int 字段。
func intBinding(target *int) func(string) error {
	return func(value string) error {
		parsed, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("需要整数，得到 %q", value)
		}
		*target = parsed
		return nil
	}
}

// int64Binding 把环境变量字符串解析到 int64 字段。
func int64Binding(target *int64) func(string) error {
	return func(value string) error {
		parsed, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return fmt.Errorf("需要整数，得到 %q", value)
		}
		*target = parsed
		return nil
	}
}

// boolBinding 把环境变量字符串解析到 bool 字段（接受 1/0/true/false 等 strconv.ParseBool 形式）。
func boolBinding(target *bool) func(string) error {
	return func(value string) error {
		parsed, err := strconv.ParseBool(value)
		if err != nil {
			return fmt.Errorf("需要布尔值（true/false/1/0），得到 %q", value)
		}
		*target = parsed
		return nil
	}
}
