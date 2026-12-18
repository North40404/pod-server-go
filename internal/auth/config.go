// 本文件是认证域的配置投影：把 internal/config 的全局配置转成 auth 用例使用的只读参数。
//
// 设计（S1 §3.6）：配置由 main 加载并校验，本包只读、不读文件/环境变量；
// ConfigFrom 只为未设置项补协议默认值（S4 §3.1/§4.2、01 §6.3），不做业务判断。
package auth

import (
	"time"

	"pod-server-go/internal/config"
)

// Config 是认证域从全局配置投影出的只读参数（main 用 ConfigFrom 装配）。
type Config struct {
	// RegistrationMode 是注册门禁 open|code|closed。
	RegistrationMode string
	// InviteCode 是 mode=code 的邀请码（空表示未配置，靠首启一次性邀请码）。
	InviteCode string
	// MaxAccounts 是账号数上限（0=不限制；R1 默认 1）。
	MaxAccounts int
	// MaxDevicesPerAccount 是每账号活动设备上限（默认 10）。
	MaxDevicesPerAccount int
	// NonceTTL 是挑战 nonce 有效期（默认 120s）。
	NonceTTL time.Duration
	// PairingTTL 是配对码有效期（默认 120s）。
	PairingTTL time.Duration
	// TokenTTL 是 token 有效期（v4.0 默认 0=不过期，保留配置位）。
	TokenTTL time.Duration
	// ChallengesPerPair 是同 (accountId, deviceId) 未用 nonce 上限（默认 3）。
	ChallengesPerPair int
	// ChallengesPerIP 是单 IP 未用 nonce 上限（默认 300）。
	ChallengesPerIP int
	// RateLimits 是认证端点限流阈值（默认 S4 §4.2）。
	RateLimits RateLimits
}

// ConfigFrom 把全局配置投影为认证域配置（未设置项使用协议默认值）。
func ConfigFrom(cfg config.Config) Config {
	nonceTTL := time.Duration(cfg.Auth.NonceTTLMs) * time.Millisecond
	if nonceTTL <= 0 {
		nonceTTL = DefaultNonceTTL
	}
	maxDevices := cfg.Auth.MaxDevicesPerAccount
	if maxDevices <= 0 {
		maxDevices = config.DefaultMaxDevicesPerAccount
	}
	mode := cfg.Registration.Mode
	if mode == "" {
		mode = config.DefaultRegistrationMode
	}
	// 限流阈值默认取 S4 §4.2 + 账号系统 v0.3 §3.6；config 中非零值仅用于测试/私有部署覆盖。
	rateLimits := DefaultRateLimits()
	if cfg.Auth.ChallengeIPPerMin > 0 {
		rateLimits.ChallengeIP = cfg.Auth.ChallengeIPPerMin
		rateLimits.ChallengeIPWindow = time.Minute
	}
	if cfg.Auth.LoginIPPerMin > 0 {
		rateLimits.LoginIP = cfg.Auth.LoginIPPerMin
		rateLimits.LoginIPWindow = time.Minute
	}
	if cfg.Auth.LoginAccountPerWindow > 0 {
		rateLimits.LoginAccount = cfg.Auth.LoginAccountPerWindow
	}
	if cfg.Auth.RecoverIPPerHour > 0 {
		rateLimits.RecoverIP = cfg.Auth.RecoverIPPerHour
		rateLimits.RecoverIPWindow = time.Hour
	}
	if cfg.Auth.RecoverGlobalPerHour > 0 {
		rateLimits.RecoverGlobal = cfg.Auth.RecoverGlobalPerHour
		rateLimits.RecoverGlobalWindow = time.Hour
	}
	if cfg.Auth.DeviceRequestCreateIPPerMin > 0 {
		rateLimits.DeviceRequestCreateIP = cfg.Auth.DeviceRequestCreateIPPerMin
		rateLimits.DeviceRequestCreateIPWindow = time.Minute
	}
	if cfg.Auth.DeviceRequestCreateIPPerHour > 0 {
		rateLimits.DeviceRequestCreateIPHour = cfg.Auth.DeviceRequestCreateIPPerHour
		rateLimits.DeviceRequestCreateIPHourWindow = time.Hour
	}
	if cfg.Auth.DeviceRequestCreateGlobalPerHour > 0 {
		rateLimits.DeviceRequestCreateGlobal = cfg.Auth.DeviceRequestCreateGlobalPerHour
		rateLimits.DeviceRequestCreateGlobalWindow = time.Hour
	}
	if cfg.Auth.DeviceRequestCreateHarnessIPPerHour > 0 {
		rateLimits.DeviceRequestCreateHarnessIP = cfg.Auth.DeviceRequestCreateHarnessIPPerHour
		rateLimits.DeviceRequestCreateHarnessIPWindow = time.Hour
	}
	if cfg.Auth.DeviceRequestPollPerMin > 0 {
		rateLimits.DeviceRequestPoll = cfg.Auth.DeviceRequestPollPerMin
		rateLimits.DeviceRequestPollWindow = time.Minute
	}
	if cfg.Auth.DeviceRequestTrustedPerMin > 0 {
		rateLimits.DeviceRequestTrusted = cfg.Auth.DeviceRequestTrustedPerMin
		rateLimits.DeviceRequestTrustedWindow = time.Minute
	}
	if cfg.Auth.DeviceRequestAccountFailurePerHour > 0 {
		rateLimits.DeviceRequestAccountFailure = cfg.Auth.DeviceRequestAccountFailurePerHour
		rateLimits.DeviceRequestAccountFailureWindow = time.Hour
	}
	return Config{
		RegistrationMode:     mode,
		InviteCode:           cfg.Registration.InviteCode,
		MaxAccounts:          cfg.Registration.MaxAccounts,
		MaxDevicesPerAccount: maxDevices,
		NonceTTL:             nonceTTL,
		PairingTTL:           DefaultPairingTTL,
		ChallengesPerPair:    DefaultChallengesPerPair,
		ChallengesPerIP:      DefaultChallengesPerIP,
		RateLimits:           rateLimits,
	}
}
