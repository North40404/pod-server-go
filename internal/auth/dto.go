// 本文件定义认证端点的线上 DTO（草案 §3、01 §3）与 store 行到 DTO 的映射。
//
// 约定（草案 §1.1）：JSON 字段 camelCase；时间为 UTC 毫秒整数；ID 为字符串；
// 成功信封由 api 层补 `ok:true`，本文件的 Result 只承载业务字段。
package auth

import "pod-server-go/internal/store"

// AccountDTO 是账号的公开最小字段（01 §3.1 Account；不含密码/恢复口令摘要）。
// 账号系统 v0.3：只有 accountId + nickname，没有 username。
type AccountDTO struct {
	// AccountID 是随机 13 字符 accountId（本人设置页可见；聊天/联系人 UI 不显示）。
	AccountID string `json:"accountId"`
	// Nickname 是显示名（默认 `Pod 用户`）。
	Nickname string `json:"nickname"`
	// Avatar 是头像字段（v3 兼容，空串表示无）。
	Avatar string `json:"avatar"`
	// CreatedAt 是账号创建时间（毫秒）。
	CreatedAt int64 `json:"createdAt"`
}

// NewAccountDTO 把 store 账号行转为公开 DTO。
func NewAccountDTO(account *store.Account) AccountDTO {
	if account == nil {
		return AccountDTO{}
	}
	return AccountDTO{
		AccountID: account.ID,
		Nickname:  account.Nickname,
		Avatar:    account.Avatar,
		CreatedAt: account.CreatedAt,
	}
}

// UpdateProfileInput 是 PATCH /auth/me 的已解码入参（nil 表示不修改该字段；两者至少一项非 nil）。
type UpdateProfileInput struct {
	Nickname *string
	Avatar   *string
}

// UpdateProfileResult 是 PATCH /auth/me 成功响应业务字段（成功信封补 ok:true）。
type UpdateProfileResult struct {
	Account AccountDTO `json:"account"`
}

// DeviceInfoDTO 是设备公开字段（01 §3.1 DeviceInfo；pubkey 永不回显）。
type DeviceInfoDTO struct {
	// DeviceID 是设备 ID（d{n}）。
	DeviceID string `json:"deviceId"`
	// Name 是设备名。
	Name string `json:"name"`
	// Platform 是平台展示字段（可缺省）。
	Platform *string `json:"platform,omitempty"`
	// CreatedAt 是设备创建时间（毫秒）。
	CreatedAt int64 `json:"createdAt"`
	// LastSeenAt 是最近鉴权在线时间（毫秒，可缺省）。
	LastSeenAt *int64 `json:"lastSeenAt,omitempty"`
	// Current 标记该设备是否为本次请求来源（仅设备列表使用）。
	Current bool `json:"current"`
	// RevokedAt 是吊销时间（已吊销设备才出现）。
	RevokedAt *int64 `json:"revokedAt,omitempty"`
	// Roles 是设备当前角色（app/harness）。
	Roles []string `json:"roles"`
	// Fingerprint 是 SHA-256(raw32)[0:8] 的 16 位小写 hex。
	Fingerprint string `json:"fingerprint"`
}

// NewDeviceInfoDTO 把 store 设备行转为公开 DTO；current 表示是否请求来源设备。
// roles 缺省为空（调用方需要时显式传入，避免设备列表 N+1 之外再查一次）。
func NewDeviceInfoDTO(device *store.Device, current bool, roles ...string) DeviceInfoDTO {
	if device == nil {
		return DeviceInfoDTO{}
	}
	return DeviceInfoDTO{
		DeviceID:    device.ID,
		Name:        device.Name,
		Platform:    device.Platform,
		CreatedAt:   device.CreatedAt,
		LastSeenAt:  device.LastSeenAt,
		Current:     current,
		RevokedAt:   device.RevokedAt,
		Roles:       roles,
		Fingerprint: device.Fingerprint,
	}
}

// TokenInfoDTO 是 /auth/me 的 token 只读信息（不引入对外 token ID，01 §1.2）。
type TokenInfoDTO struct {
	// Role 是 token 角色。
	Role Role `json:"role"`
	// CreatedAt 是 token 签发时间（毫秒）。
	CreatedAt int64 `json:"createdAt"`
}

// DeviceInput 是注册时提交的设备凭证（pubkey 为 base64url 无填充 32 字节）。
// 设备名由服务端按 platform 分配（客户端不再上传 name）；platform 用于展示与默认名判定。
type DeviceInput struct {
	// Pubkey 是设备 Ed25519 公钥。
	Pubkey string `json:"pubkey"`
	// Platform 是平台展示字段（可选；决定服务端默认设备名）。
	Platform string `json:"platform"`
}

// RegisterRequest 是 POST /auth/register 请求体（01 §3.2 RegisterRequest）。
// 账号系统 v0.3：没有 username；accountId 由服务端随机生成。
type RegisterRequest struct {
	// Password 是 8–128 码点密码（仅用于初始化/改密）。
	Password string `json:"password"`
	// Nickname 是显示名（可选，缺省 `Pod 用户`；1–32 码点、可重复）。
	Nickname string `json:"nickname"`
	// InviteCode 是邀请码（registration.mode=code 时必填）。
	InviteCode string `json:"inviteCode"`
	// Device 是首台设备凭证（设备名由服务端按 platform 分配，客户端不再上传 name）。
	Device DeviceInput `json:"device"`
	// RecoveryPubkey 是客户端生成的恢复公钥（base64url 无填充 32B Ed25519）。
	RecoveryPubkey string `json:"recoveryPubkey"`
	// RecoveryProof 是恢复私钥对 recoveryPubkey 的持有证明。
	RecoveryProof RecoveryProofInput `json:"recoveryProof"`
}

// RecoveryProofInput 是恢复公钥持有证明（at 为客户端毫秒时间，服务端 ±120s 校验）。
type RecoveryProofInput struct {
	At        int64  `json:"at"`
	Signature string `json:"signature"`
}

// ChallengeRequest 是 POST /auth/challenge 请求体（不含任何 secret）。
type ChallengeRequest struct {
	// AccountID 是账号 ID（不校验存在性，防枚举）。
	AccountID string `json:"accountId"`
	// DeviceID 是设备 ID（不校验存在性，防枚举）。
	DeviceID string `json:"deviceId"`
}

// LoginRequest 是 POST /auth/login 请求体（01 §3.2 LoginRequest）。
type LoginRequest struct {
	// AccountID 是账号 ID（仅用于定位挑战/查询，不采信为身份）。
	AccountID string `json:"accountId"`
	// DeviceID 是设备 ID。
	DeviceID string `json:"deviceId"`
	// Nonce 是挑战 nonce（仅用于定位记录，须与存储值一致）。
	Nonce string `json:"nonce"`
	// At 是挑战的 at（须与存储值一致）。
	At int64 `json:"at"`
	// Signature 是 base64url(无填充) 的 64 字节签名。
	Signature string `json:"signature"`
	// Role 是声明角色（缺省 app；登录后不可变更）。
	Role string `json:"role"`
}

// PasswordLoginRequest 是 POST /auth/login/password 请求体（已信任 app 设备）。
type PasswordLoginRequest struct {
	AccountID string `json:"accountId"`
	DeviceID  string `json:"deviceId"`
	Nonce     string `json:"nonce"`
	At        int64  `json:"at"`
	Signature string `json:"signature"`
	Password  string `json:"password"`
}

// PairingCreateRequest 是 POST /auth/pairings 请求体。
type PairingCreateRequest struct {
	// Name 是给新设备的预填设备名（可选，仅提示用途）。
	Name string `json:"name"`
}

// DeviceRegisterRequest 是 POST /auth/devices 请求体（凭配对码、无 token）。
type DeviceRegisterRequest struct {
	// PairingCode 是显示形配对码（忽略连字符与大小写）。
	PairingCode string `json:"pairingCode"`
	// Pubkey 是新设备 Ed25519 公钥。
	Pubkey string `json:"pubkey"`
	// Name 是新设备名。
	Name string `json:"name"`
	// Platform 是平台展示字段（可选）。
	Platform string `json:"platform"`
}

// DevicePatchRequest 是 PATCH /auth/devices/{deviceId} 请求体。
type DevicePatchRequest struct {
	// Name 是新设备名。
	Name string `json:"name"`
}

// ChallengeResult 是 POST /auth/challenge 成功响应（01 §3.2 ChallengeResponse）。
type ChallengeResult struct {
	// Nonce 是 base64url(无填充) 的 32 字节随机串（43 字符）。
	Nonce string `json:"nonce"`
	// At 是签发时间（毫秒，客户端签名时回显）。
	At int64 `json:"at"`
	// ExpiresAt 是过期时间（毫秒 = At + TTL）。
	ExpiresAt int64 `json:"expiresAt"`
}

// RegisterResult 是 POST /auth/register 成功响应（01 §3.2 RegisterResponse）。
type RegisterResult struct {
	// AccountID 是新账号 ID。
	AccountID string `json:"accountId"`
	// DeviceID 是首台设备 ID。
	DeviceID string `json:"deviceId"`
	// Token 是首次签发的 app token 明文（只出现一次）。
	Token string `json:"token"`
	// Role 固定为 app。
	Role Role `json:"role"`
	// Account 是账号最小字段。
	Account AccountDTO `json:"account"`
	// ServerTime 是服务端时间（毫秒，客户端算时钟偏移）。
	ServerTime int64 `json:"serverTime"`
}

// LoginResult 是 POST /auth/login 成功响应（01 §3.2 LoginResponse）。
type LoginResult struct {
	// Token 是本次签发的 token 明文。
	Token string `json:"token"`
	// Role 是 token 角色。
	Role Role `json:"role"`
	// DeviceID 是 token 绑定设备。
	DeviceID string `json:"deviceId"`
	// Account 是账号最小字段。
	Account AccountDTO `json:"account"`
	// ServerTime 是服务端时间（毫秒）。
	ServerTime int64 `json:"serverTime"`
}

// TokenResult 是 POST /auth/token/rotate 成功响应。
type TokenResult struct {
	// Token 是新 token 明文。
	Token string `json:"token"`
	// Role 保持原角色（同 role 轮换）。
	Role Role `json:"role"`
	// DeviceID 保持原设备。
	DeviceID string `json:"deviceId"`
	// ServerTime 是服务端时间（毫秒）。
	ServerTime int64 `json:"serverTime"`
}

// PairingResult 是 POST /auth/pairings 成功响应（01 §3.3 PairingCreateResponse）。
type PairingResult struct {
	// PairingCode 是显示形配对码（XXXX-XXXX）。
	PairingCode string `json:"pairingCode"`
	// ExpiresAt 是过期时间（毫秒）。
	ExpiresAt int64 `json:"expiresAt"`
}

// DeviceRegisterResult 是 POST /auth/devices 成功响应（01 §3.3 DeviceRegisterResponse）。
type DeviceRegisterResult struct {
	// DeviceID 是新设备 ID。
	DeviceID string `json:"deviceId"`
	// AccountID 是配对码所属账号。
	AccountID string `json:"accountId"`
}

// DeviceListResult 是 GET /auth/devices 成功响应（01 §3.3 DeviceListResponse）。
type DeviceListResult struct {
	// Devices 是本账号全部设备（含已吊销，按创建时间升序）。
	Devices []DeviceInfoDTO `json:"devices"`
	// Limit 是活动设备上限（配置值）。
	Limit int `json:"limit"`
}

// DevicePatchResult 是 PATCH /auth/devices/{deviceId} 成功响应。
type DevicePatchResult struct {
	// Device 是更新后的设备信息。
	Device DeviceInfoDTO `json:"device"`
}

// MeResult 是 GET /auth/me 成功响应（01 §2.2 端点表）。
type MeResult struct {
	// Account 是账号最小字段。
	Account AccountDTO `json:"account"`
	// Device 是当前设备信息。
	Device DeviceInfoDTO `json:"device"`
	// Token 是当前 token 只读信息。
	Token TokenInfoDTO `json:"token"`
	// DevicesCount 是本账号活动设备数。
	DevicesCount int `json:"devicesCount"`
}
