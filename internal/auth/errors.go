// 本文件定义认证域的协议错误：错误码常量 + typed error + 构造助手。
//
// 设计（草案 §1.5、S4 §1/§8）：
//   - 错误码集合严格取自草案 §1.5「认证」域，本包**不**复制 code → HTTP 状态码映射，
//     状态码由 api.StatusForCode（唯一权威矩阵副本）推导，避免双事实源；
//   - typed error 只携带 code / 中文文案 / 可选 retryAfterMs / 底层原因；
//     底层原因只进日志，不回给客户端；
//   - 429 的 retryAfterMs 只出现在 details（草案 §1.2），由 api 层按白名单输出并补 Retry-After 头。
package auth

import (
	"errors"
	"fmt"
	"time"
)

// 认证域错误码（草案 §1.5；同一 code 只对应一个 HTTP 状态，新增码必须先回填矩阵）。
const (
	// CodeInternal 是未预期异常（500）；对外不暴露内部细节。
	CodeInternal = "internal"
	// CodeInvalidJSON 表示请求体不是合法 JSON（解析失败；>1 MiB 由 api 层映射 413）。
	CodeInvalidJSON = "invalid_json"
	// CodeInvalidPassword 表示密码不满足 8–128 码点 / 禁 NUL / 禁首尾空白（01 §4.3）。
	CodeInvalidPassword = "invalid_password"
	// CodeInvalidNickname 表示昵称不满足 1–32 个字符。
	CodeInvalidNickname = "invalid_nickname"
	// CodeInvalidAvatar 表示头像字段超过 MaxAvatarBytes（只做长度兜底）。
	CodeInvalidAvatar = "invalid_avatar"
	// CodeInvalidRequest 表示请求缺少必填参数/至少一个待更新字段。
	CodeInvalidRequest = "invalid_request"
	// CodeInvalidPubkey 表示公钥不是 base64url(无填充) 的 32 字节 Ed25519 公钥（草案 §2.1）。
	CodeInvalidPubkey = "invalid_pubkey"
	// CodeInvalidSignature 表示签名结构非法（缺字段 / 非 base64url / 非 64 字节），先于 nonce 判定（草案 §2.3）。
	CodeInvalidSignature = "invalid_signature"
	// CodeInvalidProof 表示新设备/恢复公钥的持有证明签名或 at 窗口不合法。
	CodeInvalidProof = "invalid_proof"
	// CodeInvalidRecoveryPubkey 表示恢复公钥不是合法的 32 字节 Ed25519 公钥。
	CodeInvalidRecoveryPubkey = "invalid_recovery_pubkey"
	// CodeInvalidRoles 表示 roles 为空/含非法角色。
	CodeInvalidRoles = "invalid_roles"
	// CodeInvalidDeviceName 表示设备名不满足修剪后 1–32 字符且无控制字符。
	CodeInvalidDeviceName = "invalid_device_name"
	// CodeInvalidPairingCode 表示配对码不存在/过期/已用（不区分，防探测；01 §5.3）。
	CodeInvalidPairingCode = "invalid_pairing_code"
	// CodeInvalidConfirm 表示注销缺/错 confirmText:"DELETE"（400；草案 §1.5 认证域）。
	CodeInvalidConfirm = "invalid_confirm"
	// CodeInvalidCredentials 表示账号/设备不存在、设备不属于该账号或验签失败（不区分；草案 §2.2）。
	CodeInvalidCredentials = "invalid_credentials"
	// CodeChallengeExpired 表示 nonce 未知/过期/已用/与存储 at 不符（草案 §2.3）。
	CodeChallengeExpired = "challenge_expired"
	// CodeInvalidToken 表示 token 缺失/失效/被替换/过期（草案 §2.2 中间件校验链）。
	CodeInvalidToken = "invalid_token"
	// CodeDeviceMismatch 表示请求头 X-Device-Id 与 token 绑定设备不符（草案 §2.4）。
	CodeDeviceMismatch = "device_mismatch"
	// CodeForbiddenRole 表示 token 角色不允许该端点（app/harness 端点可用集，S4 §7）。
	CodeForbiddenRole = "forbidden_role"
	// CodeAccountBanned 表示账号已被封禁（**验签通过后**才返回；S4 §3.2）。
	CodeAccountBanned = "account_banned"
	// CodeDeviceRevoked 表示设备已被吊销（验签通过后才返回；S4 §3.2）。
	CodeDeviceRevoked = "device_revoked"
	// CodeRegistrationClosed 表示注册关闭或账号数达上限。
	CodeRegistrationClosed = "registration_closed"
	// CodeInvalidInviteCode 表示邀请码不匹配。
	CodeInvalidInviteCode = "invalid_invite_code"
	// CodeDeviceNotFound 表示目标设备不是本账号设备或不存在（不区分；草案 §1.5）。
	CodeDeviceNotFound = "device_not_found"
	// CodeDeviceLimitReached 表示活动设备数达上限（默认 10）。
	CodeDeviceLimitReached = "device_limit_reached"
	// CodeDeviceAlreadyRegistered 表示同一账号内公钥已注册。
	CodeDeviceAlreadyRegistered = "device_already_registered"
	// CodeDeviceNotRevoked 表示目标设备尚未吊销，不能删除（M4 契约 §3.1；409）。
	CodeDeviceNotRevoked = "device_not_revoked"
	// CodeCannotPurgeCurrentDevice 表示不能删除当前正在使用的设备（M4 契约 §3.1；400）。
	CodeCannotPurgeCurrentDevice = "cannot_purge_current_device"
	// CodeDeviceRequestNotFound 表示 pending 不存在/已过期/无权查看（统一 404，防枚举）。
	CodeDeviceRequestNotFound = "device_request_not_found"
	// CodeDeviceRequestAlreadyResolved 表示 pending 已进入终态，不能再批准/拒绝。
	CodeDeviceRequestAlreadyResolved = "device_request_already_resolved"
	// CodeDeviceRequestExists 表示同账号同公钥已有 pending，但本次 roles 与首次不一致。
	CodeDeviceRequestExists = "device_request_exists"
	// CodeForbiddenDevice 表示当前 token 所属设备不是 trusted app 设备。
	CodeForbiddenDevice = "forbidden_device"
	// CodeTooManyAttempts 表示认证类限流命中（429；details.retryAfterMs）。
	CodeTooManyAttempts = "too_many_attempts"
	// CodeInvalidRole 表示请求声明的 role 非法。
	//
	// 说明：草案 §1.5 认证域未定义「role 取值非法」专用码，这里复用群域已有的
	// 400 invalid_role（同一 code 只对应 400，不新增矩阵行）；待协议回填后应替换。
	CodeInvalidRole = "invalid_role"
)

// 认证域用户可见中文文案（01 §12：错误体只含 code + 中文 message，不回显凭证）。
const (
	messageInternal                 = "服务器内部错误"
	messageInvalidJSON              = "请求格式不正确"
	messageInvalidPassword          = "密码需为 8–128 个字符，不能包含空字符，且首尾不能为空白"
	messageInvalidNickname          = "昵称需为 1–32 个字符"
	messageInvalidAvatar            = "头像格式不正确"
	messageInvalidRequest           = "至少需要提供 nickname 或 avatar"
	messageInvalidPubkey            = "设备公钥格式不正确"
	messageInvalidSignature         = "签名格式不正确"
	messageInvalidProof             = "持有证明无效或已过期"
	messageInvalidRecoveryPubkey    = "恢复公钥格式不正确"
	messageInvalidRoles             = "角色列表不正确"
	messageInvalidDeviceName        = "设备名需为 1–32 个字符"
	messageInvalidPairingCode       = "配对码无效或已过期"
	messageInvalidConfirm           = "注销确认文本不正确"
	messageInvalidCredentials       = "账号或设备凭证无效，请重新登录或重新配对"
	messageChallengeExpired         = "登录挑战已失效，请重新发起登录"
	messageInvalidToken             = "登录凭证无效，请重新登录"
	messageDeviceMismatch           = "设备标识与登录凭证不匹配"
	messageForbiddenRole            = "当前身份无权执行该操作"
	messageAccountBanned            = "账号已被封禁"
	messageDeviceRevoked            = "设备已被移除，请重新配对"
	messageRegistrationClosed       = "注册已关闭"
	messageInvalidInviteCode        = "邀请码不正确"
	messageDeviceNotFound           = "设备不存在"
	messageDeviceLimitReached       = "设备数量已达上限"
	messageDeviceAlreadyRegistered  = "该公钥已注册过设备"
	messageDeviceNotRevoked         = "只能删除已吊销的设备"
	messageCannotPurgeCurrentDevice = "不能删除当前设备"
	messageDeviceRequestNotFound    = "设备请求不存在或已过期"
	messageDeviceRequestResolved    = "设备请求已处理"
	messageDeviceRequestExists      = "该设备的待处理请求已存在"
	messageForbiddenDevice          = "当前设备无权执行该操作"
	messageTooManyAttempts          = "尝试次数过多，请稍后再试"
	messageInvalidRole              = "登录身份类型不正确"
)

// Error 是认证域的 typed error：Code 决定 HTTP 状态（由 api.StatusForCode 映射），Message 为中文用户文案。
//
// 使用约定：
//   - 调用方（api 层）不要读 Err 字段输出给客户端，它只用于日志；
//   - RetryAfterMs 仅对 429 有意义，api 层会同时补 Retry-After 秒头。
type Error struct {
	// Code 是草案 §1.5 的错误码。
	Code string
	// Message 是中文用户文案。
	Message string
	// RetryAfterMs 是 429 的建议重试等待毫秒；非 429 为 nil。
	RetryAfterMs *int64
	// Cause 是底层原因，只进日志、不回给客户端。
	Cause error
}

// Error 实现 error 接口，便于 errors.As 识别 *Error。
func (e *Error) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("auth: %s: %s: %v", e.Code, e.Message, e.Cause)
	}
	return fmt.Sprintf("auth: %s: %s", e.Code, e.Message)
}

// Unwrap 暴露底层原因，便于 errors.Is/As 与日志。
func (e *Error) Unwrap() error {
	return e.Cause
}

// IsCode 判断该错误是否为指定协议错误码。
func (e *Error) IsCode(code string) bool {
	return e != nil && e.Code == code
}

// newError 构造不带底层原因的协议错误。
func newError(code, message string) *Error {
	return &Error{Code: code, Message: message}
}

// wrapError 构造带底层原因的协议错误（原因只进日志）。
func wrapError(code, message string, cause error) *Error {
	return &Error{Code: code, Message: message, Cause: cause}
}

// internalError 把未预期错误包装为 500 internal（对外不暴露细节，S1 §8）。
func internalError(cause error) *Error {
	return wrapError(CodeInternal, messageInternal, cause)
}

// tooManyAttempts 构造认证类限流错误（429 + details.retryAfterMs，草案 §1.2）。
func tooManyAttempts(retryAfter time.Duration) *Error {
	milliseconds := retryAfter.Milliseconds()
	if milliseconds < 1 {
		milliseconds = 1
	}
	err := newError(CodeTooManyAttempts, messageTooManyAttempts)
	err.RetryAfterMs = &milliseconds
	return err
}

// CodeOf 返回 err 关联的协议错误码；不是 *Error 时返回空串。
func CodeOf(err error) string {
	var authErr *Error
	if errors.As(err, &authErr) {
		return authErr.Code
	}
	return ""
}
