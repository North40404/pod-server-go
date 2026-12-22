// 本文件集中协议头像字段（v4：data URL 字符串）的公共校验。
// 只做长度兜底（MaxAvatarBytes）；不解码 data URL、不校验图片格式。空串合法（清空头像）。
package domain

// MaxAvatarBytes 是头像字段的字节上限（65535）。账号资料与 agent 头像共用。
const MaxAvatarBytes = 65535

// NormalizeAvatar 校验并原样返回头像字符串；只按字节长度兜底，空串允许。
func NormalizeAvatar(raw string) (string, *Error) {
	if len(raw) > MaxAvatarBytes {
		return "", ErrInvalidAvatar()
	}
	return raw, nil
}
