// 本文件定义密码哈希端口（PasswordHasher）。
//
// 说明（S4 §3.1、01 §4.3）：
//   - 密码只用于注册、改密、注销确认与找回第二因素，日常登录用设备密钥；
//   - 存储格式为 Argon2id 的 PHC 字符串（m=64 MiB、t=3、p=2、salt 16B、hash 32B，参数带前缀便于调参）；
//   - 旧 scrypt 哈希不迁移、不做兼容读取（D6）；
//   - 本接口让认证服务可在单测中使用内存 fake，不把密码算法硬编码进用例逻辑。
package auth

// PasswordHasher 是密码哈希端口：Hash 产出 PHC 字符串，Verify 恒定时间校验。
type PasswordHasher interface {
	// Hash 计算密码的 PHC 字符串（带算法与参数前缀）。
	Hash(password string) (string, error)
	// Verify 校验明文是否匹配 PHC 字符串；解析失败返回 error，不匹配返回 (false, nil)。
	Verify(encodedHash, password string) (bool, error)
}
