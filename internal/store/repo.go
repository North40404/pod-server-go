package store

import (
	"errors"
	"fmt"
	"strings"

	"pod-server-go/internal/domain"
)

// Repo 把 domain 端口（domain/ports.go）实现为 SQLite 读写。SQL 只出现在 store 包（S1 §6.2）；
// 业务判定（成员/角色/参数/幂等/限流）在 domain，Repo 只负责按会话/账号范围做数据存取。
//
// 事务边界（S2 §3.3）：
//   - 复合写用例（CreateConversation / AppendMessage / SetReadCursor）各自在 WithinTx 内完成，
//     一个用例 = 一次 BEGIN IMMEDIATE；
//   - 只读用例走连接池自动提交（WAL 下 1 写 + 多读）；
//   - 事务内不做网络 IO / 事件推送：事件由 domain 在 Repo 返回（已提交）后回调。
type Repo struct {
	db *DB
}

// NewRepo 在已迁移的 *DB 上构造仓储实现。
func NewRepo(db *DB) *Repo { return &Repo{db: db} }

// DB 返回底层连接句柄（供 /readyz、备份等运维路径使用）。
func (r *Repo) DB() *DB { return r.db }

// 编译期断言：Repo 必须实现 domain 的全部持久化端口（漏方法在构建期暴露）。
var (
	_ domain.ConversationRepo = (*Repo)(nil)
	_ domain.MessageRepo      = (*Repo)(nil)
	_ domain.ReadRepo         = (*Repo)(nil)
	_ domain.AgentRepo        = (*Repo)(nil)
)

// notFound 把 store.ErrNotFound 包装为 domain 端口约定错误（errors.Is 可判定 domain.ErrNotFound）。
// 保留原始原因供日志使用。
func notFound(err error) error {
	return errors.Join(domain.ErrNotFound, err)
}

// isNotFound 判断错误链上是否有 store.ErrNotFound。
func isNotFound(err error) bool { return errors.Is(err, ErrNotFound) }

// placeholders 生成 n 个以逗号分隔的 SQL 参数占位符（用于 IN (...)；n≥1）。
func placeholders(n int) string {
	if n <= 0 {
		return ""
	}
	return strings.TrimSuffix(strings.Repeat("?,", n), ",")
}

// wrapQuery 统一查询错误的包装格式，便于日志定位。
func wrapQuery(operation string, err error) error {
	return fmt.Errorf("store: %s: %w", operation, err)
}
