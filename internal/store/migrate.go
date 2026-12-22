// 迁移执行器：内嵌 migrations/*.sql，按 PRAGMA user_version 在单个 BEGIN IMMEDIATE 事务内执行。
//
// 约定（S2 §8）：
//   - PRAGMA user_version 是权威版本，schema_migrations 只是审计日志；
//   - 每个迁移文件一个事务：开始 → 逐条语句 → PRAGMA user_version = N（脚本末条）→ COMMIT；
//     失败整体回滚，库保持旧版本可重试；
//   - 迁移脚本自身不含 BEGIN/COMMIT（与 docs 的 schema.sql 约定一致），由本文件包事务；
//   - 前向-only：不做自动降级，回滚 = 恢复备份（S2 §8.1）。

package store

import (
	"context"
	"embed"
	"fmt"
	"strings"
)

// migrationFS 内嵌迁移脚本；0001_init.sql 是 schema 新基线（schema v4，登录系统 v0.4：
// recovery_pubkey、fingerprint、device_roles、device_requests；删除 pairing_codes）。
//
//go:embed migrations/*.sql
var migrationFS embed.FS

// initMigrationSpec 描述一个初始化迁移：内嵌文件路径与执行后的目标 schema 版本。
type initMigrationSpec struct {
	file   string // embed 内路径
	target int    // 执行后 PRAGMA user_version
}

// initMigration 是新基线：执行后 user_version = 4（见 SQL 文件末条 PRAGMA）。
// SchemaVersion 目前为 9：0002 会话排序索引；0003 harness active 唯一索引；0004 消息保留清理水位；
// 0005 群聊一期；0006 附件上传幂等（files.upload_id / upload_fingerprint）。
var initMigration = initMigrationSpec{
	file:   "migrations/0001_init.sql",
	target: 4,
}

// incrementalMigrations 按 target 升序：新库先跑 initMigration 再依次跑这里；
// 旧 v4 库直接从 4 → 5（不改数据/表，只加索引）。
var incrementalMigrations = []initMigrationSpec{
	{file: "migrations/0002_conversation_activity_index.sql", target: 5},
	{file: "migrations/0003_harness_active_unique.sql", target: 6},
	{file: "migrations/0004_message_retention_floor.sql", target: 7},
	{file: "migrations/0005_group_chat.sql", target: 8},
	{file: "migrations/0006_attachment_upload_idempotency.sql", target: 9},
}

// applyPendingMigrations 从 current（>= initMigration.target）向 SchemaVersion 逐版本迁移。
func (db *DB) applyPendingMigrations(ctx context.Context, current int) error {
	for _, spec := range incrementalMigrations {
		if current >= spec.target {
			continue
		}
		if current != spec.target-1 {
			return fmt.Errorf("store: 无可用迁移路径 user_version=%d → %d（%s）", current, spec.target, spec.file)
		}
		if err := db.applyMigrationSpec(ctx, spec); err != nil {
			return err
		}
		current = spec.target
	}
	return nil
}

// applyInitMigration 执行空库初始化迁移：读脚本 → 切分语句 → 单事务逐条执行 → 校验目标版本。
func (db *DB) applyInitMigration(ctx context.Context) error {
	return db.applyMigrationSpec(ctx, initMigration)
}

// applyMigrationSpec 在一个 BEGIN IMMEDIATE 事务内执行一个内嵌迁移脚本，并校验 user_version 达到 target。
func (db *DB) applyMigrationSpec(ctx context.Context, spec initMigrationSpec) error {
	raw, err := migrationFS.ReadFile(spec.file)
	if err != nil {
		return fmt.Errorf("store: 读取内嵌迁移 %s: %w", spec.file, err)
	}
	stmts := splitStatements(string(raw))
	if len(stmts) == 0 {
		return fmt.Errorf("store: 迁移脚本 %s 不含 SQL 语句", spec.file)
	}
	return db.WithinTx(ctx, func(tx *Tx) error {
		for i, stmt := range stmts {
			if _, err := tx.execContext(ctx, stmt); err != nil {
				return fmt.Errorf("store: 迁移 %s 第 %d/%d 条语句失败: %w",
					spec.file, i+1, len(stmts), err)
			}
		}
		var version int
		if err := tx.queryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
			return fmt.Errorf("store: 迁移后读取 user_version: %w", err)
		}
		if version != spec.target {
			return fmt.Errorf("store: 迁移后 user_version=%d（期望 %d）", version, spec.target)
		}
		return nil
	})
}

// splitStatements 把迁移脚本切成单条 SQL：跳过 "--" 行注释与 "/* */" 块注释，按字符串字面量
// 之外的 ';' 切分（字符串按 SQL 的单引号规则；本仓库 schema 不使用转义引号与双引号字符串）。
// 只由注释/空白构成的分片会被丢弃，避免把「纯注释」当语句执行。
func splitStatements(script string) []string {
	var (
		stmts   []string
		start   int
		hasCode bool
		inStr   bool
	)
	for i := 0; i < len(script); {
		c := script[i]
		switch {
		case inStr:
			if c == '\'' {
				inStr = false
			}
			i++
		case c == '\'':
			inStr = true
			hasCode = true
			i++
		case strings.HasPrefix(script[i:], "--"):
			for i < len(script) && script[i] != '\n' {
				i++
			}
		case strings.HasPrefix(script[i:], "/*"):
			end := strings.Index(script[i+2:], "*/")
			if end < 0 {
				i = len(script)
			} else {
				i += 2 + end + 2
			}
		case c == ';':
			if hasCode {
				stmts = append(stmts, strings.TrimSpace(script[start:i]))
				hasCode = false
			}
			i++
			start = i
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		default:
			hasCode = true
			i++
		}
	}
	if hasCode {
		if tail := strings.TrimSpace(script[start:]); tail != "" {
			stmts = append(stmts, tail)
		}
	}
	return stmts
}
