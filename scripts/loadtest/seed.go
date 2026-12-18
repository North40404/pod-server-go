// 本文件实现 `loadtest seed`：在临时 dataDir 里直接造压测数据集（不改业务代码、不碰正式数据）。
//
// 为什么需要直接造数而不是走 HTTP /auth/register：
//   - S4 §4.2 的注册限流是进程内常量（每 IP 5 次/日、全站 50 次/时），且 auth.ConfigFrom 不暴露
//     覆盖入口；500 个账号无法通过真实 HTTP 注册流程创建；
//   - P1-B2 尚未提供 agent/harness 的创建端点（api/router.go 无 /harnesses 路由），无法用 HTTP 建
//     dm_agent 会话所需的 agent。
//
// 因此本工具分三层造数，尽量复用生产代码路径（见 README.md「数据构造」）：
//  1. 账号/设备/token：**调用 auth.Service.Register**（与线上注册同一事务实现，只把限流放宽、
//     密码哈希换成常数时间假实现——压测不需要真实口令）；
//  2. agent：直接 SQL 插入 agents 行（表结构与 schema v3 一致；P1-B2 无写路径，id 取 a1..aN）；
//  3. dm_agent 会话：**调用 domain.ConversationService.Create**（与会话创建端点同一实现）。
//
// 这些数据只写入 -data-dir 指定的临时目录，结束后由 run.ps1 清理。
package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"pod-server-go/internal/auth"
	"pod-server-go/internal/config"
	"pod-server-go/internal/domain"
	"pod-server-go/internal/store"
)

// seedVersion 是 seed.json 的格式版本（run 阶段校验）。
const seedVersion = 1

// seedAccount 是单个压测身份所需的全部凭证/ID（一份 seed.json 里的一个元素；账号系统 v0.3 无 username）。
type seedAccount struct {
	Index          int    `json:"index"`
	AccountID      string `json:"accountId"`
	DeviceID       string `json:"deviceId"`
	Token          string `json:"token"`
	AgentID        string `json:"agentId"`
	ConversationID string `json:"conversationId"`
}

// seedFile 是 seed 阶段输出、run 阶段输入的 JSON 文件。
type seedFile struct {
	Version     int           `json:"version"`
	GeneratedAt string        `json:"generatedAt"`
	Accounts    []seedAccount `json:"accounts"`
}

// fastHasher 是压测专用的 PasswordHasher：不跑 Argon2id（500 次注册不必为安全参数付费），
// 且 Verify 恒真——压测身份不会走密码登录路径，账号仍由真实 Register 事务落库。
type fastHasher struct{}

// Hash 返回固定前缀的假 PHC 串（列允许任意文本，仅登录校验用）。
func (fastHasher) Hash(password string) (string, error) {
	return "loadtest$fast$" + password, nil
}

// Verify 恒为真（压测不走密码登录）。
func (fastHasher) Verify(encodedHash, password string) (bool, error) { return true, nil }

// seedCmd 是 `loadtest seed` 的入口。
func seedCmd(args []string) int {
	flags := flag.NewFlagSet("seed", flag.ContinueOnError)
	dataDir := flags.String("data-dir", "", "临时数据目录（必要；不能指向正式 dataDir）")
	accounts := flags.Int("accounts", 500, "要创建的账号/设备/agent/dm_agent 会话数量")
	out := flags.String("out", "seed.json", "seed.json 输出路径")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if *dataDir == "" || *accounts <= 0 || *out == "" {
		fmt.Fprintln(os.Stderr, "seed: -data-dir、-accounts(>0)、-out 均为必填")
		flags.Usage()
		return 2
	}
	started := time.Now()
	seed, err := buildSeed(context.Background(), *dataDir, *accounts)
	if err != nil {
		fmt.Fprintf(os.Stderr, "seed 失败: %v\n", err)
		return 1
	}
	seed.GeneratedAt = time.Now().UTC().Format(time.RFC3339)
	raw, err := json.MarshalIndent(seed, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "seed: 序列化 seed.json 失败: %v\n", err)
		return 1
	}
	raw = append(raw, '\n')
	if err := os.WriteFile(*out, raw, 0o600); err != nil {
		fmt.Fprintf(os.Stderr, "seed: 写入 %s 失败: %v\n", *out, err)
		return 1
	}
	fmt.Printf("seed: %d 个账号/设备/token/agent/dm_agent 会话 → %s（耗时 %d ms）\n",
		len(seed.Accounts), *out, time.Since(started).Milliseconds())
	return 0
}

// buildSeed 按「账号 → agent → 会话」三步造数，全部落在 dataDir 的临时库内。
func buildSeed(ctx context.Context, dataDir string, count int) (*seedFile, error) {
	dataDir = filepath.Clean(dataDir)
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("创建 dataDir %s: %w", dataDir, err)
	}

	// ---- 第 1 步：账号/设备/token（复用 auth.Service.Register 的真实事务路径） ----
	db, err := store.Open(dataDir, store.Options{})
	if err != nil {
		return nil, fmt.Errorf("打开存储: %w", err)
	}
	if err := db.Setup(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("数据库迁移: %w", err)
	}
	authService, err := auth.NewService(auth.ServiceOptions{
		Repo:      auth.NewRepository(db, store.AuthExtras{}),
		Config:    seedAuthConfig(),
		Logger:    discardLogger(),
		Passwords: fastHasher{},
	})
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("构造 auth.Service: %w", err)
	}
	accounts := make([]seedAccount, 0, count)
	for index := 1; index <= count; index++ {
		publicKey, _, keyErr := ed25519.GenerateKey(rand.Reader)
		if keyErr != nil {
			authService.Close()
			_ = db.Close()
			return nil, fmt.Errorf("生成第 %d 个设备密钥: %w", index, keyErr)
		}
		result, authErr := authService.Register(ctx, auth.RegisterRequest{
			Password: "loadtest-Pass-0001",
			Nickname: fmt.Sprintf("LT %04d", index),
			Device: auth.DeviceInput{
				Pubkey:   base64.RawURLEncoding.EncodeToString(publicKey),
				Platform: "windows",
			},
		}, "127.0.0.1")
		if authErr != nil {
			authService.Close()
			_ = db.Close()
			return nil, fmt.Errorf("注册第 %d 个账号失败: code=%s message=%s", index, authErr.Code, authErr.Message)
		}
		accounts = append(accounts, seedAccount{
			Index:     index,
			AccountID: result.AccountID,
			DeviceID:  result.DeviceID,
			Token:     result.Token,
		})
	}
	authService.Close()
	if err := db.Close(); err != nil {
		return nil, fmt.Errorf("关闭存储（账号阶段）: %w", err)
	}

	// ---- 第 2 步：agent（P1-B2 无创建端点，按 schema v3 直接插入行） ----
	if err := insertAgents(ctx, filepath.Join(dataDir, "pod-server.sqlite"), accounts); err != nil {
		return nil, err
	}

	// ---- 第 3 步：dm_agent 会话（复用 domain.ConversationService.Create 的真实用例路径） ----
	db, err = store.Open(dataDir, store.Options{})
	if err != nil {
		return nil, fmt.Errorf("重新打开存储（会话阶段）: %w", err)
	}
	defer func() { _ = db.Close() }()
	repo := store.NewRepo(db)
	conversationService := domain.NewConversationService(repo, repo)
	for index := range accounts {
		conversation, created, createErr := conversationService.Create(ctx,
			domain.Identity{
				AccountID: accounts[index].AccountID,
				DeviceID:  accounts[index].DeviceID,
				Role:      domain.RoleApp,
			},
			domain.CreateConversationInput{
				Type:    domain.ConversationDMAgent,
				AgentID: accounts[index].AgentID,
			})
		if createErr != nil {
			return nil, fmt.Errorf("创建第 %d 个 dm_agent 会话失败: %w", index+1, createErr)
		}
		if !created {
			return nil, fmt.Errorf("第 %d 个 dm_agent 会话已存在（dataDir 非空？）", index+1)
		}
		accounts[index].ConversationID = conversation.ConversationID
	}
	if err := db.Close(); err != nil {
		return nil, fmt.Errorf("关闭存储（会话阶段）: %w", err)
	}
	return &seedFile{Version: seedVersion, Accounts: accounts}, nil
}

// seedAuthConfig 返回造数用的认证配置：注册门禁全开、账号数不限，限流阈值放大到不会拦截 500 个账号。
//
// 说明：注册限流阈值本身是 S4 §4.2 的进程内冻结默认值，auth.ConfigFrom 不提供覆盖；
// 这里直接在构造 Service 时注入（工具侧，与线上二进制行为无关）。
func seedAuthConfig() auth.Config {
	const huge = 1_000_000
	return auth.Config{
		RegistrationMode:     config.ModeOpen,
		MaxAccounts:          0,
		MaxDevicesPerAccount: config.DefaultMaxDevicesPerAccount,
		NonceTTL:             time.Duration(config.DefaultNonceTTLMs) * time.Millisecond,
		RateLimits: auth.RateLimits{
			RegisterIP:           huge,
			RegisterIPWindow:     time.Hour,
			RegisterGlobal:       huge,
			RegisterGlobalWindow: time.Hour,
		},
	}
}

// insertAgents 直接向 agents 表插入 a1..aN（owner=对应账号，visibility=private），
// 并为每个账号插入 h{n} harness 与一条 attached 的 agent_attachments，
// 使压测发送路径能通过服务端的「agent 必须 attach」校验（dm_agent 会话）。
//
// 这里用独立连接打开同一 SQLite 文件：store 包只暴露受限查询面，没有 agent 写路径；
// 驱动名 "sqlite" 由 store 的 import 注册（链接期已包含 modernc.org/sqlite）。
func insertAgents(ctx context.Context, dbPath string, accounts []seedAccount) error {
	raw, err := sql.Open("sqlite", "file:"+filepath.ToSlash(dbPath)+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(1)")
	if err != nil {
		return fmt.Errorf("打开 agents 写入连接: %w", err)
	}
	defer func() { _ = raw.Close() }()
	tx, err := raw.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("开始 agents 事务: %w", err)
	}
	now := time.Now().UnixMilli()
	for index := range accounts {
		agentID := fmt.Sprintf("a%d", index+1)
		_, execErr := tx.ExecContext(ctx, `
INSERT INTO agents (id, owner_account_id, name, avatar, visibility, created_at, updated_at, deleted_at)
VALUES (?, ?, ?, '', 'private', ?, ?, NULL)`,
			agentID, accounts[index].AccountID, fmt.Sprintf("agent-%04d", index+1), now, now)
		if execErr != nil {
			_ = tx.Rollback()
			return fmt.Errorf("插入第 %d 个 agent: %w", index+1, execErr)
		}
		accounts[index].AgentID = agentID

		harnessID := fmt.Sprintf("h%d", index+1)
		_, execErr = tx.ExecContext(ctx, `
INSERT INTO harnesses (id, account_id, device_id, type, name, version, capabilities_json, created_at, last_seen_at, revoked_at)
VALUES (?, ?, ?, 'dsh', ?, '0.1.0', '{}', ?, ?, NULL)`,
			harnessID, accounts[index].AccountID, accounts[index].DeviceID, fmt.Sprintf("lt-harness-%04d", index+1), now, now)
		if execErr != nil {
			_ = tx.Rollback()
			return fmt.Errorf("插入第 %d 个 harness: %w", index+1, execErr)
		}
		_, execErr = tx.ExecContext(ctx, `
INSERT INTO agent_attachments (agent_id, harness_id, status, attached_at)
VALUES (?, ?, 'attached', ?)`, agentID, harnessID, now)
		if execErr != nil {
			_ = tx.Rollback()
			return fmt.Errorf("attach 第 %d 个 agent: %w", index+1, execErr)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("提交 agents 事务: %w", err)
	}
	// 号段与 schema 种子保持一致（当前无 agent 写路径，纯属数据卫生）。
	_, _ = raw.ExecContext(ctx, `UPDATE id_sequences SET next_value = ? WHERE name = 'agent' AND next_value <= ?`,
		len(accounts)+1, len(accounts))
	_, _ = raw.ExecContext(ctx, `UPDATE id_sequences SET next_value = ? WHERE name = 'harness' AND next_value <= ?`,
		len(accounts)+1, len(accounts))
	return nil
}

// discardLogger 返回丢弃全部输出的 slog.Logger（造数阶段不需要噪声日志）。
func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}
