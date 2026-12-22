// 本文件实现 §loadtest unread-seed§：为「GET /conversations 未读红点」压测构造
// 隔离数据目录中的临时数据集（不接触正式 dataDir，不改业务代码）。
//
// 形状：A 个账号 × D 台 app 设备 = 客户端；每账号 C 个 dm_agent 会话、每会话 M 条 agent 消息。
// 每个设备对每个会话有一条 cursor：
//   - §all-read§：readSeq = lastSeq（未读红点为 0，走「没有未读行」路径）
//   - §many-unread§：readSeq = 0（每页每条会话需要精确 COUNT M 条）
// 账号由 auth.Service.Register 真实事务路径建立（压测工具内放宽注册限流并使用 fastHasher）；
// 其余设备/token/agent/会话/消息/cursor 直接写入同一 SQLite 文件，只为读路径构造数据，
// 不改变服务端业务语义。运行中的服务端不会使用这份代码。

package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"pod-server-go/internal/auth"
	"pod-server-go/internal/store"
)

const unreadSeedVersion = 1

const (
	unreadStateAllRead    = "all-read"
	unreadStateManyUnread = "many-unread"
)

// unreadSeedConfig 描述本数据集的形状与 cursor 状态，写入 seed JSON 供 unread-run 验证。
type unreadSeedConfig struct {
	Accounts                int    `json:"accounts"`
	DevicesPerAccount       int    `json:"devicesPerAccount"`
	Clients                 int    `json:"clients"`
	ConversationsPerAccount int    `json:"conversationsPerAccount"`
	MessagesPerConversation int    `json:"messagesPerConversation"`
	CursorState             string `json:"cursorState"`
}

type unreadSeedClient struct {
	Index        int    `json:"index"`
	AccountIndex int    `json:"accountIndex"`
	DeviceIndex  int    `json:"deviceIndex"`
	AccountID    string `json:"accountId"`
	DeviceID     string `json:"deviceId"`
	Token        string `json:"token"`
}

type unreadSeedFile struct {
	Version     int                `json:"version"`
	GeneratedAt string             `json:"generatedAt"`
	Config      unreadSeedConfig   `json:"config"`
	Clients     []unreadSeedClient `json:"clients"`
}

func unreadSeedCmd(args []string) int {
	flags := flag.NewFlagSet("unread-seed", flag.ContinueOnError)
	dataDir := flags.String("data-dir", "", "独立的临时数据目录（必须为空；不会触碰正式 dataDir）")
	accounts := flags.Int("accounts", 50, "账号数")
	devices := flags.Int("devices-per-account", 10, "每账号 app 设备数（账号×设备=并发客户端）")
	conversations := flags.Int("conversations-per-account", 100, "每账号 dm_agent 会话数")
	messages := flags.Int("messages-per-conversation", 100, "每会话 agent 消息数（many-unread 时全未读）")
	state := flags.String("state", unreadStateManyUnread, "cursor 状态：all-read 或 many-unread")
	out := flags.String("out", "unread-seed.json", "seed JSON 输出路径")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if *dataDir == "" || *out == "" || *accounts <= 0 || *devices <= 0 || *conversations <= 0 || *messages <= 0 {
		fmt.Fprintln(os.Stderr, "unread-seed: -data-dir、-out 必填；accounts/devices/conversations/messages 必须 > 0")
		flags.Usage()
		return 2
	}
	if *state != unreadStateAllRead && *state != unreadStateManyUnread {
		fmt.Fprintf(os.Stderr, "unread-seed: -state 必须是 %s 或 %s\n", unreadStateAllRead, unreadStateManyUnread)
		return 2
	}
	cfg := unreadSeedConfig{
		Accounts: *accounts, DevicesPerAccount: *devices, Clients: *accounts * *devices,
		ConversationsPerAccount: *conversations, MessagesPerConversation: *messages, CursorState: *state,
	}
	started := time.Now()
	seed, err := buildUnreadSeed(context.Background(), *dataDir, cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "unread-seed 失败: %v\n", err)
		return 1
	}
	seed.GeneratedAt = time.Now().UTC().Format(time.RFC3339)
	raw, err := json.MarshalIndent(seed, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "unread-seed: 序列化 seed JSON: %v\n", err)
		return 1
	}
	raw = append(raw, '\n')
	if err := os.WriteFile(*out, raw, 0o600); err != nil {
		fmt.Fprintf(os.Stderr, "unread-seed: 写入 %s: %v\n", *out, err)
		return 1
	}
	fmt.Printf("unread-seed: accounts=%d devices/account=%d clients=%d conversations/account=%d messages/conversation=%d state=%s → %s（耗时 %d ms）\n",
		cfg.Accounts, cfg.DevicesPerAccount, cfg.Clients, cfg.ConversationsPerAccount, cfg.MessagesPerConversation, cfg.CursorState, *out, time.Since(started).Milliseconds())
	return 0
}

// buildUnreadSeed 依次：真实注册账号/首设备 → 追加同账号设备与 token → 直写 agent/会话/消息/cursor。
func buildUnreadSeed(ctx context.Context, dataDir string, cfg unreadSeedConfig) (*unreadSeedFile, error) {
	dataDir = filepath.Clean(dataDir)
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("创建 dataDir %s: %w", dataDir, err)
	}
	if entries, err := os.ReadDir(dataDir); err != nil {
		return nil, fmt.Errorf("读取 dataDir: %w", err)
	} else if len(entries) != 0 {
		return nil, fmt.Errorf("dataDir 非空，拒绝覆盖: %s", dataDir)
	}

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

	byAccount := make([][]unreadSeedClient, cfg.Accounts)
	for ai := 0; ai < cfg.Accounts; ai++ {
		publicKey, _, keyErr := ed25519.GenerateKey(rand.Reader)
		if keyErr != nil {
			authService.Close()
			_ = db.Close()
			return nil, fmt.Errorf("生成第 %d 个账号的首设备密钥: %w", ai+1, keyErr)
		}
		recoveryPublicKey, recoveryPrivateKey, recoveryErr := ed25519.GenerateKey(rand.Reader)
		if recoveryErr != nil {
			authService.Close()
			_ = db.Close()
			return nil, fmt.Errorf("生成第 %d 个账号的恢复密钥: %w", ai+1, recoveryErr)
		}
		recoveryPubkey := auth.EncodePublicKey(recoveryPublicKey)
		proofAt := time.Now().UnixMilli()
		recoveryProof := auth.EncodeSignature(ed25519.Sign(recoveryPrivateKey, []byte(auth.CanonicalRecoveryProof(recoveryPubkey, proofAt))))
		result, authErr := authService.Register(ctx, auth.RegisterRequest{
			Password: "loadtest-Pass-0001",
			Nickname: fmt.Sprintf("LT %04d", ai+1),
			Device: auth.DeviceInput{
				Pubkey:   base64.RawURLEncoding.EncodeToString(publicKey),
				Platform: "windows",
			},
			RecoveryPubkey: recoveryPubkey,
			RecoveryProof:  auth.RecoveryProofInput{At: proofAt, Signature: recoveryProof},
		}, "loadtest-seed")
		if authErr != nil {
			authService.Close()
			_ = db.Close()
			return nil, fmt.Errorf("注册第 %d 个账号失败: code=%s message=%s", ai+1, authErr.Code, authErr.Message)
		}
		byAccount[ai] = append(byAccount[ai], unreadSeedClient{
			AccountIndex: ai, DeviceIndex: 0,
			AccountID: result.AccountID, DeviceID: result.DeviceID, Token: result.Token,
		})
	}

	now := time.Now().UnixMilli()
	for ai := 0; ai < cfg.Accounts; ai++ {
		for di := 1; di < cfg.DevicesPerAccount; di++ {
			publicKey, _, keyErr := ed25519.GenerateKey(rand.Reader)
			if keyErr != nil {
				authService.Close()
				_ = db.Close()
				return nil, fmt.Errorf("生成账号 %d 第 %d 台设备密钥: %w", ai+1, di+1, keyErr)
			}
			pubkey := base64.RawURLEncoding.EncodeToString(publicKey)
			digestSum := sha256.Sum256(publicKey)
			fingerprint := hex.EncodeToString(digestSum[:8])
			tokenBytes := make([]byte, 32)
			if _, err := rand.Read(tokenBytes); err != nil {
				authService.Close()
				_ = db.Close()
				return nil, fmt.Errorf("生成设备 token: %w", err)
			}
			token := base64.RawURLEncoding.EncodeToString(tokenBytes)
			client := unreadSeedClient{
				AccountIndex: ai, DeviceIndex: di,
				AccountID: byAccount[ai][0].AccountID, Token: token,
			}
			txErr := db.WithinTx(ctx, func(tx *store.Tx) error {
				deviceID, err := store.NextID(ctx, tx, store.SeqDevice, now)
				if err != nil {
					return err
				}
				platform := "windows"
				if err := store.CreateDevice(ctx, tx, &store.Device{
					ID: deviceID, AccountID: client.AccountID, Pubkey: pubkey,
					Fingerprint: fingerprint, Name: fmt.Sprintf("lt-%02d-%02d", ai+1, di+1),
					Platform: &platform, CreatedAt: now,
				}); err != nil {
					return err
				}
				if err := store.AddDeviceRole(ctx, tx, deviceID, store.TokenRoleApp, now); err != nil {
					return err
				}
				if err := store.InsertToken(ctx, tx, &store.Token{
					AccountID: client.AccountID, DeviceID: deviceID, Role: store.TokenRoleApp,
					Digest: auth.TokenDigest(token), CreatedAt: now,
				}); err != nil {
					return err
				}
				client.DeviceID = deviceID
				return nil
			})
			if txErr != nil {
				authService.Close()
				_ = db.Close()
				return nil, fmt.Errorf("创建账号 %d 第 %d 台设备/token: %w", ai+1, di+1, txErr)
			}
			byAccount[ai] = append(byAccount[ai], client)
		}
	}
	authService.Close()

	seed := &unreadSeedFile{Version: unreadSeedVersion, Config: cfg}
	for ai := 0; ai < cfg.Accounts; ai++ {
		for di := 0; di < len(byAccount[ai]); di++ {
			client := byAccount[ai][di]
			client.Index = len(seed.Clients) + 1
			seed.Clients = append(seed.Clients, client)
		}
	}
	if err := db.Close(); err != nil {
		return nil, fmt.Errorf("关闭存储（bulk 写入前）: %w", err)
	}

	dbPath := filepath.Join(dataDir, "pod-server.sqlite")
	if err := seedUnreadRows(ctx, dbPath, seed, byAccount); err != nil {
		return nil, err
	}
	return seed, nil
}

// seedUnreadRows 以单事务批量写入 agent/会话/成员/消息/cursor。
// IDs 是合成值（无需后续业务写入继续分配序列）；所有 messageId 满足 m{数字}，且全局唯一。
func seedUnreadRows(ctx context.Context, dbPath string, seed *unreadSeedFile, byAccount [][]unreadSeedClient) error {
	raw, err := sql.Open("sqlite", "file:"+filepath.ToSlash(dbPath)+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(1)")
	if err != nil {
		return fmt.Errorf("打开 bulk 写入连接: %w", err)
	}
	defer func() { _ = raw.Close() }()
	raw.SetMaxOpenConns(1)

	tx, err := raw.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("开始 bulk 写入事务: %w", err)
	}
	rollback := func(e error) error { _ = tx.Rollback(); return e }
	defer func() { _ = tx.Rollback() }()

	agentStmt, err := tx.PrepareContext(ctx, `INSERT INTO agents (id, owner_account_id, name, avatar, visibility, created_at, updated_at, deleted_at) VALUES (?, ?, ?, '', 'private', ?, ?, NULL)`)
	if err != nil {
		return rollback(fmt.Errorf("准备 agent 插入: %w", err))
	}
	defer agentStmt.Close()
	convStmt, err := tx.PrepareContext(ctx, `INSERT INTO conversations (id, type, dm_key, title, avatar, created_by, created_at, last_seq, last_message_at, deleted_at) VALUES (?, 'dm_agent', ?, ?, '', ?, ?, ?, ?, NULL)`)
	if err != nil {
		return rollback(fmt.Errorf("准备 conversation 插入: %w", err))
	}
	defer convStmt.Close()
	memberStmt, err := tx.PrepareContext(ctx, `INSERT INTO conversation_members (conversation_id, member_kind, member_id, role, joined_at, invited_by, left_at) VALUES (?, ?, ?, 'member', ?, NULL, NULL)`)
	if err != nil {
		return rollback(fmt.Errorf("准备 member 插入: %w", err))
	}
	defer memberStmt.Close()
	msgStmt, err := tx.PrepareContext(ctx, `INSERT INTO messages (conversation_id, seq, message_id, sender_kind, sender_id, sender_name, text, at, attachments_json, mentions_json) VALUES (?, ?, ?, 'agent', ?, ?, ?, ?, '[]', '[]')`)
	if err != nil {
		return rollback(fmt.Errorf("准备 message 插入: %w", err))
	}
	defer msgStmt.Close()
	cursorStmt, err := tx.PrepareContext(ctx, `INSERT INTO cursors (account_id, device_id, conversation_id, seq, updated_at) VALUES (?, ?, ?, ?, ?)`)
	if err != nil {
		return rollback(fmt.Errorf("准备 cursor 插入: %w", err))
	}
	defer cursorStmt.Close()

	base := time.Now().UnixMilli()
	createdAt := base - 10_000_000
	const agentNamePrefix = "Load Agent "
	var globalConv, globalMsg int64
	convsByAccount := make([][]string, len(byAccount))

	for ai := 0; ai < seed.Config.Accounts; ai++ {
		accountID := byAccount[ai][0].AccountID
		for ci := 0; ci < seed.Config.ConversationsPerAccount; ci++ {
			globalConv++
			conversationID := fmt.Sprintf("c%d", globalConv)
			agentID := fmt.Sprintf("a%d", globalConv)
			agentName := fmt.Sprintf("%s%d", agentNamePrefix, globalConv)
			// updatedAt = base + (ci*A + ai)*1s；同一排序桶里各账号均匀分布，
			// 让每个账号的前 50 条都要扫过约 50×A 条全局索引项（真实多账号负载）。
			order := int64(ci*seed.Config.Accounts + ai)
			lastAt := base + order*1000
			title := fmt.Sprintf("Load Agent %d", globalConv)
			if _, err := agentStmt.ExecContext(ctx, agentID, accountID, agentName, createdAt, createdAt); err != nil {
				return rollback(fmt.Errorf("插入 agent %s: %w", agentID, err))
			}
			if _, err := convStmt.ExecContext(ctx, conversationID, accountID+":"+agentID, title, accountID, createdAt, seed.Config.MessagesPerConversation, lastAt); err != nil {
				return rollback(fmt.Errorf("插入 conversation %s: %w", conversationID, err))
			}
			if _, err := memberStmt.ExecContext(ctx, conversationID, "account", accountID, createdAt); err != nil {
				return rollback(fmt.Errorf("插入 account member: %w", err))
			}
			if _, err := memberStmt.ExecContext(ctx, conversationID, "agent", agentID, createdAt); err != nil {
				return rollback(fmt.Errorf("插入 agent member: %w", err))
			}
			for seq := 1; seq <= seed.Config.MessagesPerConversation; seq++ {
				globalMsg++
				msgID := fmt.Sprintf("m%d", globalMsg)
				at := lastAt - int64(seed.Config.MessagesPerConversation-seq)*1000
				if _, err := msgStmt.ExecContext(ctx, conversationID, seq, msgID, agentID, agentName, "loadtest unread payload", at); err != nil {
					return rollback(fmt.Errorf("插入 message %s: %w", msgID, err))
				}
			}
			convsByAccount[ai] = append(convsByAccount[ai], conversationID)
		}
	}

	readSeqForState := int64(0)
	if seed.Config.CursorState == unreadStateAllRead {
		readSeqForState = int64(seed.Config.MessagesPerConversation)
	}
	for ai := 0; ai < seed.Config.Accounts; ai++ {
		accountID := byAccount[ai][0].AccountID
		for _, c := range byAccount[ai] {
			for _, conversationID := range convsByAccount[ai] {
				if _, err := cursorStmt.ExecContext(ctx, accountID, c.DeviceID, conversationID, readSeqForState, base); err != nil {
					return rollback(fmt.Errorf("插入 cursor: %w", err))
				}
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return rollback(fmt.Errorf("提交 bulk 写入: %w", err))
	}
	if _, err := raw.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
		return fmt.Errorf("bulk 写入后 WAL checkpoint: %w", err)
	}
	// 做一次轻量完整性/计数核对，防止静默造出空/错位数据集。
	var gotConv, gotMsg, gotCursor int64
	if err := raw.QueryRowContext(ctx, "SELECT count(*) FROM conversations").Scan(&gotConv); err != nil {
		return err
	}
	if err := raw.QueryRowContext(ctx, "SELECT count(*) FROM messages").Scan(&gotMsg); err != nil {
		return err
	}
	if err := raw.QueryRowContext(ctx, "SELECT count(*) FROM cursors").Scan(&gotCursor); err != nil {
		return err
	}
	if gotConv != globalConv || gotMsg != globalMsg || gotCursor != int64(seed.Config.Clients*seed.Config.ConversationsPerAccount) {
		return fmt.Errorf("seed 计数不符: conv=%d/%d msg=%d/%d cursor=%d/%d", gotConv, globalConv, gotMsg, globalMsg, gotCursor, seed.Config.Clients*seed.Config.ConversationsPerAccount)
	}
	return nil
}
