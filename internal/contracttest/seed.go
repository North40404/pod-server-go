package contracttest

import (
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"pod-server-go/internal/auth"
	"pod-server-go/internal/config"
	"pod-server-go/internal/domain"
)

// SeedDoc 是 seed/base.json 的只读视图（原始 JSON + 版本信息）。
type SeedDoc struct {
	// Rel 是相对路径（恒为 seed/base.json）。
	Rel string
	// Version 是 fixturesVersion。
	Version string
	// Raw 是原始 JSON 对象。
	Raw map[string]any
	// Rev 是账结构版本初值（seed.rev，100）。
	Rev int64
	// IDSequences 是各号段已分配最大值。
	IDSequences map[string]int64
}

// parseSeed 解析 seed 文档。
func parseSeed(rel string, doc map[string]any) (*SeedDoc, error) {
	if rel != "seed/base.json" {
		return nil, fmt.Errorf("seed 位置非法: %s（应为 seed/base.json）", rel)
	}
	seed := &SeedDoc{Rel: rel, Version: getString(doc, "fixturesVersion"), Raw: doc}
	seed.Rev, _ = asInt(doc["rev"])
	seed.IDSequences = make(map[string]int64)
	if sequences := getMap(doc, "idSequences"); sequences != nil {
		for name, value := range sequences {
			number, _ := asInt(value)
			seed.IDSequences[seedSequenceDBName(name)] = number
		}
	}
	return seed, nil
}

// seedSequenceDBName 把 seed 号段名映射到 DB id_sequences.name（friendRequest → friend_request）。
func seedSequenceDBName(name string) string {
	switch name {
	case "friendRequest":
		return "friend_request"
	default:
		return name
	}
}

// seedID 从 seed 对象取字符串 ID。
func seedID(object map[string]any, key string) string { return getString(object, key) }

// seedMS 从 seed 对象取毫秒时间（$now 已展开为 int64）。
func seedMS(object map[string]any, key string) int64 {
	number, _ := asInt(object[key])
	return number
}

// SeedDatabase 在全新库上按 seed/base.json 的 arrays 顺序载入数据（测试专用直插 SQL）。
//
// 顺序（fixtures README §6）：accounts → devices → tokens → socialPrivacy → friendships →
// harnesses → agents(+attachments) → conversations(+members) → messages → cursors → revs/idSequences。
func SeedDatabase(rawDB *sql.DB, seed *SeedDoc, now int64) error {
	ctx := context.Background()
	tx, err := rawDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("seed: 开启事务: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	exec := func(query string, args ...any) error {
		if _, execErr := tx.ExecContext(ctx, query, args...); execErr != nil {
			return fmt.Errorf("seed: %w（%s）", execErr, firstLine(query))
		}
		return nil
	}
	// seed 内所有时间均为 $now 相对毫秒：载入前统一展开。
	doc, _ := ExpandSeedValue(now, seed.Raw).(map[string]any)
	if doc == nil {
		return fmt.Errorf("seed: 展开文档失败")
	}

	for _, item := range getSlice(doc, "accounts") {
		account, ok := item.(map[string]any)
		if !ok {
			continue
		}
		// v0.4 §9.2：活动账号必须有 recovery_pubkey（schema v4 CHECK）；seed 不再有恢复码。
		recoveryPubkey := seedID(account, "recoveryPubkey")
		if recoveryPubkey == "" {
			return fmt.Errorf("seed: 账号 %s 缺少 recoveryPubkey（v0.4 §9.2）", seedID(account, "accountId"))
		}
		if err := exec(`INSERT INTO accounts (id, nickname, avatar, recovery_pubkey, created_at)
VALUES (?, ?, ?, ?, ?)`, seedID(account, "accountId"),
			seedID(account, "nickname"), seedID(account, "avatar"), recoveryPubkey,
			seedMS(account, "createdAt")); err != nil {
			return err
		}
	}

	for _, item := range getSlice(doc, "devices") {
		device, ok := item.(map[string]any)
		if !ok {
			continue
		}
		var lastSeen any
		if value := seedMS(device, "lastSeenAt"); value != 0 {
			lastSeen = value
		}
		var platform any
		if text := seedID(device, "platform"); text != "" {
			platform = text
		}
		var revokedAt any
		if value := seedMS(device, "revokedAt"); value != 0 {
			revokedAt = value
		}
		fingerprint := seedID(device, "fingerprint")
		if fingerprint == "" {
			return fmt.Errorf("seed: 设备 %s 缺少 fingerprint（v0.4 §9.2）", seedID(device, "deviceId"))
		}
		if err := exec(`INSERT INTO devices (id, account_id, pubkey, fingerprint, name, platform, created_at, last_seen_at, revoked_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`, seedID(device, "deviceId"), seedID(device, "accountId"),
			seedID(device, "pubkey"), fingerprint, seedID(device, "name"), platform,
			seedMS(device, "createdAt"), lastSeen, revokedAt); err != nil {
			return err
		}
		// v0.4 §9.2：设备=身份、角色=授权；seed 用 roles 数组声明 device_roles。
		roles := stringSlice(getSlice(device, "roles"))
		if len(roles) == 0 {
			return fmt.Errorf("seed: 设备 %s 缺少 roles（v0.4 §9.2）", seedID(device, "deviceId"))
		}
		for _, role := range roles {
			if err := exec(`INSERT INTO device_roles (device_id, role, created_at) VALUES (?, ?, ?)`,
				seedID(device, "deviceId"), role, seedMS(device, "createdAt")); err != nil {
				return err
			}
		}
	}

	for _, item := range getSlice(doc, "tokens") {
		token, ok := item.(map[string]any)
		if !ok {
			continue
		}
		plain := seedID(token, "token")
		if err := exec(`INSERT INTO tokens (account_id, device_id, role, digest, created_at)
VALUES (?, ?, ?, ?, ?)`, seedID(token, "accountId"), seedID(token, "deviceId"),
			seedID(token, "role"), auth.TokenDigest(plain), now); err != nil {
			return err
		}
	}

	for _, item := range getSlice(doc, "socialPrivacy") {
		privacy, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if err := exec(`INSERT INTO social_privacy (account_id, friend_request_policy, presence_visibility, updated_at)
VALUES (?, ?, ?, ?)`, seedID(privacy, "accountId"), seedID(privacy, "friendRequestPolicy"),
			seedID(privacy, "presenceVisibility"), now); err != nil {
			return err
		}
	}

	for _, item := range getSlice(doc, "friendships") {
		friendship, ok := item.(map[string]any)
		if !ok {
			continue
		}
		a, b := seedID(friendship, "aAccount"), seedID(friendship, "bAccount")
		if a > b {
			a, b = b, a
		}
		var blockedBy any
		if text := seedID(friendship, "blockedBy"); text != "" {
			blockedBy = text
		}
		createdAt := seedMS(friendship, "createdAt")
		if err := exec(`INSERT INTO friendships (a_account_id, b_account_id, status, blocked_by_account_id, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?)`, a, b, seedID(friendship, "status"), blockedBy, createdAt, createdAt); err != nil {
			return err
		}
	}

	for _, item := range getSlice(doc, "harnesses") {
		harness, ok := item.(map[string]any)
		if !ok {
			continue
		}
		capabilities := getMap(harness, "capabilities")
		capabilitiesJSON := []byte("{}")
		if capabilities != nil {
			encoded, marshalErr := json.Marshal(capabilities)
			if marshalErr != nil {
				return fmt.Errorf("seed: harness 能力序列化: %w", marshalErr)
			}
			capabilitiesJSON = encoded
		}
		var lastSeen any
		if value := seedMS(harness, "lastSeenAt"); value != 0 {
			lastSeen = value
		}
		if err := exec(`INSERT INTO harnesses (id, account_id, device_id, type, name, version, capabilities_json, created_at, last_seen_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`, seedID(harness, "harnessId"), seedID(harness, "accountId"),
			seedID(harness, "deviceId"), seedID(harness, "type"), seedID(harness, "name"),
			seedID(harness, "version"), string(capabilitiesJSON), seedMS(harness, "createdAt"), lastSeen); err != nil {
			return err
		}
	}

	for _, item := range getSlice(doc, "agents") {
		agent, ok := item.(map[string]any)
		if !ok {
			continue
		}
		var deletedAt any
		if value := seedMS(agent, "deletedAt"); value != 0 {
			deletedAt = value
		}
		createdAt := seedMS(agent, "createdAt")
		if err := exec(`INSERT INTO agents (id, owner_account_id, name, avatar, visibility, created_at, updated_at, deleted_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, seedID(agent, "agentId"), seedID(agent, "ownerAccountId"),
			seedID(agent, "name"), seedID(agent, "avatar"), seedID(agent, "visibility"),
			createdAt, createdAt, deletedAt); err != nil {
			return err
		}
		if attachment := getMap(agent, "attachment"); attachment != nil {
			var detachedAt any
			status := seedID(attachment, "status")
			if status == "detached" {
				detachedAt = seedMS(attachment, "attachedAt")
			}
			if err := exec(`INSERT INTO agent_attachments (agent_id, harness_id, status, attached_at, detached_at)
VALUES (?, ?, ?, ?, ?)`, seedID(agent, "agentId"), seedID(attachment, "harnessId"),
				status, seedMS(attachment, "attachedAt"), detachedAt); err != nil {
				return err
			}
		}
	}

	for _, item := range getSlice(doc, "conversations") {
		conversation, ok := item.(map[string]any)
		if !ok {
			continue
		}
		conversationID := seedID(conversation, "conversationId")
		conversationType := seedID(conversation, "type")
		createdAt := seedMS(conversation, "createdAt")
		lastSeq, _ := asInt(conversation["lastSeq"])
		var lastMessageAt any
		if lastSeq > 0 {
			lastMessageAt = seedMS(conversation, "updatedAt")
		}
		dmKey := any(nil)
		switch conversationType {
		case "dm_user":
			accounts := make([]string, 0, 2)
			for _, memberItem := range getSlice(conversation, "members") {
				member, memberOK := memberItem.(map[string]any)
				if !memberOK || seedID(member, "kind") != "account" {
					continue
				}
				accounts = append(accounts, seedID(member, "id"))
			}
			if len(accounts) == 2 {
				if accounts[0] > accounts[1] {
					accounts[0], accounts[1] = accounts[1], accounts[0]
				}
				dmKey = accounts[0] + ":" + accounts[1]
			}
		case "dm_agent":
			owner := ""
			agentID := ""
			for _, memberItem := range getSlice(conversation, "members") {
				member, memberOK := memberItem.(map[string]any)
				if !memberOK {
					continue
				}
				if seedID(member, "kind") == "account" && owner == "" {
					owner = seedID(member, "id")
				}
				if seedID(member, "kind") == "agent" {
					agentID = seedID(member, "id")
				}
			}
			if owner != "" && agentID != "" {
				dmKey = owner + ":" + agentID
			}
		}
		var createdBy any
		if members := getSlice(conversation, "members"); len(members) > 0 {
			if first, memberOK := members[0].(map[string]any); memberOK && seedID(first, "kind") == "account" {
				createdBy = seedID(first, "id")
			}
		}
		title := seedID(conversation, "title")
		if err := exec(`INSERT INTO conversations (id, type, dm_key, title, avatar, created_by, created_at, last_seq, last_message_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`, conversationID, conversationType, dmKey, title,
			seedID(conversation, "avatar"), createdBy, createdAt, lastSeq, lastMessageAt); err != nil {
			return err
		}
		for _, memberItem := range getSlice(conversation, "members") {
			member, memberOK := memberItem.(map[string]any)
			if !memberOK {
				continue
			}
			if err := exec(`INSERT INTO conversation_members (conversation_id, member_kind, member_id, role, joined_at)
VALUES (?, ?, ?, ?, ?)`, conversationID, seedID(member, "kind"), seedID(member, "id"),
				defaultString(seedID(member, "role"), "member"), seedMS(member, "joinedAt")); err != nil {
				return err
			}
		}
	}

	for _, item := range getSlice(doc, "messages") {
		message, ok := item.(map[string]any)
		if !ok {
			continue
		}
		sender := getMap(message, "sender")
		senderKind := seedID(sender, "kind")
		senderID := seedID(sender, "id")
		senderName := seedID(sender, "name")
		text := seedID(message, "text")
		attachments := "[]"
		if rawAttachments, exists := message["attachments"]; exists {
			if encoded, marshalErr := json.Marshal(rawAttachments); marshalErr == nil {
				attachments = string(encoded)
			}
		}
		mentions := "[]"
		if rawMentions, exists := message["mentions"]; exists {
			if encoded, marshalErr := json.Marshal(rawMentions); marshalErr == nil {
				mentions = string(encoded)
			}
		}
		seq, _ := asInt(message["seq"])
		if err := exec(`INSERT INTO messages (conversation_id, seq, message_id, sender_kind, sender_id, sender_name, text, at, attachments_json, mentions_json)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, seedID(message, "conversationId"), seq,
			seedID(message, "messageId"), senderKind, senderID, senderName, text,
			seedMS(message, "at"), attachments, mentions); err != nil {
			return err
		}
	}

	for _, item := range getSlice(doc, "cursors") {
		cursor, ok := item.(map[string]any)
		if !ok {
			continue
		}
		readSeq, _ := asInt(cursor["readSeq"])
		if err := exec(`INSERT INTO cursors (account_id, device_id, conversation_id, seq, updated_at)
VALUES (?, ?, ?, ?, ?)`, seedID(cursor, "accountId"), seedID(cursor, "deviceId"),
			seedID(cursor, "conversationId"), readSeq, now); err != nil {
			return err
		}
	}

	if _, err := tx.ExecContext(ctx, `UPDATE revs SET value = ?, updated_at = ? WHERE name = 'global'`, seed.Rev, now); err != nil {
		return fmt.Errorf("seed: 更新 rev: %w", err)
	}
	for name, value := range seed.IDSequences {
		if _, err := tx.ExecContext(ctx, `UPDATE id_sequences SET next_value = ?, updated_at = ? WHERE name = ?`, value+1, now, name); err != nil {
			return fmt.Errorf("seed: 更新号段 %s: %w", name, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("seed: 提交: %w", err)
	}
	return nil
}

// defaultString 返回非空字符串或默认值。
func defaultString(value, fallback string) string {
	if strings.TrimSpace(value) == "" {
		return fallback
	}
	return value
}

// firstLine 截取 SQL 首行（错误信息可读性）。
func firstLine(query string) string {
	if index := strings.IndexByte(query, '\n'); index >= 0 {
		return query[:index]
	}
	return query
}

// domainRateLimits 返回 domain 默认发送限流阈值（与 MessageService 默认一致）。
func domainRateLimits() domain.RateLimits { return domain.DefaultRateLimits() }

// ------------------------------------------------ setup 动作执行

// setupUndo 是 setup 动作的撤销函数（nil 表示无需撤销）。
type setupUndo func()

// ApplySetup 执行 setup 动作；返回撤销函数、blocked 原因（依赖缺失端点/能力）或错误。
//
// setup 动作语义见 fixtures README §3：可执行则真实执行；requiresTestHook 且无法注入时
// 返回 skipReason（该 case 不做服务器执行，交由 runner 记为 skipped 并说明原因）。
func (e *Env) ApplySetup(setup map[string]any, state *packState) (setupUndo, string, error) {
	if setup == nil {
		return nil, "", nil
	}
	// sse/02 的合成消息 setup（无 action 字段）。
	if synthetic := getMap(setup, "syntheticMessages"); synthetic != nil {
		if err := e.insertSyntheticMessages(synthetic, state); err != nil {
			return nil, "", err
		}
		undo := func() {}
		return undo, "", nil
	}
	action := getString(setup, "action")
	switch action {
	case "config":
		configKeys := getMap(setup, "config")
		if configKeys == nil {
			return nil, "", fmt.Errorf("setup.config 缺少 config 对象")
		}
		previous := e.Cfg
		if err := e.Rebuild(func(cfg *config.Config) { applyConfigKeys(cfg, configKeys) }); err != nil {
			return nil, "", err
		}
		return func() { e.Cfg = previous; _ = e.buildServices() }, "", nil
	case "adminBan":
		accountID := getString(setup, "accountId")
		undo, err := e.banAccount(accountID, state.expand)
		return undo, "", err
	case "fillDeviceLimit":
		undo, err := e.fillDeviceLimit(getString(setup, "accountId"), getInt(setup, "count"), state)
		return undo, "", err
	case "fillDeviceRequests":
		undo, err := e.fillDeviceRequests(getString(setup, "accountId"), getSlice(setup, "pending"))
		return undo, "", err
	case "revokeDevice":
		undo, err := e.revokeDevice(getString(setup, "deviceId"))
		return undo, "", err
	case "removeDeviceRole":
		undo, err := e.removeDeviceRole(getString(setup, "deviceId"), getString(setup, "role"))
		return undo, "", err
	case "fillConnectionLimit":
		undo, err := e.fillConnectionLimit(getString(setup, "accountId"), getInt(setup, "count"), state)
		return undo, "", err
	case "fillAttachmentQuota":
		undo, err := e.fillAttachmentQuota(getString(setup, "accountId"), state)
		return undo, "", err
	case "fillDriveQuota":
		undo, err := e.fillDriveQuota(getString(setup, "accountId"), state)
		return undo, "", err
	case "createPendingAttachments":
		undo, err := e.createPendingAttachments(getString(setup, "accountId"), getInt(setup, "size"), stringSlice(getSlice(setup, "attachmentIds")), state)
		return undo, "", err
	case "createAttachedAttachment":
		undo, err := e.createAttachedAttachment(getString(setup, "accountId"), getString(setup, "attachmentId"), state)
		return undo, "", err
	case "makeConversationReadOnly":
		undo, err := e.makeConversationReadOnly(getString(setup, "conversationId"), state)
		return undo, "", err
	case "seedIdempotencyKey":
		undo, err := e.seedIdempotencyKey(setup, state)
		return undo, "", err
	case "seedPinnedAccount":
		undo, err := e.seedPinnedAccount(setup)
		return undo, "", err
	case "exhaustRateLimit":
		undo, skipReason, err := e.exhaustRateLimit(getString(setup, "scope"), getString(setup, "accountId"), state)
		return undo, skipReason, err
	case "faultInject":
		component := getString(setup, "component")
		if component == "readyz" {
			check := getString(setup, "check")
			e.Readiness.Fail(check, getString(setup, "error"))
			return func() { e.Readiness.Clear() }, "", nil
		}
		return nil, "setup-hook-unavailable: faultInject(" + component + ") 未提供测试钩子", nil
	case "setReadOnlyMode", "setStorageFull":
		return nil, "setup-hook-unavailable: " + action + " 未提供测试钩子", nil
	case "createGroup":
		return nil, "blocked-by-endpoints: setup.createGroup 依赖未实现的群域端点（R2）", nil
	case "createSecondHarness":
		undo, err := e.createSecondHarness(setup, state)
		return undo, "", err
	case "fillHarnesses":
		undo, err := e.fillHarnesses(getString(setup, "accountId"), getInt(setup, "count"), state)
		return undo, "", err
	case "":
		return nil, "", nil
	default:
		return nil, "setup-hook-unavailable: 未知 setup 动作 " + action, nil
	}
}

// configAlias 是 setup.config 的配置类型别名（避免在 seed.go 顶部重复 import）。

// stringSlice 把 JSON 数组转字符串数组。
func stringSlice(items []any) []string {
	result := make([]string, 0, len(items))
	for _, item := range items {
		if text, ok := item.(string); ok {
			result = append(result, text)
		}
	}
	return result
}

// ------------------------------------------------ 直插 SQL 辅助（测试专用缝，见 README）

// execSQL 执行一条写语句。
func (e *Env) execSQL(query string, args ...any) error {
	_, err := e.rawDB.ExecContext(context.Background(), query, args...)
	if err != nil {
		return fmt.Errorf("setup SQL: %w（%s）", err, firstLine(query))
	}
	return nil
}

// banAccount 封禁账号（adminBan）。
func (e *Env) banAccount(accountID string, expand *ExpandContext) (setupUndo, error) {
	if accountID == "" {
		return nil, fmt.Errorf("setup.adminBan 缺少 accountId")
	}
	now := time.Now().UnixMilli()
	if err := e.execSQL(`UPDATE accounts SET banned_at = ? WHERE id = ?`, now, accountID); err != nil {
		return nil, err
	}
	return func() { _ = e.execSQL(`UPDATE accounts SET banned_at = NULL WHERE id = ?`, accountID) }, nil
}

// fillDeviceLimit 插满账号设备数（fillDeviceLimit）。
func (e *Env) fillDeviceLimit(accountID string, count int, state *packState) (setupUndo, error) {
	if count <= 0 {
		count = 10
	}
	var existing int
	if err := e.rawDB.QueryRowContext(context.Background(),
		`SELECT count(*) FROM devices WHERE account_id = ? AND revoked_at IS NULL`, accountID).Scan(&existing); err != nil {
		return nil, fmt.Errorf("setup.fillDeviceLimit 统计设备: %w", err)
	}
	inserted := make([]string, 0, count)
	for index := existing; index < count; index++ {
		deviceID := fmt.Sprintf("d9%02d", index)
		pubkey := fakePubkey(index + 1)
		if err := e.execSQL(`INSERT INTO devices (id, account_id, pubkey, fingerprint, name, created_at)
VALUES (?, ?, ?, ?, ?, ?)`, deviceID, accountID, pubkey, fakeFingerprint(index+1),
			"填充设备", time.Now().UnixMilli()); err != nil {
			return nil, err
		}
		if err := e.execSQL(`INSERT OR IGNORE INTO device_roles (device_id, role, created_at) VALUES (?, 'app', ?)`,
			deviceID, time.Now().UnixMilli()); err != nil {
			return nil, err
		}
		inserted = append(inserted, deviceID)
	}
	return func() {
		for _, deviceID := range inserted {
			_ = e.execSQL(`DELETE FROM devices WHERE id = ? AND account_id = ?`, deviceID, accountID)
		}
	}, nil
}

// fakePubkey 生成 43 字符 base64url 测试公钥（公开测试值，不是真实密钥）。
func fakePubkey(seed int) string {
	return encodeBase64URL(fakePubkeyBytes(seed))
}

// fakePubkeyBytes 生成 32 字节固定测试公钥字节（公开测试值，不是真实密钥）。
func fakePubkeyBytes(seed int) []byte {
	data := make([]byte, 32)
	for index := range data {
		data[index] = byte((seed*31 + index*7) % 256)
	}
	return data
}

// fakeFingerprint 返回 fakePubkeyBytes 的 v0.4 指纹（SHA-256(raw32)[0:8] 小写 16 hex）。
func fakeFingerprint(seed int) string {
	return auth.Fingerprint(ed25519.PublicKey(fakePubkeyBytes(seed)))
}

// fakeToken 生成 43 字符 base64url 测试 token（公开测试值，不是真实凭据）。
func fakeToken(seed int) string {
	data := make([]byte, 32)
	for index := range data {
		data[index] = byte((seed*17 + index*13 + 5) % 256)
	}
	return encodeBase64URL(data)
}

// fillConnectionLimit 建满账号 app SSE 连接（fillConnectionLimit）。
func (e *Env) fillConnectionLimit(accountID string, count int, state *packState) (setupUndo, error) {
	if count <= 0 {
		count = 10
	}
	// 现有 app 设备（seed）：d1/d2；再补足设备与 token，每设备 2 条连接（连接上限 2/设备）。
	devices := []string{}
	rows, err := e.rawDB.QueryContext(context.Background(), `SELECT id FROM devices WHERE account_id = ? AND revoked_at IS NULL ORDER BY id`, accountID)
	if err != nil {
		return nil, fmt.Errorf("setup.fillConnectionLimit 读取设备: %w", err)
	}
	for rows.Next() {
		var deviceID string
		if err := rows.Scan(&deviceID); err != nil {
			_ = rows.Close()
			return nil, err
		}
		devices = append(devices, deviceID)
	}
	_ = rows.Close()
	// 只为有 app token 的设备建连；不足时插入新设备与 token。
	type deviceToken struct{ deviceID, token string }
	pool := make([]deviceToken, 0, len(devices))
	for _, deviceID := range devices {
		var digest string
		err := e.rawDB.QueryRowContext(context.Background(),
			`SELECT digest FROM tokens WHERE account_id = ? AND device_id = ? AND role = 'app' AND revoked_at IS NULL AND superseded_at IS NULL LIMIT 1`,
			accountID, deviceID).Scan(&digest)
		if err != nil {
			continue
		}
		// 反查明文不可行：seed token 由 tokenAliases 提供，这里按设备对应已知别名。
		plain := state.tokenForDevice(deviceID)
		if plain == "" {
			continue
		}
		pool = append(pool, deviceToken{deviceID: deviceID, token: plain})
	}
	insertedDevices := make([]string, 0, 4)
	for index := 0; len(pool)*2 < count; index++ {
		deviceID := fmt.Sprintf("d8%02d", index)
		plain := fakeToken(index + 101)
		if err := e.execSQL(`INSERT INTO devices (id, account_id, pubkey, fingerprint, name, created_at)
VALUES (?, ?, ?, ?, ?, ?)`, deviceID, accountID, fakePubkey(index+50), fakeFingerprint(index+50),
			"连接填充设备", time.Now().UnixMilli()); err != nil {
			return nil, err
		}
		if err := e.execSQL(`INSERT OR IGNORE INTO device_roles (device_id, role, created_at) VALUES (?, 'app', ?)`,
			deviceID, time.Now().UnixMilli()); err != nil {
			return nil, err
		}
		if err := e.execSQL(`INSERT INTO tokens (account_id, device_id, role, digest, created_at)
VALUES (?, ?, 'app', ?, ?)`, accountID, deviceID, auth.TokenDigest(plain), time.Now().UnixMilli()); err != nil {
			return nil, err
		}
		insertedDevices = append(insertedDevices, deviceID)
		pool = append(pool, deviceToken{deviceID: deviceID, token: plain})
	}
	listeners := make([]*sseListener, 0, count)
	for _, entry := range pool {
		if len(listeners) >= count {
			break
		}
		for repeat := 0; repeat < 2 && len(listeners) < count; repeat++ {
			listener, err := e.startSSEListener(entry.token)
			if err != nil {
				for _, opened := range listeners {
					opened.close()
				}
				return nil, fmt.Errorf("setup.fillConnectionLimit 建连: %w", err)
			}
			listeners = append(listeners, listener)
		}
	}
	// 等待连接注册完成（hello 到达即注册完成）。
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		ready := true
		for _, listener := range listeners {
			if len(listener.frames()) == 0 {
				ready = false
				break
			}
		}
		if ready {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if stats := e.Hub.Stats(); stats.Connections < count {
		details := fmt.Sprintf("hub=%+v closed=%v", stats, e.Hub.Closed())
		for index, listener := range listeners {
			if index >= 10 {
				break
			}
			frames, closed := listener.conn.snapshot()
			details += fmt.Sprintf(" L%d(frames=%d,closed=%v)", index, len(frames), closed)
		}
		for _, listener := range listeners {
			listener.close()
		}
		return nil, fmt.Errorf("setup.fillConnectionLimit: 仅建立 %d/%d 条 SSE 连接（%s）", stats.Connections, count, details)
	}
	return func() {
		for _, listener := range listeners {
			listener.close()
		}
		for _, deviceID := range insertedDevices {
			_ = e.execSQL(`DELETE FROM tokens WHERE device_id = ?`, deviceID)
			_ = e.execSQL(`DELETE FROM devices WHERE id = ?`, deviceID)
		}
		time.Sleep(20 * time.Millisecond)
	}, nil
}

// fillAttachmentQuota 用一行满配额附件把账号聊天附件配额填满。
func (e *Env) fillAttachmentQuota(accountID string, state *packState) (setupUndo, error) {
	var quota int64 = e.Cfg.Limits.AttachmentQuotaBytes
	fileID := "f1000000000000000000000000000001"
	now := e.Clock.Millis()
	if err := e.execSQL(`INSERT INTO files (id, owner_account_id, name, size, mime, storage_area, ref_count, created_at, expires_at, deleted_at)
VALUES (?, ?, ?, ?, ?, 'permanent', 0, ?, NULL, NULL)`, fileID, accountID, "quota-filler.bin", quota, "application/octet-stream", now); err != nil {
		return nil, err
	}
	return func() { _ = e.execSQL(`DELETE FROM files WHERE id = ?`, fileID) }, nil
}

// fillDriveQuota 用一行满配额网盘文件把账号网盘配额填满。
func (e *Env) fillDriveQuota(accountID string, state *packState) (setupUndo, error) {
	quota := e.Cfg.Limits.DriveQuotaBytes
	fileID := "f2000000000000000000000000000001"
	now := e.Clock.Millis()
	if err := e.execSQL(`INSERT INTO drive_files (id, account_id, folder_id, name, mime, size, uploader, uploader_role, created_at, updated_at)
VALUES (?, ?, NULL, ?, ?, ?, ?, 'app', ?, ?)`, fileID, accountID, "quota-filler.bin",
		"application/octet-stream", quota, accountID, now, now); err != nil {
		return nil, err
	}
	return func() { _ = e.execSQL(`DELETE FROM drive_files WHERE id = ?`, fileID) }, nil
}

// createPendingAttachments 批量造 pending 附件（createPendingAttachments）。
func (e *Env) createPendingAttachments(accountID string, size int, ids []string, state *packState) (setupUndo, error) {
	now := e.Clock.Millis()
	expires := now + e.Cfg.Limits.AttachmentPendingTTLMs
	created := make([]string, 0, len(ids))
	for _, fileID := range ids {
		if err := e.execSQL(`INSERT INTO files (id, owner_account_id, name, size, mime, storage_area, ref_count, created_at, expires_at, deleted_at)
VALUES (?, ?, ?, ?, 'text/plain', 'buffer', 0, ?, ?, NULL)`, fileID, accountID,
			"pending-"+fileID[:6]+".txt", size, now, expires); err != nil {
			return nil, err
		}
		created = append(created, fileID)
	}
	return func() {
		for _, fileID := range created {
			_ = e.execSQL(`DELETE FROM files WHERE id = ?`, fileID)
		}
	}, nil
}

// createAttachedAttachment 造一个已绑定（permanent）附件，DELETE 应 409。
func (e *Env) createAttachedAttachment(accountID, fileID string, state *packState) (setupUndo, error) {
	now := e.Clock.Millis()
	if err := e.execSQL(`INSERT INTO files (id, owner_account_id, name, size, mime, storage_area, ref_count, created_at, expires_at, deleted_at)
VALUES (?, ?, ?, 1, 'text/plain', 'permanent', 1, ?, NULL, NULL)`, fileID, accountID, "attached.txt", now); err != nil {
		return nil, err
	}
	return func() { _ = e.execSQL(`DELETE FROM files WHERE id = ?`, fileID) }, nil
}

// makeConversationReadOnly 让 dm_user 会话进入只读（删除好友关系的等价副作用）。
func (e *Env) makeConversationReadOnly(conversationID string, state *packState) (setupUndo, error) {
	var a, b string
	if err := e.rawDB.QueryRowContext(context.Background(),
		`SELECT a_account_id, b_account_id FROM friendships WHERE status = 'accepted' LIMIT 1`).Scan(&a, &b); err != nil {
		return nil, fmt.Errorf("setup.makeConversationReadOnly 读取好友关系: %w", err)
	}
	createdAt := time.Now().UnixMilli()
	if err := e.execSQL(`DELETE FROM friendships WHERE a_account_id = ? AND b_account_id = ?`, a, b); err != nil {
		return nil, err
	}
	return func() {
		_ = e.execSQL(`INSERT INTO friendships (a_account_id, b_account_id, status, blocked_by_account_id, created_at, updated_at)
VALUES (?, ?, 'accepted', NULL, ?, ?)`, a, b, createdAt, createdAt)
	}, nil
}

// seedIdempotencyKey 预置一条幂等键（后续同 clientMsgId 异体 → 409）。
func (e *Env) seedIdempotencyKey(setup map[string]any, state *packState) (setupUndo, error) {
	accountID := getString(setup, "accountId")
	clientMsgID := getString(setup, "clientMsgId")
	conversationID := getString(setup, "conversationId")
	if clientMsgID == "" || conversationID == "" {
		return nil, fmt.Errorf("setup.seedIdempotencyKey 缺少 clientMsgId/conversationId")
	}
	now := e.Clock.Millis()
	bodyHash := sha256Hex([]byte("fixture original body"))
	if err := e.execSQL(`INSERT INTO idempotency_keys (principal_kind, principal_id, client_msg_id, account_id, conversation_id, body_hash, message_id, seq, created_at, expires_at)
VALUES ('account', ?, ?, ?, ?, ?, 'm1', 1, ?, ?)`, accountID, clientMsgID, accountID,
		conversationID, bodyHash, now, now+600000); err != nil {
		return nil, err
	}
	return func() {
		_ = e.execSQL(`DELETE FROM idempotency_keys WHERE principal_kind = 'account' AND principal_id = ? AND client_msg_id = ?`, accountID, clientMsgID)
	}, nil
}

// seedPinnedAccount 注入固定 accountId/deviceId 的账号与设备（requiresTestHook 的固定签名重放用例）。
//
// 账号系统 v0.3 下 accountId 随机，auth/01 的 canonical 向量需要固定账号才能让服务端验签；
// v0.4 起 schema v4 要求活动账号有 recovery_pubkey、设备有 fingerprint/device_roles；
// 这里用测试专用直插 SQL 建一个固定账号（accountId 来自 auth/01），case 结束即回滚删除。
func (e *Env) seedPinnedAccount(setup map[string]any) (setupUndo, error) {
	accountID := getString(setup, "accountId")
	deviceID := getString(setup, "deviceId")
	pubkey := getString(setup, "pubkey")
	recoveryPubkey := getString(setup, "recoveryPubkey")
	nickname := getString(setup, "nickname")
	if nickname == "" {
		nickname = "固定向量账号"
	}
	if accountID == "" || deviceID == "" || pubkey == "" || recoveryPubkey == "" {
		return nil, fmt.Errorf("setup.seedPinnedAccount 缺 accountId/deviceId/pubkey/recoveryPubkey")
	}
	publicKey, authErr := auth.ParseDevicePubkey(pubkey)
	if authErr != nil {
		return nil, fmt.Errorf("setup.seedPinnedAccount.pubkey: %v", authErr)
	}
	roles := stringSlice(getSlice(setup, "roles"))
	if len(roles) == 0 {
		roles = []string{"app"}
	}
	now := e.Clock.Millis()
	if err := e.execSQL(`INSERT INTO accounts (id, nickname, avatar, recovery_pubkey, created_at)
VALUES (?, ?, '', ?, ?)`, accountID, nickname, recoveryPubkey, now); err != nil {
		return nil, err
	}
	if err := e.execSQL(`INSERT INTO devices (id, account_id, pubkey, fingerprint, name, created_at)
VALUES (?, ?, ?, ?, ?, ?)`, deviceID, accountID, pubkey, auth.Fingerprint(publicKey),
		"固定向量设备", now); err != nil {
		return nil, err
	}
	for _, role := range roles {
		if err := e.execSQL(`INSERT INTO device_roles (device_id, role, created_at) VALUES (?, ?, ?)`,
			deviceID, role, now); err != nil {
			return nil, err
		}
	}
	return func() {
		_ = e.execSQL(`DELETE FROM devices WHERE id = ?`, deviceID)
		_ = e.execSQL(`DELETE FROM accounts WHERE id = ?`, accountID)
	}, nil
}

// fillDeviceRequests 直插 pending device_requests 行（v0.4 §6.1 上限/幂等矩阵用例的前置）。
//
// setup 形如 {"action":"fillDeviceRequests","accountId":"acc...","pending":[
//
//	{"pubkey":"...","fp":"...","roles":["harness"],"name":"X","platform":"windows"}]}；
//
// 使用固定 dr9NN 审计 ID（不回写号段，后续 NextID 仍从 dr1 起），case 结束删除。
func (e *Env) fillDeviceRequests(accountID string, pending []any) (setupUndo, error) {
	if accountID == "" || len(pending) == 0 {
		return nil, fmt.Errorf("setup.fillDeviceRequests 缺 accountId/pending")
	}
	now := e.Clock.Millis()
	created := make([]string, 0, len(pending))
	for index, item := range pending {
		request, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("setup.fillDeviceRequests.pending[%d] 不是对象", index)
		}
		requestID := fmt.Sprintf("dr9%02d", index+1)
		pubkey := getString(request, "pubkey")
		fingerprint := getString(request, "fp")
		roles := stringSlice(getSlice(request, "roles"))
		name := getString(request, "name")
		if name == "" {
			name = "填充 pending 设备"
		}
		platform := getString(request, "platform")
		rolesJSON, err := json.Marshal(roles)
		if err != nil {
			return nil, err
		}
		if pubkey == "" || fingerprint == "" || len(roles) == 0 {
			return nil, fmt.Errorf("setup.fillDeviceRequests.pending[%d] 缺 pubkey/fp/roles", index)
		}
		var platformValue any
		if platform != "" {
			platformValue = platform
		}
		if err := e.execSQL(`INSERT INTO device_requests
(id, account_id, device_id, pubkey, fingerprint, roles_json, name, platform, state,
 request_token_hash, created_at, expires_at, resolved_at, approved_by)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?, NULL, NULL)`,
			requestID, accountID, fmt.Sprintf("d99%02d", index+1), pubkey, fingerprint,
			string(rolesJSON), name, platformValue, auth.TokenDigest(fakeToken(700+index)),
			now, now+600_000); err != nil {
			return nil, err
		}
		created = append(created, requestID)
	}
	return func() {
		for _, requestID := range created {
			_ = e.execSQL(`DELETE FROM device_requests WHERE id = ?`, requestID)
		}
	}, nil
}

// revokeDevice 直插把设备置吊销（device_already_registered 矩阵用例前置）；case 结束恢复。
func (e *Env) revokeDevice(deviceID string) (setupUndo, error) {
	if deviceID == "" {
		return nil, fmt.Errorf("setup.revokeDevice 缺 deviceId")
	}
	now := e.Clock.Millis()
	if err := e.execSQL(`UPDATE devices SET revoked_at = ? WHERE id = ? AND revoked_at IS NULL`, now, deviceID); err != nil {
		return nil, err
	}
	return func() {
		_ = e.execSQL(`UPDATE devices SET revoked_at = NULL WHERE id = ?`, deviceID)
	}, nil
}

// removeDeviceRole 删除一条设备角色行（forbidden_device 矩阵用例前置：app token 但设备无 app 角色）；
// case 结束恢复。
func (e *Env) removeDeviceRole(deviceID, role string) (setupUndo, error) {
	if deviceID == "" || role == "" {
		return nil, fmt.Errorf("setup.removeDeviceRole 缺 deviceId/role")
	}
	if err := e.execSQL(`DELETE FROM device_roles WHERE device_id = ? AND role = ?`, deviceID, role); err != nil {
		return nil, err
	}
	return func() {
		_ = e.execSQL(`INSERT OR IGNORE INTO device_roles (device_id, role, created_at) VALUES (?, ?, ?)`,
			deviceID, role, e.Clock.Millis())
	}, nil
}

// exhaustRateLimit 耗尽指定限流窗口（exhaustRateLimit）。
func (e *Env) exhaustRateLimit(scope, accountID string, state *packState) (setupUndo, string, error) {
	switch scope {
	case "auth.challenge":
		// v0.3 §3.6：challenge 只有「账号桶 + IP 桶都超限」才拒绝，故两层都要打满。
		clientIP := "192.0.2.1"
		if accountID == "" {
			accountID = "acc0000000001"
		}
		limits := e.Auth.Config().RateLimits
		for attempt := 0; attempt < limits.ChallengeIP+1; attempt++ {
			e.Auth.Limiter().Allow("auth.challenge.ip:"+clientIP, limits.ChallengeIP, limits.ChallengeIPWindow)
		}
		for attempt := 0; attempt < limits.ChallengeAccount+1; attempt++ {
			e.Auth.Limiter().Allow("auth.challenge.account:"+accountID, limits.ChallengeAccount, limits.ChallengeAccountWindow)
		}
		if allowed, _ := e.Auth.Limiter().Peek("auth.challenge.ip:"+clientIP, limits.ChallengeIP, limits.ChallengeIPWindow); allowed {
			return nil, "", fmt.Errorf("setup.exhaustRateLimit: 未能耗尽 auth.challenge IP 桶")
		}
		if allowed, _ := e.Auth.Limiter().Peek("auth.challenge.account:"+accountID, limits.ChallengeAccount, limits.ChallengeAccountWindow); allowed {
			return nil, "", fmt.Errorf("setup.exhaustRateLimit: 未能耗尽 auth.challenge 账号桶")
		}
		previous := e.Cfg
		return func() { e.Cfg = previous; _ = e.buildServices() }, "", nil
	case "messages.send":
		if accountID == "" {
			return nil, "", fmt.Errorf("setup.exhaustRateLimit.messages.send 缺少 accountId")
		}
		limits := domainRateLimits()
		exhausted := false
		// 只记账账号维度（deviceID 传空跳过设备维度），否则会在 15 条设备限流先触发而账号维度未满。
		for attempt := 0; attempt < limits.AccountSends+1; attempt++ {
			_, allowed := e.MsgLimiter.AllowSend(accountID, "")
			if !allowed {
				exhausted = true
				break
			}
		}
		if !exhausted {
			return nil, "", fmt.Errorf("setup.exhaustRateLimit: 未能耗尽 messages.send 限流")
		}
		// 诊断：确认同一账号维度确实已拒绝（不消耗样本）。
		if _, stillAllowed := e.MsgLimiter.AllowSend(accountID, "diag-device"); stillAllowed {
			return nil, "", fmt.Errorf("setup.exhaustRateLimit: 账号 %q 限流未生效（诊断）", accountID)
		}
		previous := e.Cfg
		return func() { e.Cfg = previous; _ = e.buildServices() }, "", nil
	default:
		return nil, "setup-hook-unavailable: exhaustRateLimit scope " + scope + " 未实现", nil
	}
}

// createSecondHarness 创建第二个 harness（含设备与 harness token），并把 token 注入 tokens 表。
//
// setup 形如 {"action":"createSecondHarness","accountId":"acc0000000001","harnessId":"h2",
// "provides":{"token_acc0000000001_h2":"..."}}；provides 的键作为新 token 别名。
func (e *Env) createSecondHarness(setup map[string]any, state *packState) (setupUndo, error) {
	accountID := getString(setup, "accountId")
	harnessID := getString(setup, "harnessId")
	if harnessID == "" {
		harnessID = "h2"
	}
	if accountID == "" {
		return nil, fmt.Errorf("setup.createSecondHarness 缺少 accountId")
	}
	deviceID := "dev-" + harnessID
	plain := fakeToken(9000 + len(harnessID))
	now := e.Clock.Millis()
	if err := e.execSQL(`INSERT INTO devices (id, account_id, pubkey, fingerprint, name, created_at)
VALUES (?, ?, ?, ?, ?, ?)`, deviceID, accountID, fakePubkey(900), fakeFingerprint(900),
		"harness 测试设备", now); err != nil {
		return nil, err
	}
	if err := e.execSQL(`INSERT OR IGNORE INTO device_roles (device_id, role, created_at) VALUES (?, 'harness', ?)`,
		deviceID, now); err != nil {
		return nil, err
	}
	if err := e.execSQL(`INSERT INTO tokens (account_id, device_id, role, digest, created_at)
VALUES (?, ?, 'harness', ?, ?)`, accountID, deviceID, auth.TokenDigest(plain), now); err != nil {
		return nil, err
	}
	if err := e.execSQL(`INSERT INTO harnesses (id, account_id, device_id, type, name, version, capabilities_json, created_at)
VALUES (?, ?, ?, 'dsh', ?, '0.1.0', '{}', ?)`, harnessID, accountID, deviceID, "测试 harness", now); err != nil {
		return nil, err
	}
	// provides 声明的 token 别名（值不限，真实值以上面的随机测试串为准）。
	if provides := getMap(setup, "provides"); provides != nil {
		for alias := range provides {
			state.tokens[alias] = plain
		}
	} else {
		state.tokens["token_acc0000000001_h2"] = plain
	}
	return func() {
		_ = e.execSQL(`DELETE FROM harnesses WHERE id = ?`, harnessID)
		_ = e.execSQL(`DELETE FROM tokens WHERE device_id = ?`, deviceID)
		_ = e.execSQL(`DELETE FROM devices WHERE id = ?`, deviceID)
	}, nil
}

// fillHarnesses 把账号 harness 数填到 count（fillHarnesses）。
func (e *Env) fillHarnesses(accountID string, count int, state *packState) (setupUndo, error) {
	if count <= 0 {
		count = 10
	}
	var existing int
	if err := e.rawDB.QueryRowContext(context.Background(),
		`SELECT count(*) FROM harnesses WHERE account_id = ? AND revoked_at IS NULL`, accountID).Scan(&existing); err != nil {
		return nil, fmt.Errorf("setup.fillHarnesses 统计 harness: %w", err)
	}
	created := make([]string, 0, count)
	for index := existing; index < count; index++ {
		harnessID := fmt.Sprintf("h9%02d", index)
		deviceID := "dev-" + harnessID
		now := e.Clock.Millis()
		if err := e.execSQL(`INSERT INTO devices (id, account_id, pubkey, fingerprint, name, created_at)
VALUES (?, ?, ?, ?, ?, ?)`, deviceID, accountID, fakePubkey(1000+index), fakeFingerprint(1000+index),
			"填充 harness 设备", now); err != nil {
			return nil, err
		}
		if err := e.execSQL(`INSERT OR IGNORE INTO device_roles (device_id, role, created_at) VALUES (?, 'harness', ?)`,
			deviceID, now); err != nil {
			return nil, err
		}
		if err := e.execSQL(`INSERT INTO harnesses (id, account_id, device_id, type, name, version, capabilities_json, created_at)
VALUES (?, ?, ?, 'dsh', ?, '', '{}', ?)`, harnessID, accountID, deviceID, "填充 harness", now); err != nil {
			return nil, err
		}
		created = append(created, harnessID)
	}
	return func() {
		for _, harnessID := range created {
			deviceID := "dev-" + harnessID
			_ = e.execSQL(`DELETE FROM harnesses WHERE id = ?`, harnessID)
			_ = e.execSQL(`DELETE FROM devices WHERE id = ?`, deviceID)
		}
	}, nil
}

// insertSyntheticMessages 合成 600 条消息（sse/02 replay 截断用例）。
func (e *Env) insertSyntheticMessages(spec map[string]any, state *packState) error {
	conversationID := getString(spec, "conversationId")
	fromSeq := getInt(spec, "fromSeq")
	count := getInt(spec, "count")
	sender := getString(spec, "sender")
	textTemplate := getString(spec, "textTemplate")
	if conversationID == "" || count <= 0 {
		return fmt.Errorf("setup.syntheticMessages 参数非法")
	}
	now := e.Clock.Millis()
	if err := e.execSQL(`DELETE FROM messages WHERE conversation_id = ?`, conversationID); err != nil {
		return err
	}
	for offset := 0; offset < count; offset++ {
		seq := fromSeq + offset
		messageID := fmt.Sprintf("m9%05d", seq)
		text := strings.ReplaceAll(textTemplate, "{seq}", fmt.Sprintf("%d", seq))
		at := now - 3_600_000 + int64(seq)*1000
		if err := e.execSQL(`INSERT INTO messages (conversation_id, seq, message_id, sender_kind, sender_id, sender_name, text, at, attachments_json, mentions_json)
VALUES (?, ?, ?, 'account', ?, ?, ?, ?, '[]', '[]')`, conversationID, seq, messageID, sender, "小满", text, at); err != nil {
			return err
		}
	}
	lastSeq := fromSeq + count - 1
	if err := e.execSQL(`UPDATE conversations SET last_seq = ?, last_message_at = ? WHERE id = ?`, lastSeq, now, conversationID); err != nil {
		return err
	}
	return nil
}
