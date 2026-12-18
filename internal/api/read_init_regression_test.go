package api

// SERVER-01 回归：新设备获批 / 种子找回后，新 app 设备必须把每个未删除会话的
// readSeq 初始化为 lastSeq（不给历史留未读）；原 app 设备未读不变；之后的新消息
// 仍能正常产生未读。只对拿到 app 角色的设备初始化；纯 harness 设备不建 cursor。

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"pod-server-go/internal/auth"
	"pod-server-go/internal/config"
	"pod-server-go/internal/domain"
	"pod-server-go/internal/store"
)

type readInitConvSummary struct {
	ConversationID string `json:"conversationId"`
	Unread         int64  `json:"unread"`
	ReadSeq        int64  `json:"readSeq"`
	LastSeq        int64  `json:"lastSeq"`
}

type readInitListResponse struct {
	OK            bool                  `json:"ok"`
	Conversations []readInitConvSummary `json:"conversations"`
}

// newReadInitTestEnv 在 newM4APITestEnv（auth+access）基础上装配真实的 conversation/message 服务与路由，
// 使 GET /conversations 可由真实 auth 中间件鉴权后调用。
func newReadInitTestEnv(t *testing.T) *m4APITestEnv {
	t.Helper()
	env := newM4APITestEnv(t)
	repo := store.NewRepo(env.db)
	conversations := domain.NewConversationService(repo, repo)
	messages := domain.NewMessageService(repo, repo, repo, repo)
	server, err := New(Options{
		Config: config.Config{ServerName: "Pod Relay", Registration: config.Registration{Mode: config.ModeOpen}},
		Logger: slog.New(slog.DiscardHandler),
		Deps: Deps{
			Auth:   AuthDeps{Service: env.service},
			Access: AccessDeps{Service: env.access},
			Conv:   ConvDeps{Conversations: conversations, Messages: messages},
		},
	})
	if err != nil {
		t.Fatalf("api.New (conv): %v", err)
	}
	env.handler = server.Handler()
	return env
}

func readInitListConversations(t *testing.T, env *m4APITestEnv, token string) []readInitConvSummary {
	t.Helper()
	rec := env.doJSON(t, http.MethodGet, "/conversations?limit=50", nil, bearer(token))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /conversations 应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	var out readInitListResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("解析 GET /conversations: %v (%s)", err, rec.Body.String())
	}
	if !out.OK {
		t.Fatalf("GET /conversations ok=false: %s", rec.Body.String())
	}
	return out.Conversations
}

func readInitConversation(t *testing.T, env *m4APITestEnv, token, conversationID string) readInitConvSummary {
	t.Helper()
	for _, c := range readInitListConversations(t, env, token) {
		if c.ConversationID == conversationID {
			return c
		}
	}
	t.Fatalf("GET /conversations 未包含会话 %s（token 前缀 %s）", conversationID, token[:min(8, len(token))])
	return readInitConvSummary{}
}

func readInitSeedConversation(t *testing.T, env *m4APITestEnv, accountID string, messageCount int) string {
	t.Helper()
	ctx := context.Background()
	repo := store.NewRepo(env.db)
	now := time.Now().UnixMilli()
	conv, _, _, err := repo.CreateConversation(ctx, domain.CreateConversationCommand{
		Type:      domain.ConversationDMAgent,
		Title:     "read-init",
		CreatedBy: accountID,
		Members: []domain.ConversationMember{
			{Kind: domain.KindAccount, ID: accountID, Role: domain.RoleMember, JoinedAt: now},
		},
		Now:             now,
		ViewerAccountID: accountID,
		ViewerDeviceID:  "d-read-init-viewer",
	})
	if err != nil {
		t.Fatalf("seed conversation: %v", err)
	}
	for i := 1; i <= messageCount; i++ {
		readInitAppendMessage(t, env, conv.ConversationID, accountID,
			fmt.Sprintf("read-init-%s-%d", accountID, i), fmt.Sprintf("msg-%d", i))
	}
	return conv.ConversationID
}

func readInitAppendMessage(t *testing.T, env *m4APITestEnv, conversationID, accountID, clientMsgID, text string) {
	t.Helper()
	now := time.Now().UnixMilli()
	if _, err := store.NewRepo(env.db).AppendMessage(context.Background(), domain.AppendMessageCommand{
		ConversationID: conversationID,
		ClientMsgID:    clientMsgID,
		PrincipalKind:  domain.KindAccount,
		PrincipalID:    accountID,
		AccountID:      accountID,
		SenderKind:     domain.KindAgent,
		SenderID:       "a1",
		SenderName:     "助手",
		Text:           text,
		BodyHash:       strings.Repeat("a", 64),
		Now:            now,
		ExpiresAt:      now + 600_000,
	}); err != nil {
		t.Fatalf("append message: %v", err)
	}
}

// readInitApproveDevice 走真实 device-request → approve 流程，返回预分配 deviceId 与新设备私钥。
func readInitApproveDevice(t *testing.T, env *m4APITestEnv, acct registeredAccount, roles []string, password string) (string, ed25519.PrivateKey) {
	t.Helper()
	key, pub := newAPIKeyPair(t)
	deviceID := readInitApproveDeviceWithKey(t, env, acct, key, pub, roles, password)
	return deviceID, key
}

// readInitApproveDeviceWithKey 用既有密钥对申请并批准设备（让同一设备可追加另一角色）。
func readInitApproveDeviceWithKey(t *testing.T, env *m4APITestEnv, acct registeredAccount, key ed25519.PrivateKey, pub string, roles []string, password string) string {
	t.Helper()
	proofAt := time.Now().UnixMilli()
	canonical, aerr := auth.CanonicalDeviceRequest(acct.AccountID, roles, pub, proofAt)
	if aerr != nil {
		t.Fatalf("CanonicalDeviceRequest: %v", aerr)
	}
	body := map[string]any{
		"accountId": acct.AccountID,
		"roles":     roles,
		"device":    map[string]any{"pubkey": pub, "platform": "android"},
		"proof":     map[string]any{"at": proofAt, "signature": signCanonicalAPI(key, canonical)},
	}
	if password != "" {
		body["password"] = password
	}
	rec := env.doJSON(t, http.MethodPost, "/auth/device-requests", body, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /auth/device-requests 应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	created := decodeMap(t, rec)
	requestID, _ := created["requestId"].(string)
	fingerprint, _ := created["fingerprint"].(string)
	deviceID, _ := created["deviceId"].(string)
	if requestID == "" || fingerprint == "" || deviceID == "" {
		t.Fatalf("device-request 响应缺字段: %s", rec.Body.String())
	}
	approveAt := time.Now().UnixMilli()
	approveCanonical, aerr := auth.CanonicalApproveDevice(acct.AccountID, requestID, pub, fingerprint, roles, approveAt)
	if aerr != nil {
		t.Fatalf("CanonicalApproveDevice: %v", aerr)
	}
	rec = env.doJSON(t, http.MethodPost, "/auth/device-requests/"+requestID+"/approve",
		map[string]any{"at": approveAt, "signature": signCanonicalAPI(acct.DeviceKey, approveCanonical)},
		bearer(acct.Token))
	if rec.Code != http.StatusOK {
		t.Fatalf("approve 应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	return deviceID
}

// readInitLoginApp 用新设备私钥走 challenge → login 拿 app token。
func readInitLoginApp(t *testing.T, env *m4APITestEnv, accountID, deviceID string, key ed25519.PrivateKey) string {
	t.Helper()
	rec := env.doJSON(t, http.MethodPost, "/auth/challenge", map[string]any{
		"accountId": accountID, "deviceId": deviceID,
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("challenge 应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	challenge := decodeMap(t, rec)
	nonce, _ := challenge["nonce"].(string)
	atNumber, _ := challenge["at"].(float64)
	canonical := auth.CanonicalLoginV4(accountID, deviceID, auth.RoleApp, nonce, int64(atNumber))
	rec = env.doJSON(t, http.MethodPost, "/auth/login", map[string]any{
		"accountId": accountID, "deviceId": deviceID, "role": string(auth.RoleApp),
		"nonce": nonce, "at": int64(atNumber), "signature": signCanonicalAPI(key, canonical),
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("新设备 login 应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	token, _ := decodeMap(t, rec)["token"].(string)
	if token == "" {
		t.Fatalf("新设备 login 响应缺 token: %s", rec.Body.String())
	}
	return token
}

// readInitRegisterWithRecovery 与 registerAccount 相同，但把旧恢复私钥返回给调用方用于 /auth/recover 签名。
func readInitRegisterWithRecovery(t *testing.T, env *m4APITestEnv, nickname string) (registeredAccount, ed25519.PrivateKey) {
	t.Helper()
	deviceKey, devicePub := newAPIKeyPair(t)
	recoveryKey, recoveryPub := newAPIKeyPair(t)
	at := time.Now().UnixMilli()
	proof := auth.RecoveryProofInput{
		At:        at,
		Signature: signCanonicalAPI(recoveryKey, auth.CanonicalRecoveryProof(recoveryPub, at)),
	}
	rec := env.doJSON(t, http.MethodPost, "/auth/register", map[string]any{
		"nickname":       nickname,
		"password":       "correct-horse-9",
		"recoveryPubkey": recoveryPub,
		"recoveryProof":  proof,
		"device":         map[string]any{"pubkey": devicePub, "platform": "windows"},
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("注册应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	payload := decodeMap(t, rec)
	accountID, _ := payload["accountId"].(string)
	deviceID, _ := payload["deviceId"].(string)
	token, _ := payload["token"].(string)
	if accountID == "" || deviceID == "" || token == "" {
		t.Fatalf("注册响应缺字段: %s", rec.Body.String())
	}
	return registeredAccount{AccountID: accountID, DeviceID: deviceID, Token: token, DeviceKey: deviceKey}, recoveryKey
}

// TestReadInitOnApprovedAppDevice：新 app 设备批准后 unread=0、原设备 unaffected、后续新消息 unread=1。
func TestReadInitOnApprovedAppDevice(t *testing.T) {
	env := newReadInitTestEnv(t)
	acct := env.registerAccount(t, "阿岚")
	convID := readInitSeedConversation(t, env, acct.AccountID, 3)

	// 原设备已读到 seq=1：未读 = seq2,3。
	rec := env.doJSON(t, http.MethodPost, "/conversations/"+convID+"/read",
		map[string]any{"seq": 1}, bearer(acct.Token))
	if rec.Code != http.StatusOK {
		t.Fatalf("原设备 read 应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	if c := readInitConversation(t, env, acct.Token, convID); c.Unread != 2 || c.ReadSeq != 1 || c.LastSeq != 3 {
		t.Fatalf("原设备批准前摘要应 unread=2 readSeq=1 lastSeq=3，实际 %+v", c)
	}

	newDeviceID, newKey := readInitApproveDevice(t, env, acct, []string{string(auth.RoleApp)}, "correct-horse-9")
	newToken := readInitLoginApp(t, env, acct.AccountID, newDeviceID, newKey)

	if c := readInitConversation(t, env, newToken, convID); c.Unread != 0 || c.ReadSeq != 3 || c.LastSeq != 3 {
		t.Fatalf("SERVER-01：新设备批准后应 unread=0 readSeq=3 lastSeq=3，实际 %+v", c)
	}
	if c := readInitConversation(t, env, acct.Token, convID); c.Unread != 2 || c.ReadSeq != 1 {
		t.Fatalf("批准新设备不应改原设备未读：应 unread=2 readSeq=1，实际 %+v", c)
	}
	cursors, err := store.ListDeviceCursors(context.Background(), env.db, acct.AccountID, newDeviceID)
	if err != nil {
		t.Fatalf("ListDeviceCursors: %v", err)
	}
	if len(cursors) != 1 || cursors[0].ConversationID != convID || cursors[0].ReadSeq != 3 {
		t.Fatalf("新设备批准后应有 c1 readSeq=3 的 cursor，实际 %+v", cursors)
	}

	// 后续新消息 seq=4：新设备未读应为 1，原设备 2 → 3。
	readInitAppendMessage(t, env, convID, acct.AccountID, "after-approve-4", "new message 4")
	if c := readInitConversation(t, env, newToken, convID); c.Unread != 1 || c.ReadSeq != 3 || c.LastSeq != 4 {
		t.Fatalf("新设备后续新消息应 unread=1 readSeq=3 lastSeq=4，实际 %+v", c)
	}
	if c := readInitConversation(t, env, acct.Token, convID); c.Unread != 3 || c.ReadSeq != 1 {
		t.Fatalf("原设备后续新消息应 unread=3 readSeq=1，实际 %+v", c)
	}
}

// TestReadInitOnRecoveredDevice：/auth/recover 的新 app 设备 unread=0，旧 token 失效，后续新消息 unread=1。
func TestReadInitOnRecoveredDevice(t *testing.T) {
	env := newReadInitTestEnv(t)
	acct, oldRecoveryKey := readInitRegisterWithRecovery(t, env, "小满")
	convID := readInitSeedConversation(t, env, acct.AccountID, 3)
	rec := env.doJSON(t, http.MethodPost, "/conversations/"+convID+"/read",
		map[string]any{"seq": 1}, bearer(acct.Token))
	if rec.Code != http.StatusOK {
		t.Fatalf("原设备 read 应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	if c := readInitConversation(t, env, acct.Token, convID); c.Unread != 2 {
		t.Fatalf("找回前原设备应 unread=2，实际 %+v", c)
	}

	_, newDevicePub := newAPIKeyPair(t)
	_, newRecoveryPub := newAPIKeyPair(t)
	newPassword := "new-correct-horse-9"
	newPasswordHash := auth.NewPasswordHash(newPassword)
	rec = env.doJSON(t, http.MethodPost, "/auth/recover/challenge", map[string]any{
		"accountId":         acct.AccountID,
		"newDevicePubkey":   newDevicePub,
		"newRecoveryPubkey": newRecoveryPub,
		"newPasswordHash":   newPasswordHash,
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("recover challenge 应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	challenge := decodeMap(t, rec)
	nonce, _ := challenge["nonce"].(string)
	atNumber, _ := challenge["at"].(float64)
	recoverCanonical := auth.CanonicalRecover(acct.AccountID, newDevicePub, newRecoveryPub,
		newPasswordHash, nonce, int64(atNumber))
	rec = env.doJSON(t, http.MethodPost, "/auth/recover", map[string]any{
		"accountId":         acct.AccountID,
		"nonce":             nonce,
		"at":                int64(atNumber),
		"signature":         signCanonicalAPI(oldRecoveryKey, recoverCanonical),
		"newPassword":       newPassword,
		"newRecoveryPubkey": newRecoveryPub,
		"device":            map[string]any{"pubkey": newDevicePub, "platform": "windows"},
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("recover 应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	recovered := decodeMap(t, rec)
	newToken, _ := recovered["token"].(string)
	newDeviceID, _ := recovered["deviceId"].(string)
	if newToken == "" || newDeviceID == "" {
		t.Fatalf("recover 响应缺 token/deviceId: %s", rec.Body.String())
	}

	if c := readInitConversation(t, env, newToken, convID); c.Unread != 0 || c.ReadSeq != 3 || c.LastSeq != 3 {
		t.Fatalf("SERVER-01：找回后的新设备应 unread=0 readSeq=3 lastSeq=3，实际 %+v", c)
	}
	oldRec := env.doJSON(t, http.MethodGet, "/conversations?limit=50", nil, bearer(acct.Token))
	if oldRec.Code != http.StatusUnauthorized {
		t.Fatalf("找回后旧设备 token 应 401，实际 %d: %s", oldRec.Code, oldRec.Body.String())
	}

	readInitAppendMessage(t, env, convID, acct.AccountID, "after-recover-4", "new message 4")
	if c := readInitConversation(t, env, newToken, convID); c.Unread != 1 || c.ReadSeq != 3 || c.LastSeq != 4 {
		t.Fatalf("找回后新设备后续新消息应 unread=1 readSeq=3 lastSeq=4，实际 %+v", c)
	}
}

// TestReadInitOnlyForAppRole：纯 harness 角色获批不建 read cursor（harness 无 /conversations，不得替它
// 先行初始化）；随后同一设备追加 app 角色才初始化。
func TestReadInitOnlyForAppRole(t *testing.T) {
	env := newReadInitTestEnv(t)
	acct := env.registerAccount(t, "阿岚")
	convID := readInitSeedConversation(t, env, acct.AccountID, 2)

	harnessDeviceID, harnessKey := readInitApproveDevice(t, env, acct, []string{string(auth.RoleHarness)}, "")
	cursors, err := store.ListDeviceCursors(context.Background(), env.db, acct.AccountID, harnessDeviceID)
	if err != nil {
		t.Fatalf("ListDeviceCursors: %v", err)
	}
	if len(cursors) != 0 {
		t.Fatalf("纯 harness 设备不应有 read cursor，实际 %+v", cursors)
	}

	// 同一设备（同一公钥/私钥）再获批 app 角色（复用 deviceId）：首次取得 app 角色才初始化，
	// 登录后应能看到 unread=0，不能再是全部历史未读。
	harnessPub := auth.EncodePublicKey(harnessKey.Public().(ed25519.PublicKey))
	appDeviceID := readInitApproveDeviceWithKey(t, env, acct, harnessKey, harnessPub, []string{string(auth.RoleApp)}, "correct-horse-9")
	if appDeviceID != harnessDeviceID {
		t.Fatalf("追加 app 角色应复用既有 deviceId：want %s got %s", harnessDeviceID, appDeviceID)
	}
	cursors, err = store.ListDeviceCursors(context.Background(), env.db, acct.AccountID, appDeviceID)
	if err != nil {
		t.Fatalf("ListDeviceCursors: %v", err)
	}
	if len(cursors) != 1 || cursors[0].ConversationID != convID || cursors[0].ReadSeq != 2 {
		t.Fatalf("追加 app 角色后应有 c1 readSeq=2 的 cursor，实际 %+v", cursors)
	}
	appToken := readInitLoginApp(t, env, acct.AccountID, appDeviceID, harnessKey)
	if c := readInitConversation(t, env, appToken, convID); c.Unread != 0 || c.ReadSeq != 2 || c.LastSeq != 2 {
		t.Fatalf("app 设备获批后应 unread=0 readSeq=2 lastSeq=2，实际 %+v", c)
	}
}
