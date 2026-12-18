// 本文件是 HTTP 层的 v0.4 认证链路冒烟测试（真实 SQLite + 真实 auth.Service + httptest）：
//
//   - 已删除的 v3 端点（POST /auth/pairings、POST /auth/devices）必须 404；
//   - 注册（recoveryPubkey + recoveryProof，不返回恢复码）→ challenge → 登录（canonical 含 role）→
//     /auth/me → /auth/devices（roles + fingerprint）；
//   - 密码登录 /auth/login/password（设备签名 + 密码）；
//   - 新设备 pending：创建 → 轮询（requestToken）→ app 列表 → 批准 → 轮询 approved → harness 登录。
//
// 这些用例只断言当前服务端实现的行为（协议以 v0.4 规范为准，端点集合与错误码见 v0.4 §9）。
package api

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"pod-server-go/internal/auth"
	"pod-server-go/internal/config"
	"pod-server-go/internal/store"
)

// v4APITestEnv 是一套 HTTP 层测试环境。
type v4APITestEnv struct {
	handler http.Handler
	db      *store.DB
	service *auth.Service
}

// newV4APITestEnv 建临时库 + 真实认证服务 + api.Server（只装配认证域）。
func newV4APITestEnv(t *testing.T) *v4APITestEnv {
	t.Helper()
	ctx := context.Background()
	db, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Setup(ctx); err != nil {
		t.Fatalf("db.Setup: %v", err)
	}
	// 测试用低开销 Argon2 参数（仅测试；生产默认 64MiB/t=3/p=2）。
	hasher := auth.NewArgon2idHasher(8*1024, 1, 1, 16, 32)
	service, err := auth.NewService(auth.ServiceOptions{
		Repo: auth.NewRepository(db, store.AuthExtras{}),
		Config: auth.ConfigFrom(config.Config{
			Registration: config.Registration{Mode: config.ModeOpen},
			Auth:         config.Auth{MaxDevicesPerAccount: 10},
		}),
		Logger:         slog.New(slog.DiscardHandler),
		Now:            time.Now,
		Passwords:      hasher,
		AccountAdmin:   auth.NewAccountAdmin(db),
		DeviceRequests: auth.NewDeviceRequestAdmin(db),
	})
	if err != nil {
		t.Fatalf("auth.NewService: %v", err)
	}
	t.Cleanup(func() { _ = service.Close() })
	server, err := New(Options{
		Config: config.Config{ServerName: "Pod Relay", Registration: config.Registration{Mode: config.ModeOpen}},
		Logger: slog.New(slog.DiscardHandler),
		Deps:   Deps{Auth: AuthDeps{Service: service}},
	})
	if err != nil {
		t.Fatalf("api.New: %v", err)
	}
	return &v4APITestEnv{handler: server.Handler(), db: db, service: service}
}

// doJSON 发起一次 JSON 请求并返回 recorder；headers 为额外请求头。
func (env *v4APITestEnv) doJSON(t *testing.T, method, path string, body any, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var reader *bytes.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		reader = bytes.NewReader(raw)
	} else {
		reader = bytes.NewReader(nil)
	}
	request := httptest.NewRequest(method, path, reader)
	request.Header.Set("Content-Type", "application/json")
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	recorder := httptest.NewRecorder()
	env.handler.ServeHTTP(recorder, request)
	return recorder
}

// decodeMap 解析响应 JSON 为 map（HTTP 层只断言线上字段）。
func decodeMap(t *testing.T, recorder *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var payload map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatalf("响应不是 JSON（status=%d, body=%q）: %v", recorder.Code, recorder.Body.String(), err)
	}
	return payload
}

// signCanonicalAPI 用私钥对 canonical 签名并编码 base64url（无填充）。
func signCanonicalAPI(privateKey ed25519.PrivateKey, canonical string) string {
	return base64.RawURLEncoding.EncodeToString(ed25519.Sign(privateKey, []byte(canonical)))
}

// newAPIKeyPair 生成测试密钥对与公钥编码。
func newAPIKeyPair(t *testing.T) (ed25519.PrivateKey, string) {
	t.Helper()
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("ed25519.GenerateKey: %v", err)
	}
	return privateKey, auth.EncodePublicKey(publicKey)
}

// registeredAccount 是一次注册的结果。
type registeredAccount struct {
	AccountID string
	DeviceID  string
	Token     string
	DeviceKey ed25519.PrivateKey
}

// registerAccount 走 HTTP 完成 v0.4 注册并返回结果。
func (env *v4APITestEnv) registerAccount(t *testing.T, nickname string) registeredAccount {
	t.Helper()
	deviceKey, devicePub := newAPIKeyPair(t)
	recoveryKey, recoveryPub := newAPIKeyPair(t)
	at := time.Now().UnixMilli()
	proof := auth.RecoveryProofInput{
		At:        at,
		Signature: signCanonicalAPI(recoveryKey, auth.CanonicalRecoveryProof(recoveryPub, at)),
	}
	recorder := env.doJSON(t, http.MethodPost, "/auth/register", map[string]any{
		"nickname":       nickname,
		"password":       "correct-horse-9",
		"recoveryPubkey": recoveryPub,
		"recoveryProof":  proof,
		"device": map[string]any{
			"pubkey": devicePub, "platform": "windows",
		},
	}, nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("注册应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	payload := decodeMap(t, recorder)
	if payload["ok"] != true {
		t.Fatalf("注册响应 ok 应为 true: %s", recorder.Body.String())
	}
	accountID, _ := payload["accountId"].(string)
	deviceID, _ := payload["deviceId"].(string)
	token, _ := payload["token"].(string)
	if accountID == "" || deviceID == "" || token == "" {
		t.Fatalf("注册响应缺字段: %s", recorder.Body.String())
	}
	// 响应不得返回任何恢复码/种子（v0.4 §3.2）。
	for _, forbidden := range []string{"recoveryCode", "recoverySeed", "seed"} {
		if _, exists := payload[forbidden]; exists {
			t.Fatalf("注册响应不得包含 %q: %s", forbidden, recorder.Body.String())
		}
	}
	return registeredAccount{
		AccountID: accountID, DeviceID: deviceID, Token: token,
		DeviceKey: deviceKey,
	}
}

// TestAuthV4RemovedPairingRoutes 覆盖 v3 配对端点已下线（v0.4 §9.1：POST /auth/pairings、POST /auth/devices 不再提供）。
func TestAuthV4RemovedPairingRoutes(t *testing.T) {
	env := newV4APITestEnv(t)
	for _, testCase := range []struct{ method, path string }{
		{http.MethodPost, "/auth/pairings"},
		{http.MethodPost, "/auth/devices"},
	} {
		recorder := env.doJSON(t, testCase.method, testCase.path, map[string]any{}, nil)
		if recorder.Code != http.StatusNotFound {
			t.Fatalf("%s %s 应 404（已移除），实际 %d: %s", testCase.method, testCase.path, recorder.Code, recorder.Body.String())
		}
		payload := decodeMap(t, recorder)
		if payload["ok"] != false || payload["code"] != "not_found" {
			t.Fatalf("%s %s 失败信封不符: %s", testCase.method, testCase.path, recorder.Body.String())
		}
	}
}

// TestRegisterLoginV4HTTP 覆盖注册 → challenge → 签名登录 → me → 设备列表（roles/fingerprint）。
func TestRegisterLoginV4HTTP(t *testing.T) {
	env := newV4APITestEnv(t)
	account := env.registerAccount(t, "阿岚")
	if !regexp.MustCompile(`^[0-9abcdefghjkmnpqrstvwxyz]{13}$`).MatchString(account.AccountID) {
		t.Fatalf("accountId 应为 13 字符 Crockford base32: %q", account.AccountID)
	}

	// challenge：公开端点对合法形态恒 200。
	recorder := env.doJSON(t, http.MethodPost, "/auth/challenge", map[string]any{
		"accountId": account.AccountID, "deviceId": account.DeviceID,
	}, nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("challenge 应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	payload := decodeMap(t, recorder)
	nonce, _ := payload["nonce"].(string)
	atNumber, _ := payload["at"].(float64)
	if len(nonce) != auth.NonceLength || atNumber <= 0 {
		t.Fatalf("challenge 响应不符: %s", recorder.Body.String())
	}

	// 登录：canonical 含 role（v0.4 §5/§9）。
	canonical := auth.CanonicalLoginV4(account.AccountID, account.DeviceID, auth.RoleApp, nonce, int64(atNumber))
	recorder = env.doJSON(t, http.MethodPost, "/auth/login", map[string]any{
		"accountId": account.AccountID, "deviceId": account.DeviceID,
		"nonce": nonce, "at": int64(atNumber), "signature": signCanonicalAPI(account.DeviceKey, canonical),
	}, nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("登录应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	login := decodeMap(t, recorder)
	loginToken, _ := login["token"].(string)
	if loginToken == "" || login["role"] != "app" || login["deviceId"] != account.DeviceID {
		t.Fatalf("登录响应不符: %s", recorder.Body.String())
	}

	// me：Bearer token。
	recorder = env.doJSON(t, http.MethodGet, "/auth/me", nil, map[string]string{
		"Authorization": "Bearer " + loginToken,
	})
	if recorder.Code != http.StatusOK {
		t.Fatalf("/auth/me 应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	me := decodeMap(t, recorder)
	accountField, _ := me["account"].(map[string]any)
	if accountField["accountId"] != account.AccountID {
		t.Fatalf("/auth/me 账号不符: %s", recorder.Body.String())
	}
	if deviceField, _ := me["device"].(map[string]any); deviceField == nil || deviceField["name"] != "Pod桌面端" {
		t.Fatalf("/auth/me 当前设备默认名应为 Pod桌面端（windows；客户端未上传 name）: %s", recorder.Body.String())
	}

	// 设备列表：roles/fingerprint 为 v0.4 必带字段，pubkey 永不回显。
	recorder = env.doJSON(t, http.MethodGet, "/auth/devices", nil, map[string]string{
		"Authorization": "Bearer " + loginToken,
	})
	if recorder.Code != http.StatusOK {
		t.Fatalf("/auth/devices 应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	devices := decodeMap(t, recorder)["devices"].([]any)
	if len(devices) != 1 {
		t.Fatalf("设备列表应有 1 台: %s", recorder.Body.String())
	}
	device := devices[0].(map[string]any)
	if device["deviceId"] != account.DeviceID || device["current"] != true {
		t.Fatalf("设备项不符: %+v", device)
	}
	roles, _ := device["roles"].([]any)
	if len(roles) != 1 || roles[0] != "app" {
		t.Fatalf("设备角色应为 [app]: %+v", roles)
	}
	fingerprint, _ := device["fingerprint"].(string)
	if len(fingerprint) != auth.FingerprintHexLength {
		t.Fatalf("设备指纹应为 16 位 hex: %q", fingerprint)
	}
	if _, exists := device["pubkey"]; exists {
		t.Fatalf("设备列表不得回显 pubkey: %+v", device)
	}

	// 未认证访问 app-only/鉴权端点 → 401 invalid_token。
	for _, path := range []string{"/auth/me", "/auth/devices"} {
		recorder = env.doJSON(t, http.MethodGet, path, nil, nil)
		if recorder.Code != http.StatusUnauthorized {
			t.Fatalf("%s 无 token 应 401，实际 %d", path, recorder.Code)
		}
	}
}

// TestPasswordLoginV4HTTP 覆盖已信任 app 设备的密码 + 设备签名登录（v0.4 §5）。
func TestPasswordLoginV4HTTP(t *testing.T) {
	env := newV4APITestEnv(t)
	account := env.registerAccount(t, "小满")

	// 取 challenge。
	recorder := env.doJSON(t, http.MethodPost, "/auth/challenge", map[string]any{
		"accountId": account.AccountID, "deviceId": account.DeviceID,
	}, nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("challenge 应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	payload := decodeMap(t, recorder)
	nonce, _ := payload["nonce"].(string)
	at := int64(payload["at"].(float64))

	// 密码登录 canonical：pod-v4-password-login（与自动登录域分离，role 固定 app）。
	canonical := auth.CanonicalPasswordLogin(account.AccountID, account.DeviceID, nonce, at)
	recorder = env.doJSON(t, http.MethodPost, "/auth/login/password", map[string]any{
		"accountId": account.AccountID, "deviceId": account.DeviceID,
		"nonce": nonce, "at": at, "signature": signCanonicalAPI(account.DeviceKey, canonical),
		"password": "correct-horse-9",
	}, nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("密码登录应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	if role := decodeMap(t, recorder)["role"]; role != "app" {
		t.Fatalf("密码登录 role 应固定 app，实际 %+v", role)
	}

	// 错误密码：统一 401 invalid_credentials，且 nonce 已消费（v0.4 §5）。
	recorder = env.doJSON(t, http.MethodPost, "/auth/challenge", map[string]any{
		"accountId": account.AccountID, "deviceId": account.DeviceID,
	}, nil)
	payload = decodeMap(t, recorder)
	nonce, _ = payload["nonce"].(string)
	at = int64(payload["at"].(float64))
	canonical = auth.CanonicalPasswordLogin(account.AccountID, account.DeviceID, nonce, at)
	recorder = env.doJSON(t, http.MethodPost, "/auth/login/password", map[string]any{
		"accountId": account.AccountID, "deviceId": account.DeviceID,
		"nonce": nonce, "at": at, "signature": signCanonicalAPI(account.DeviceKey, canonical),
		"password": "wrong-password-1",
	}, nil)
	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("错误密码应 401，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	if code := decodeMap(t, recorder)["code"]; code != "invalid_credentials" {
		t.Fatalf("错误密码错误码应为 invalid_credentials，实际 %+v", code)
	}
}

// TestDeviceRequestV4HTTPFlow 覆盖新设备 pending 全链路（创建 → 轮询 → 列表 → 批准 → 登录）。
func TestDeviceRequestV4HTTPFlow(t *testing.T) {
	env := newV4APITestEnv(t)
	account := env.registerAccount(t, "阿岚")
	newDeviceKey, newDevicePub := newAPIKeyPair(t)

	// 创建 pending（纯 harness：不需要密码，v0.4 §6.1；proof 由新设备私钥签）。
	proofAt := time.Now().UnixMilli()
	deviceCanonical, authErr := auth.CanonicalDeviceRequest(account.AccountID,
		[]string{string(auth.RoleHarness)}, newDevicePub, proofAt)
	if authErr != nil {
		t.Fatalf("CanonicalDeviceRequest: %+v", authErr)
	}
	recorder := env.doJSON(t, http.MethodPost, "/auth/device-requests", map[string]any{
		"accountId": account.AccountID,
		"roles":     []string{string(auth.RoleHarness)},
		"device": map[string]any{
			"pubkey": newDevicePub, "platform": "windows",
		},
		"proof": map[string]any{
			"at": proofAt, "signature": signCanonicalAPI(newDeviceKey, deviceCanonical),
		},
	}, nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("创建 pending 应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	created := decodeMap(t, recorder)
	requestID, _ := created["requestId"].(string)
	requestToken, _ := created["requestToken"].(string)
	fingerprint, _ := created["fingerprint"].(string)
	plannedDeviceID, _ := created["deviceId"].(string)
	if requestID == "" || plannedDeviceID == "" || len(requestToken) != 22 || len(fingerprint) != auth.FingerprintHexLength {
		t.Fatalf("创建 pending 响应不符: %s", recorder.Body.String())
	}
	if _, exists := created["code"]; exists {
		t.Fatalf("创建 pending 响应不应再包含 code: %s", recorder.Body.String())
	}

	// 轮询：当前实现用 Authorization: Bearer <requestToken> 承载 requestToken。
	recorder = env.doJSON(t, http.MethodGet, "/auth/device-requests/"+requestID, nil, map[string]string{
		"Authorization": "Bearer " + requestToken,
	})
	if recorder.Code != http.StatusOK {
		t.Fatalf("轮询 pending 应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	pendingPoll := decodeMap(t, recorder)
	if state := pendingPoll["state"]; state != "pending" {
		t.Fatalf("轮询状态应为 pending，实际 %+v", state)
	}
	if pendingPoll["deviceName"] != "Pod桌面端" {
		t.Fatalf("轮询 pending 时应按 platform 返回服务端默认设备名 Pod桌面端: %s", recorder.Body.String())
	}
	if _, exists := pendingPoll["code"]; exists {
		t.Fatalf("轮询 pending 响应不应再包含 code: %s", recorder.Body.String())
	}
	// 无 token 轮询 → 404 device_request_not_found（不暴露存在性）。
	recorder = env.doJSON(t, http.MethodGet, "/auth/device-requests/"+requestID, nil, nil)
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("无 token 轮询应 404，实际 %d: %s", recorder.Code, recorder.Body.String())
	}

	// 老设备 pending 列表（app token）。
	recorder = env.doJSON(t, http.MethodGet, "/auth/device-requests", nil, map[string]string{
		"Authorization": "Bearer " + account.Token,
	})
	if recorder.Code != http.StatusOK {
		t.Fatalf("pending 列表应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	requests, _ := decodeMap(t, recorder)["requests"].([]any)
	if len(requests) != 1 {
		t.Fatalf("pending 列表应有 1 条: %s", recorder.Body.String())
	}
	if item, _ := requests[0].(map[string]any); item == nil {
		t.Fatalf("pending 列表项类型异常: %s", recorder.Body.String())
	} else if _, exists := item["code"]; exists {
		t.Fatalf("pending 列表项不应再包含 code: %s", recorder.Body.String())
	} else if item["deviceName"] != "Pod桌面端" {
		t.Fatalf("pending 列表 deviceName 应为服务端默认名 Pod桌面端: %s", recorder.Body.String())
	}

	// 批准：app 设备 d1 私钥签 pod-v4-approve-device（绑定 requestId/公钥/指纹/roles）。
	approveAt := time.Now().UnixMilli()
	approveCanonical, authErr := auth.CanonicalApproveDevice(account.AccountID, requestID,
		newDevicePub, fingerprint, []string{string(auth.RoleHarness)}, approveAt)
	if authErr != nil {
		t.Fatalf("CanonicalApproveDevice: %+v", authErr)
	}
	recorder = env.doJSON(t, http.MethodPost, "/auth/device-requests/"+requestID+"/approve", map[string]any{
		"at": approveAt, "signature": signCanonicalAPI(account.DeviceKey, approveCanonical),
	}, map[string]string{"Authorization": "Bearer " + account.Token})
	if recorder.Code != http.StatusOK {
		t.Fatalf("批准应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	approved := decodeMap(t, recorder)
	if approved["state"] != "approved" || approved["deviceId"] != plannedDeviceID {
		t.Fatalf("批准响应不符: %s", recorder.Body.String())
	}

	// 轮询 approved + deviceId。
	recorder = env.doJSON(t, http.MethodGet, "/auth/device-requests/"+requestID, nil, map[string]string{
		"Authorization": "Bearer " + requestToken,
	})
	if recorder.Code != http.StatusOK {
		t.Fatalf("批准后轮询应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	status := decodeMap(t, recorder)
	if status["state"] != "approved" || status["deviceId"] != plannedDeviceID {
		t.Fatalf("批准后轮询应 approved: %s", recorder.Body.String())
	}
	if _, exists := status["code"]; exists {
		t.Fatalf("批准后轮询响应不应再包含 code: %s", recorder.Body.String())
	}
	if status["deviceName"] != "Pod桌面端" {
		t.Fatalf("批准后轮询 deviceName 应保持默认名 Pod桌面端: %s", recorder.Body.String())
	}

	// 新设备用 role=harness 走 challenge/login（device_roles 由批准事务写入）。
	recorder = env.doJSON(t, http.MethodPost, "/auth/challenge", map[string]any{
		"accountId": account.AccountID, "deviceId": plannedDeviceID,
	}, nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("新设备 challenge 应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	payload := decodeMap(t, recorder)
	nonce, _ := payload["nonce"].(string)
	at := int64(payload["at"].(float64))
	canonical := auth.CanonicalLoginV4(account.AccountID, plannedDeviceID, auth.RoleHarness, nonce, at)
	recorder = env.doJSON(t, http.MethodPost, "/auth/login", map[string]any{
		"accountId": account.AccountID, "deviceId": plannedDeviceID, "role": string(auth.RoleHarness),
		"nonce": nonce, "at": at, "signature": signCanonicalAPI(newDeviceKey, canonical),
	}, nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("新设备 harness 登录应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	if role := decodeMap(t, recorder)["role"]; role != string(auth.RoleHarness) {
		t.Fatalf("新设备登录 role 应为 harness，实际 %+v", role)
	}

	// 批准后设备行使用服务端默认名（客户端创建 pending 时未上传 name）。
	recorder = env.doJSON(t, http.MethodGet, "/auth/devices", nil, map[string]string{
		"Authorization": "Bearer " + account.Token,
	})
	if recorder.Code != http.StatusOK {
		t.Fatalf("GET /auth/devices 应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	devices, _ := decodeMap(t, recorder)["devices"].([]any)
	foundApproved := false
	for _, rawDevice := range devices {
		device, _ := rawDevice.(map[string]any)
		if device["deviceId"] != plannedDeviceID {
			continue
		}
		foundApproved = true
		if device["name"] != "Pod桌面端" || device["platform"] != "windows" {
			t.Fatalf("批准后的新设备应带默认名 Pod桌面端/windows: %+v", device)
		}
	}
	if !foundApproved {
		t.Fatalf("GET /auth/devices 未找到批准后的新设备 %s: %s", plannedDeviceID, recorder.Body.String())
	}
}

// TestRenameDeviceV4HTTP 覆盖 PATCH /auth/devices/{id} 收紧：仅当前设备可改名（其它设备 → 403
// forbidden_device）；当前设备 trim/1–32 校验/成功语义；未知/跨账号 → 404；改名不改其它设备名。
func TestRenameDeviceV4HTTP(t *testing.T) {
	env := newV4APITestEnv(t)
	ctx := context.Background()
	account := env.registerAccount(t, "阿岚")
	other := env.registerAccount(t, "小满")

	// 直接 seed 本账号第二台未吊销 app 设备（d2），用于覆盖「改别的设备」被拒绝。
	_, secondPub := newAPIKeyPair(t)
	var secondDeviceID string
	if err := env.db.WithinTx(ctx, func(tx *store.Tx) error {
		id, err := store.NextID(ctx, tx, store.SeqDevice, time.Now().UnixMilli())
		secondDeviceID = id
		return err
	}); err != nil {
		t.Fatalf("allocate second device id: %v", err)
	}
	if err := store.CreateDevice(ctx, env.db, &store.Device{
		ID: secondDeviceID, AccountID: account.AccountID, Pubkey: secondPub,
		Fingerprint: "0000000000000002", Name: "第二台旧名字", Platform: strPtrAPI("windows"),
		CreatedAt: time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("create second device: %v", err)
	}
	if err := store.AddDeviceRole(ctx, env.db, secondDeviceID, string(auth.RoleApp), time.Now().UnixMilli()); err != nil {
		t.Fatalf("add second device role: %v", err)
	}
	authHeader := map[string]string{"Authorization": "Bearer " + account.Token}

	// 改本账号另一台未吊销设备 → 403 forbidden_device；名字不变。
	recorder := env.doJSON(t, http.MethodPatch, "/auth/devices/"+secondDeviceID,
		map[string]any{"name": "越权改名"}, authHeader)
	if recorder.Code != http.StatusForbidden || decodeMap(t, recorder)["code"] != "forbidden_device" {
		t.Fatalf("改其它设备应 403 forbidden_device，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	if device, err := store.GetDevice(ctx, env.db, account.AccountID, secondDeviceID); err != nil || device.Name != "第二台旧名字" {
		t.Fatalf("被拒绝的改名不应修改设备名: %+v err=%v", device, err)
	}
	// 跨账号/未知设备 → 404 device_not_found（不泄露存在性）。
	recorder = env.doJSON(t, http.MethodPatch, "/auth/devices/"+other.DeviceID,
		map[string]any{"name": "跨账号改名"}, authHeader)
	if recorder.Code != http.StatusNotFound || decodeMap(t, recorder)["code"] != "device_not_found" {
		t.Fatalf("跨账号改名应 404 device_not_found，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	recorder = env.doJSON(t, http.MethodPatch, "/auth/devices/d99",
		map[string]any{"name": "未知设备"}, authHeader)
	if recorder.Code != http.StatusNotFound || decodeMap(t, recorder)["code"] != "device_not_found" {
		t.Fatalf("未知设备改名应 404 device_not_found，实际 %d: %s", recorder.Code, recorder.Body.String())
	}

	// 当前设备：trim 后保存；可改；响应 current=true。
	recorder = env.doJSON(t, http.MethodPatch, "/auth/devices/"+account.DeviceID,
		map[string]any{"name": "  我的电脑  "}, authHeader)
	if recorder.Code != http.StatusOK {
		t.Fatalf("当前设备改名应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	renamed := decodeMap(t, recorder)
	deviceView, _ := renamed["device"].(map[string]any)
	if renamed["ok"] != true || deviceView == nil || deviceView["name"] != "我的电脑" ||
		deviceView["deviceId"] != account.DeviceID || deviceView["current"] != true {
		t.Fatalf("当前设备改名响应不符: %s", recorder.Body.String())
	}
	// 非法当前设备名 → 400 invalid_device_name；未知字段/空体不改变服务端名。
	for _, badName := range []any{"", "   ", strings.Repeat("长", 33)} {
		recorder = env.doJSON(t, http.MethodPatch, "/auth/devices/"+account.DeviceID,
			map[string]any{"name": badName}, authHeader)
		if recorder.Code != http.StatusBadRequest || decodeMap(t, recorder)["code"] != "invalid_device_name" {
			t.Fatalf("当前设备非法名 %v 应 400 invalid_device_name，实际 %d: %s", badName, recorder.Code, recorder.Body.String())
		}
	}
	// 设备列表：当前设备显示新名，另一台未受影响。
	recorder = env.doJSON(t, http.MethodGet, "/auth/devices", nil, authHeader)
	if recorder.Code != http.StatusOK {
		t.Fatalf("GET /auth/devices 应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
	}
	devices, _ := decodeMap(t, recorder)["devices"].([]any)
	names := map[string]string{}
	for _, raw := range devices {
		device, _ := raw.(map[string]any)
		if id, _ := device["deviceId"].(string); id != "" {
			names[id], _ = device["name"].(string)
		}
	}
	if names[account.DeviceID] != "我的电脑" || names[secondDeviceID] != "第二台旧名字" {
		t.Fatalf("设备列表名字不符: %+v", names)
	}
}

// strPtrAPI 返回字符串指针（测试用）。
func strPtrAPI(value string) *string { return &value }

// TestRegisterDeviceNameServerDefaultV4HTTP 覆盖注册默认设备名：客户端不再上传 name（旧客户端多送
// name 字段被忽略），由服务端按 platform 分配（android → Pod移动端；缺省平台 → Pod桌面端）。
func TestRegisterDeviceNameServerDefaultV4HTTP(t *testing.T) {
	env := newV4APITestEnv(t)
	register := func(t *testing.T, device map[string]any) map[string]any {
		t.Helper()
		deviceKey, devicePub := newAPIKeyPair(t)
		_ = deviceKey
		recoveryKey, recoveryPub := newAPIKeyPair(t)
		at := time.Now().UnixMilli()
		proof := auth.RecoveryProofInput{
			At:        at,
			Signature: signCanonicalAPI(recoveryKey, auth.CanonicalRecoveryProof(recoveryPub, at)),
		}
		body := map[string]any{
			"password":       "correct-horse-9",
			"recoveryPubkey": recoveryPub,
			"recoveryProof":  proof,
			"device": map[string]any{
				"pubkey": devicePub,
			},
		}
		for key, value := range device {
			body["device"].(map[string]any)[key] = value
		}
		recorder := env.doJSON(t, http.MethodPost, "/auth/register", body, nil)
		if recorder.Code != http.StatusOK {
			t.Fatalf("注册应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
		}
		created := decodeMap(t, recorder)
		token, _ := created["token"].(string)
		recorder = env.doJSON(t, http.MethodGet, "/auth/me", nil, map[string]string{
			"Authorization": "Bearer " + token,
		})
		if recorder.Code != http.StatusOK {
			t.Fatalf("/auth/me 应 200，实际 %d: %s", recorder.Code, recorder.Body.String())
		}
		me := decodeMap(t, recorder)
		deviceView, _ := me["device"].(map[string]any)
		if deviceView == nil {
			t.Fatalf("/auth/me 缺 device: %s", recorder.Body.String())
		}
		return deviceView
	}

	// android：即使旧客户端仍上传 name，也被忽略；默认名为 Pod移动端。
	android := register(t, map[string]any{"platform": "android", "name": "旧客户端上传的名字"})
	if android["name"] != "Pod移动端" || android["platform"] != "android" {
		t.Fatalf("android 注册默认设备名应为 Pod移动端: %+v", android)
	}
	// 缺省 platform（且未上传 name）→ Pod桌面端。
	missing := register(t, nil)
	if missing["name"] != "Pod桌面端" || missing["platform"] != nil {
		t.Fatalf("缺省平台注册默认设备名应为 Pod桌面端 且 platform 为空: %+v", missing)
	}
}
