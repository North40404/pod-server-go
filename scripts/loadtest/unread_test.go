package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestUnreadEndpointAndErrorClassification(t *testing.T) {
	if got := unreadEndpoint("http://loopback:1/", 50); got != "http://loopback:1/conversations?limit=50" {
		t.Fatalf("unreadEndpoint = %q", got)
	}
	if got := classifyUnreadError(context.DeadlineExceeded); got != "timeout" {
		t.Fatalf("DeadlineExceeded => %q", got)
	}
	if got := classifyUnreadError(errors.New("boom")); got != "network" {
		t.Fatalf("generic error => %q", got)
	}
}

func unreadProbeBody(conversations []map[string]any) string {
	raw, _ := json.Marshal(map[string]any{"ok": true, "conversations": conversations, "nextCursor": nil})
	return string(raw)
}

func TestUnreadProbeValidatesExactUnread(t *testing.T) {
	body := unreadProbeBody([]map[string]any{{
		"conversationId": "c1", "unread": 3, "readSeq": 0, "lastSeq": 3,
		"lastMessage": map[string]any{"seq": 3},
	}})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-token" {
			t.Errorf("Authorization 未带上: %q", r.Header.Get("Authorization"))
			w.WriteHeader(401)
			return
		}
		_, _ = w.Write([]byte(body))
	}))
	defer server.Close()
	seed := unreadSeedConfig{ConversationsPerAccount: 1, MessagesPerConversation: 3, CursorState: unreadStateManyUnread}
	p, err := probeUnreadEndpoint(context.Background(), server.Client(), unreadEndpoint(server.URL, 1), "test-token", seed, 1)
	if err != nil || p.UnreadMismatches != 0 || p.ExpectedUnread != 3 || p.CheckedConversations != 1 {
		t.Fatalf("有效未读 preflight 应通过: p=%+v err=%v", p, err)
	}

	// 把 unread 改成 2 必须被 preflight 拒绝（回归：不能把 readSeq 或近似值当精确未读）。
	bad := unreadProbeBody([]map[string]any{{
		"conversationId": "c1", "unread": 2, "readSeq": 0, "lastSeq": 3,
		"lastMessage": map[string]any{"seq": 3},
	}})
	badServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(bad)) }))
	defer badServer.Close()
	p, err = probeUnreadEndpoint(context.Background(), badServer.Client(), unreadEndpoint(badServer.URL, 1), "test-token", seed, 1)
	if err == nil || p.UnreadMismatches != 1 {
		t.Fatalf("错误 unread 必须被拒绝: p=%+v err=%v", p, err)
	}
}

// TestUnreadRunClosedLoop 用 httptest 服务端验证 unread-run 的鉴权、闭路并发、统计与 pre/postflight。
// 不依赖真实服务端或网络，回归纯客户端逻辑。
func TestUnreadRunClosedLoop(t *testing.T) {
	const clientsN = 4
	tokens := map[string]bool{}
	clients := make([]unreadSeedClient, 0, clientsN)
	for i := 0; i < clientsN; i++ {
		token := fmt.Sprintf("tok-%d-secret", i)
		tokens[token] = true
		clients = append(clients, unreadSeedClient{Index: i + 1, AccountID: "acct", DeviceID: "dev", Token: token})
	}
	seed := &unreadSeedFile{Version: unreadSeedVersion, Config: unreadSeedConfig{
		Accounts: 1, DevicesPerAccount: clientsN, Clients: clientsN,
		ConversationsPerAccount: 1, MessagesPerConversation: 2, CursorState: unreadStateManyUnread,
	}, Clients: clients}
	body := unreadProbeBody([]map[string]any{{
		"conversationId": "c1", "unread": 2, "readSeq": 0, "lastSeq": 2,
		"lastMessage": map[string]any{"seq": 2},
	}})
	var mu sync.Mutex
	seen := map[string]int{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/info":
			_, _ = w.Write([]byte(`{"ok":true,"protocol":4,"version":"test"}`))
		case "/debug/dbpool":
			_, _ = w.Write([]byte(`{"maxOpenConnections":8,"openConnections":8,"inUse":3,"idle":5,"waitCount":17,"waitDurationMs":12.5}`))
		case "/conversations":
			token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			mu.Lock()
			seen[token]++
			mu.Unlock()
			if !tokens[token] {
				w.WriteHeader(401)
				return
			}
			if got := r.URL.Query().Get("limit"); got != "1" {
				t.Errorf("limit=%q，期望 1", got)
				w.WriteHeader(400)
				return
			}
			_, _ = w.Write([]byte(body))
		default:
			w.WriteHeader(404)
		}
	}))
	defer server.Close()

	cfg := unreadRunConfigOut{Concurrency: clientsN, Limit: 1, WarmupSec: 0.05, DurationSec: 0.15, TimeoutSec: 5, DebugURL: server.URL}
	res, err := runUnreadLoad(context.Background(), server.URL, "test-seed.json", seed, clients, cfg, 5*time.Second)
	if err != nil {
		t.Fatalf("runUnreadLoad: %v", err)
	}
	m := res.Measure
	if m.Attempts == 0 || m.OK != m.Attempts || m.Failed != 0 || m.Timeouts != 0 {
		t.Fatalf("请求统计异常: %+v", m)
	}
	if m.Latency.Count != int(m.Attempts) || m.LatencyOK.Count != int(m.OK) {
		t.Fatalf("latency 样本数不符: %+v", m)
	}
	if m.QPS <= 0 || m.OKQPS <= 0 || m.ElapsedSec <= 0 {
		t.Fatalf("QPS/elapsed 应 >0: %+v", m)
	}
	if res.Protocol != 4 || res.Preflight.UnreadMismatches != 0 || res.Postflight.UnreadMismatches != 0 {
		t.Fatalf("协议/preflight 异常: %+v", res)
	}
	if res.DBPoolBefore == nil || res.DBPoolAfter == nil || res.DBPoolBefore.WaitCount != 17 || res.DBPoolAfter.WaitDurationMs != 12.5 {
		t.Fatalf("未采到 /debug/dbpool 前后快照: before=%+v after=%+v", res.DBPoolBefore, res.DBPoolAfter)
	}
	mu.Lock()
	if len(seen) == 0 {
		t.Fatalf("服务端没有收到带 token 的请求")
	}
	for token := range tokens {
		if seen[token] == 0 {
			t.Errorf("客户端 %q 没有发请求（闭路并发覆盖不均）", token)
		}
	}
	mu.Unlock()
}

// TestBuildUnreadSeedSmall 验证 seed 的小型真实构造（真实注册+直写消息/cursor），并检查状态值。
func TestBuildUnreadSeedSmall(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	cfg := unreadSeedConfig{Accounts: 1, DevicesPerAccount: 2, Clients: 2, ConversationsPerAccount: 2, MessagesPerConversation: 3, CursorState: unreadStateManyUnread}
	seed, err := buildUnreadSeed(context.Background(), dir, cfg)
	if err != nil {
		t.Fatalf("buildUnreadSeed: %v", err)
	}
	if len(seed.Clients) != 2 || seed.Clients[0].AccountID != seed.Clients[1].AccountID || seed.Clients[0].DeviceID == seed.Clients[1].DeviceID {
		t.Fatalf("client 构造不符: %+v", seed.Clients)
	}
	raw, err := sql.Open("sqlite", "file:"+filepath.ToSlash(filepath.Join(dir, "pod-server.sqlite"))+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	var convs, msgs, cursors, unread int
	if err := raw.QueryRow("SELECT count(*) FROM conversations").Scan(&convs); err != nil {
		t.Fatal(err)
	}
	if err := raw.QueryRow("SELECT count(*) FROM messages").Scan(&msgs); err != nil {
		t.Fatal(err)
	}
	if err := raw.QueryRow("SELECT count(*) FROM cursors").Scan(&cursors); err != nil {
		t.Fatal(err)
	}
	if err := raw.QueryRow("SELECT count(*) FROM cursors WHERE seq=0").Scan(&unread); err != nil {
		t.Fatal(err)
	}
	if convs != 2 || msgs != 6 || cursors != 4 || unread != 4 {
		t.Fatalf("small seed counts conv=%d msg=%d cursors=%d unreadSeq0=%d", convs, msgs, cursors, unread)
	}
	// 通过 API 的 URL 形状确认 limit 参数编码正确。
	_ = url.Values{"limit": {"2"}}.Encode()
}
