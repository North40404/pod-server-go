// 本文件覆盖 internal/sse 的核心约定：帧编码（7 类/data-only/hello.protocol=4）、连接注册与
// 订阅过滤（app 按账号、harness 按承载 agent、read/typing 不下发 harness）、连接上限 10/2/2、
// 慢消费者背压断开（closed{slow_consumer}）、补发顺序与水位去重、心跳只写注释行不写事件、
// 优雅关闭 closed{server_shutdown}。
package sse

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// testSink 是内存 Sink：记录写入字节与 flush 次数；gate 未关闭时 Write 阻塞（模拟慢消费者）。
type testSink struct {
	mu       sync.Mutex
	buffer   bytes.Buffer
	flushes  int
	gate     chan struct{}
	writeErr error

	writesStarted atomic.Int64
}

// newTestSink 构造不阻塞的内存 Sink。
func newTestSink() *testSink { return &testSink{} }

// setGate 设置写阻塞闸门（模拟慢消费者；必须在 Handoff 前调用）。
func (s *testSink) setGate(gate chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gate = gate
}

func (s *testSink) Write(payload []byte) (int, error) {
	s.writesStarted.Add(1)
	s.mu.Lock()
	gate := s.gate
	s.mu.Unlock()
	if gate != nil {
		<-gate
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.writeErr != nil {
		return 0, s.writeErr
	}
	return s.buffer.Write(payload)
}

func (s *testSink) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.flushes++
	return nil
}

func (s *testSink) SetWriteDeadline(time.Time) error { return nil }

// text 返回已写入字节（字符串快照）。
func (s *testSink) text() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buffer.String()
}

// setWriteErr 让后续写失败（模拟连接断开）。
func (s *testSink) setWriteErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writeErr = err
}

// discardLogger 返回丢弃日志的 slog.Logger（测试不污染输出）。
func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}

// newTestHub 构造测试 Hub（心跳默认拉长到 1h，避免干扰帧断言；用例按需覆盖）。
func newTestHub(t *testing.T, cfg Config) *Hub {
	t.Helper()
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = time.Hour
	}
	if cfg.Logger == nil {
		cfg.Logger = discardLogger()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	hub := New(cfg)
	t.Cleanup(func() { hub.CloseAll(ClosedServerShutdown, 50*time.Millisecond) })
	return hub
}

// registerConn 注册连接（失败即 Fatal），返回连接与 Sink。
func registerConn(t *testing.T, hub *Hub, principal Principal) (*Conn, *testSink) {
	t.Helper()
	sink := newTestSink()
	conn, err := hub.Register(context.Background(), principal, sink)
	if err != nil {
		t.Fatalf("Register(%+v): %v", principal, err)
	}
	return conn, sink
}

// appPrincipal 构造 app 连接身份。
func appPrincipal(accountID, deviceID string) Principal {
	return Principal{AccountID: accountID, DeviceID: deviceID, Role: RoleApp}
}

// harnessPrincipal 构造 harness 连接身份。
func harnessPrincipal(accountID, deviceID, harnessID string, agents ...string) Principal {
	return Principal{AccountID: accountID, DeviceID: deviceID, Role: RoleHarness,
		HarnessID: harnessID, Agents: agents}
}

// helloFor 按角色构造 hello 帧（测试用固定 rev/serverTime）。
func helloFor(principal Principal, replaying bool) Frame {
	if principal.Role == RoleHarness {
		return NewHarnessHello(principal, 100, 1, replaying, 30, 90)
	}
	return NewAppHello(principal, 100, 1, replaying)
}

// writeHandshakeFrame 用 handler 语义直写一帧（必须在 Handoff 之前调用）。
func writeHandshakeFrame(t *testing.T, conn *Conn, frame Frame) {
	t.Helper()
	encoded, err := EncodeFrame(frame)
	if err != nil {
		t.Fatalf("EncodeFrame(%s): %v", frame.FrameKind(), err)
	}
	if err := conn.WriteHandshake(encoded); err != nil {
		t.Fatalf("WriteHandshake(%s): %v", frame.FrameKind(), err)
	}
}

// handoff 移交写权（失败即 Fatal）。
func handoff(t *testing.T, conn *Conn) {
	t.Helper()
	if err := conn.Handoff(); err != nil {
		t.Fatalf("Handoff: %v", err)
	}
}

// waitDone 等待连接注销（writer 退出或强制注销）。
func waitDone(t *testing.T, conn *Conn) {
	t.Helper()
	select {
	case <-conn.Done():
	case <-time.After(3 * time.Second):
		t.Fatalf("连接 %d 未在 3s 内结束", conn.ID())
	}
}

// waitFor 轮询等待文本出现。
func waitFor(t *testing.T, sink *testSink, substring string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(sink.text(), substring) {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("等待 %q 超时，已收到 %q", substring, sink.text())
}

// waitUntil 轮询等待条件成立。
func waitUntil(t *testing.T, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("等待条件超时：%s", description)
}

// decodeFrames 解析 Sink 文本中的 data-only 帧；心跳注释行跳过。
func decodeFrames(t *testing.T, payload string) []map[string]any {
	t.Helper()
	blocks := strings.Split(payload, "\n\n")
	frames := make([]map[string]any, 0, len(blocks))
	for _, block := range blocks {
		block = strings.TrimSpace(block)
		if block == "" || strings.HasPrefix(block, ":") {
			continue
		}
		if !strings.HasPrefix(block, "data: ") {
			t.Fatalf("帧缺少 data: 前缀: %q", block)
		}
		var frame map[string]any
		if err := json.Unmarshal([]byte(strings.TrimPrefix(block, "data: ")), &frame); err != nil {
			t.Fatalf("帧 JSON 非法: %v (%q)", err, block)
		}
		frames = append(frames, frame)
	}
	return frames
}

// frameKind 取帧的 kind 字段。
func frameKind(frame map[string]any) string {
	kind, _ := frame["kind"].(string)
	return kind
}

// countKind 统计文本中某类帧的数量。
func countKind(t *testing.T, payload, kind string) int {
	t.Helper()
	count := 0
	for _, frame := range decodeFrames(t, payload) {
		if frameKind(frame) == kind {
			count++
		}
	}
	return count
}

// messageSeqs 返回文本中 message 帧的 seq 序列。
func messageSeqs(t *testing.T, payload string) []int64 {
	t.Helper()
	seqs := make([]int64, 0, 4)
	for _, frame := range decodeFrames(t, payload) {
		if frameKind(frame) != "message" {
			continue
		}
		message, ok := frame["message"].(map[string]any)
		if !ok {
			t.Fatalf("message 帧缺少 message 对象: %v", frame)
		}
		seq, ok := message["seq"].(float64)
		if !ok {
			t.Fatalf("message.seq 不是数字: %v", message["seq"])
		}
		seqs = append(seqs, int64(seq))
	}
	return seqs
}

// messagePayload 构造协议 §4.2 的 Message JSON（只含本包断言所需字段）。
func messagePayload(t *testing.T, conversationID string, seq int64, senderKind, senderID string) json.RawMessage {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"messageId":      "m" + strconv.FormatInt(seq, 10),
		"conversationId": conversationID,
		"seq":            seq,
		"sender":         map[string]any{"kind": senderKind, "id": senderID},
		"text":           "text-" + strconv.FormatInt(seq, 10),
		"at":             int64(1),
		"attachments":    []any{},
		"mentions":       []any{},
	})
	if err != nil {
		t.Fatalf("编码消息负载: %v", err)
	}
	return json.RawMessage(payload)
}

// replayMessage 构造补发消息投影。
func replayMessage(t *testing.T, conversationID string, seq int64, senderKind, senderID string) ReplayMessage {
	t.Helper()
	return ReplayMessage{
		ConversationID: conversationID,
		Seq:            seq,
		SenderKind:     senderKind,
		SenderID:       senderID,
		Payload:        messagePayload(t, conversationID, seq, senderKind, senderID),
	}
}

// publishMessage 发布一条消息并校验错误与目标数。
func publishMessage(t *testing.T, hub *Hub, routing MessageRouting, payload json.RawMessage, wantTargets int) {
	t.Helper()
	delivered, err := hub.PublishMessage(routing, payload)
	if err != nil {
		t.Fatalf("PublishMessage(%s seq=%d): %v", routing.ConversationID, routing.Seq, err)
	}
	if delivered != wantTargets {
		t.Fatalf("PublishMessage(%s seq=%d) 投递 %d 个连接，期望 %d",
			routing.ConversationID, routing.Seq, delivered, wantTargets)
	}
}

// expectRegisterError 断言注册失败且错误类别匹配。
func expectRegisterError(t *testing.T, hub *Hub, principal Principal, want error) {
	t.Helper()
	conn, err := hub.Register(context.Background(), principal, newTestSink())
	if conn != nil {
		t.Fatalf("期望注册失败，实际返回连接 %d", conn.ID())
	}
	if !errors.Is(err, want) {
		t.Fatalf("注册错误 = %v，期望 %v", err, want)
	}
}

// fakeReplaySource 是 ReplaySource 的内存实现（按会话给出消息，并记录请求）。
type fakeReplaySource struct {
	mu       sync.Mutex
	messages map[string][]ReplayMessage
	requests []ReplayRequest
	err      error
}

func newFakeReplaySource() *fakeReplaySource {
	return &fakeReplaySource{messages: make(map[string][]ReplayMessage)}
}

func (f *fakeReplaySource) Replay(_ context.Context, request ReplayRequest) ([]ReplayMessage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, request)
	if f.err != nil {
		return nil, f.err
	}
	all := f.messages[request.ConversationID]
	result := make([]ReplayMessage, 0, len(all))
	for _, message := range all {
		if message.Seq <= request.AfterSeq {
			continue
		}
		if len(result) >= request.Limit {
			break
		}
		result = append(result, message)
	}
	return result, nil
}

// lastRequest 返回最后一次补发请求。
func (f *fakeReplaySource) lastRequest(t *testing.T) ReplayRequest {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.requests) == 0 {
		t.Fatalf("ReplaySource 未收到请求")
	}
	return f.requests[len(f.requests)-1]
}

// mustEncode 编码帧或 Fatal。
func mustEncode(t *testing.T, frame Frame) []byte {
	t.Helper()
	encoded, err := EncodeFrame(frame)
	if err != nil {
		t.Fatalf("EncodeFrame(%s): %v", frame.FrameKind(), err)
	}
	return encoded
}

// mustState 构造 state 帧或 Fatal。
func mustState(t *testing.T, rev int64, reason StateReason) StateFrame {
	t.Helper()
	frame, err := NewStateFrame(rev, reason)
	if err != nil {
		t.Fatalf("NewStateFrame: %v", err)
	}
	return frame
}

// ---------------------------------------------------------------------------
// 帧编码
// ---------------------------------------------------------------------------

func TestEncodeFrameContract(t *testing.T) {
	appHello := NewAppHello(Principal{AccountID: "acc0000000001", DeviceID: "d1", Role: RoleApp},
		100, 1766580000000, false)
	encoded, err := EncodeFrame(appHello)
	if err != nil {
		t.Fatalf("EncodeFrame(app hello): %v", err)
	}
	text := string(encoded)
	if !strings.HasPrefix(text, "data: ") || !strings.HasSuffix(text, "\n\n") {
		t.Fatalf("线格式必须是 data: <JSON>\\n\\n，实际 %q", text)
	}
	payload := strings.TrimSuffix(strings.TrimPrefix(text, "data: "), "\n\n")
	if strings.Contains(payload, "\n") {
		t.Fatalf("JSON 必须是单行，实际含换行: %q", payload)
	}
	for _, forbidden := range []string{"event:", "id:", "retry:"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("帧不得包含 %q 行: %q", forbidden, text)
		}
	}
	var hello map[string]any
	if err := json.Unmarshal([]byte(payload), &hello); err != nil {
		t.Fatalf("hello JSON 非法: %v", err)
	}
	if hello["kind"] != "hello" || hello["role"] != "app" || hello["protocol"] != float64(ProtocolVersion) {
		t.Fatalf("hello 字段非法: %v", hello)
	}
	if hello["replaying"] != false || hello["replayMax"] != float64(ReplayMax) {
		t.Fatalf("hello replaying/replayMax 非法: %v", hello)
	}
	for _, absent := range []string{"harnessId", "agents", "heartbeatIntervalSec", "offlineAfterSec"} {
		if _, exists := hello[absent]; exists {
			t.Fatalf("app hello 不得包含 %s: %v", absent, hello)
		}
	}

	harnessHello := NewHarnessHello(harnessPrincipal("acc0000000001", "d3", "h1", "a1", "a2"),
		100, 1766580000000, false, 30, 90)
	harnessText := string(mustEncode(t, harnessHello))
	var harnessJSON map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSuffix(strings.TrimPrefix(harnessText, "data: "), "\n\n")), &harnessJSON); err != nil {
		t.Fatalf("harness hello JSON 非法: %v", err)
	}
	if harnessJSON["role"] != "harness" || harnessJSON["harnessId"] != "h1" {
		t.Fatalf("harness hello 字段非法: %v", harnessJSON)
	}
	agents, ok := harnessJSON["agents"].([]any)
	if !ok || len(agents) != 2 {
		t.Fatalf("harness hello.agents 必须有 2 项: %v", harnessJSON["agents"])
	}
	if harnessJSON["heartbeatIntervalSec"] != float64(30) || harnessJSON["offlineAfterSec"] != float64(90) {
		t.Fatalf("harness hello 心跳/离线阈值非法: %v", harnessJSON)
	}

	messageFrame, err := NewMessageFrame("c1", json.RawMessage(`{ "messageId":"m1", "seq":1 }`))
	if err != nil {
		t.Fatalf("NewMessageFrame: %v", err)
	}
	typingFrame, err := NewTypingFrame("c1", MemberRef{Kind: "account", ID: "acc0000000002"}, TypingStart, 10)
	if err != nil {
		t.Fatalf("NewTypingFrame: %v", err)
	}
	stateFrame := mustState(t, 101, StateRevChanged)
	closedFrame, err := NewClosedFrame(ClosedSlowConsumer, nil)
	if err != nil {
		t.Fatalf("NewClosedFrame: %v", err)
	}
	friendFrame, err := NewFriendFrame("request", 5, map[string]any{
		"request": map[string]any{"requestId": "fr1"},
	})
	if err != nil {
		t.Fatalf("NewFriendFrame: %v", err)
	}

	cases := []struct {
		name  string
		frame Frame
		kind  string
	}{
		{"hello", appHello, "hello"},
		{"message", messageFrame, "message"},
		{"read", NewReadFrame("c1", 2, "d1", 3), "read"},
		{"typing", typingFrame, "typing"},
		{"state", stateFrame, "state"},
		{"closed", closedFrame, "closed"},
		{"friend", friendFrame, "friend"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			frames := decodeFrames(t, string(mustEncode(t, testCase.frame)))
			if len(frames) != 1 || frameKind(frames[0]) != testCase.kind {
				t.Fatalf("编码结果 kind 非法: %v", frames)
			}
		})
	}

	// friend 帧附加字段平铺，不得嵌套。
	var friendJSON map[string]any
	friendText := string(mustEncode(t, friendFrame))
	if err := json.Unmarshal([]byte(strings.TrimSuffix(strings.TrimPrefix(friendText, "data: "), "\n\n")), &friendJSON); err != nil {
		t.Fatalf("friend JSON 非法: %v", err)
	}
	if friendJSON["sub"] != "request" || friendJSON["at"] != float64(5) {
		t.Fatalf("friend 固定字段非法: %v", friendJSON)
	}
	if _, ok := friendJSON["request"].(map[string]any); !ok {
		t.Fatalf("friend 附加字段必须平铺: %v", friendJSON)
	}

	// §5.5 枚举外 reason 必须拒绝。
	if _, err := NewClosedFrame("internal", nil); err == nil {
		t.Fatalf("closed.reason=internal 应被拒绝（§5.5 无 internal）")
	}
	if _, err := NewClosedFrame("superseded", nil); err == nil {
		t.Fatalf("closed.reason=superseded 应被拒绝（§5.5 无 superseded）")
	}
	if err := (ClosedFrame{Kind: "closed", Reason: "error"}).Validate(); err == nil {
		t.Fatalf("手写 closed 帧应校验失败")
	}
	if _, err := NewTypingFrame("c1", MemberRef{Kind: "account", ID: "acc0000000001"}, "typing", 1); err == nil {
		t.Fatalf("typing.state 非 start/stop 应被拒绝")
	}
	if _, err := NewMessageFrame("c1", json.RawMessage(`not-json`)); err == nil {
		t.Fatalf("非法 message 负载应被拒绝")
	}
	if _, err := NewFriendFrame("unknown", 1, nil); err == nil {
		t.Fatalf("friend.sub 枚举外应被拒绝")
	}
}

// ---------------------------------------------------------------------------
// since 解析
// ---------------------------------------------------------------------------

func TestParseSince(t *testing.T) {
	tooMany := make([]string, 0, MaxSinceItems+1)
	for index := 1; index <= MaxSinceItems+1; index++ {
		tooMany = append(tooMany, "c"+strconv.Itoa(index)+":0")
	}

	valid := []struct {
		raw  string
		want []SinceItem
	}{
		{raw: "", want: nil},
		{raw: "   ", want: nil},
		{raw: "c1:2", want: []SinceItem{{ConversationID: "c1", Seq: 2}}},
		{raw: "c1:2,c2:3", want: []SinceItem{{ConversationID: "c1", Seq: 2}, {ConversationID: "c2", Seq: 3}}},
		{raw: " c1:2 , c2:0 ", want: []SinceItem{{ConversationID: "c1", Seq: 2}, {ConversationID: "c2", Seq: 0}}},
		{raw: "c1:2,c1:5", want: []SinceItem{{ConversationID: "c1", Seq: 5}}},
		{raw: "c1:07", want: []SinceItem{{ConversationID: "c1", Seq: 7}}},
	}
	for _, testCase := range valid {
		items, err := ParseSince(testCase.raw)
		if err != nil {
			t.Fatalf("ParseSince(%q): %v", testCase.raw, err)
		}
		if len(items) != len(testCase.want) {
			t.Fatalf("ParseSince(%q) = %v，期望 %v", testCase.raw, items, testCase.want)
		}
		for index := range items {
			if items[index] != testCase.want[index] {
				t.Fatalf("ParseSince(%q) = %v，期望 %v", testCase.raw, items, testCase.want)
			}
		}
	}

	invalid := []string{
		"c1", "c1:", ":2", "c1:-1", "c1:abc", "c1:2,", ",c1:2", "c1:2,,c2:3",
		"c1:+2", "c1:2:3", "c 1:2", strings.Join(tooMany, ","),
	}
	for _, raw := range invalid {
		if _, err := ParseSince(raw); !errors.Is(err, ErrInvalidSince) {
			t.Fatalf("ParseSince(%.60q) 错误 = %v，期望 ErrInvalidSince", raw, err)
		}
	}
}

// ---------------------------------------------------------------------------
// 注册与订阅过滤
// ---------------------------------------------------------------------------

func TestHubRegisterAndSubscriptionFilter(t *testing.T) {
	hub := newTestHub(t, Config{})

	connA, sinkA := registerConn(t, hub, appPrincipal("acc0000000001", "d1"))
	connB, sinkB := registerConn(t, hub, appPrincipal("acc0000000001", "d2"))
	connC, sinkC := registerConn(t, hub, appPrincipal("acc0000000002", "d3"))
	connH, sinkH := registerConn(t, hub, harnessPrincipal("acc0000000001", "d4", "h1", "a1", "a2"))
	for _, conn := range []*Conn{connA, connB, connC, connH} {
		writeHandshakeFrame(t, conn, helloFor(conn.Principal(), false))
		handoff(t, conn)
	}

	// message：account 成员 app 连接 + agent 成员归属 harness；跳过发起连接。
	publishMessage(t, hub, MessageRouting{
		ConversationID: "c1", Seq: 1, Sender: SenderRef{Kind: "account", ID: "acc0000000002"},
		AccountIDs: []string{"acc0000000001", "acc0000000002"}, AgentIDs: []string{"a1"},
		ExcludeConnID: connA.ID(),
	}, messagePayload(t, "c1", 1, "account", "acc0000000002"), 3)
	waitFor(t, sinkB, `"seq":1`)
	waitFor(t, sinkC, `"seq":1`)
	waitFor(t, sinkH, `"seq":1`)
	if countKind(t, sinkA.text(), "message") != 0 {
		t.Fatalf("发起连接 A 不应收到自身消息: %q", sinkA.text())
	}

	// 不带 ExcludeConnID 时 A 也应收到（证明上一步是排除而非未命中目标）。
	publishMessage(t, hub, MessageRouting{
		ConversationID: "c1", Seq: 2, Sender: SenderRef{Kind: "account", ID: "acc0000000002"},
		AccountIDs: []string{"acc0000000001", "acc0000000002"}, AgentIDs: []string{"a1"},
	}, messagePayload(t, "c1", 2, "account", "acc0000000002"), 4)
	waitFor(t, sinkA, `"seq":2`)

	// harness 发送：跳过发送方 harness 全部连接（A7 去自身回显）。
	publishMessage(t, hub, MessageRouting{
		ConversationID: "c1", Seq: 3, Sender: SenderRef{Kind: "agent", ID: "a1"},
		AccountIDs: []string{"acc0000000001", "acc0000000002"}, AgentIDs: []string{"a1"},
		ExcludeHarnessID: "h1",
	}, messagePayload(t, "c1", 3, "agent", "a1"), 3)
	if countKind(t, sinkH.text(), "message") != 2 {
		t.Fatalf("harness 不应收到自身承载 agent 的消息: %q", sinkH.text())
	}

	// 未承载的 agent 不产生 harness 目标。
	publishMessage(t, hub, MessageRouting{
		ConversationID: "c1", Seq: 4, AccountIDs: []string{"acc0000000001"}, AgentIDs: []string{"a9"},
	}, messagePayload(t, "c1", 4, "account", "acc0000000001"), 2)

	// read：同账号其它 app 连接，排除发起设备，不下发 harness。
	delivered, err := hub.PublishRead(ReadRouting{
		AccountID: "acc0000000001", ConversationID: "c1", ReadSeq: 2, DeviceID: "d1", At: 5,
	})
	if err != nil || delivered != 1 {
		t.Fatalf("PublishRead 投递 %d（err=%v），期望仅 B（1）", delivered, err)
	}
	waitFor(t, sinkB, `"kind":"read"`)
	if countKind(t, sinkH.text(), "read") != 0 {
		t.Fatalf("read 不得下发 harness: %q", sinkH.text())
	}
	if countKind(t, sinkA.text(), "read") != 0 {
		t.Fatalf("read 不应回到发起设备 d1: %q", sinkA.text())
	}

	// typing：同会话其它 app 连接，不含发送连接，不下发 harness。
	delivered, err = hub.PublishTyping(TypingRouting{
		ConversationID: "c1", Member: MemberRef{Kind: "account", ID: "acc0000000002"}, State: TypingStart,
		ExpiresAt: 10, AccountIDs: []string{"acc0000000001", "acc0000000002"}, ExcludeConnID: connC.ID(),
	})
	if err != nil || delivered != 2 {
		t.Fatalf("PublishTyping 投递 %d（err=%v），期望 A/B（2）", delivered, err)
	}
	waitFor(t, sinkA, `"kind":"typing"`)
	if countKind(t, sinkH.text(), "typing") != 0 {
		t.Fatalf("typing 不得下发 harness: %q", sinkH.text())
	}
	if countKind(t, sinkC.text(), "typing") != 0 {
		t.Fatalf("typing 不应回发发送连接: %q", sinkC.text())
	}

	// state：受影响账号的 app + harness 连接。
	delivered, err = hub.PublishState([]string{"acc0000000001"}, 101, StateRevChanged)
	if err != nil || delivered != 3 {
		t.Fatalf("PublishState 投递 %d（err=%v），期望 A/B/H（3）", delivered, err)
	}
	waitFor(t, sinkH, `"reason":"rev_changed"`)
	if countKind(t, sinkC.text(), "state") != 0 {
		t.Fatalf("state 不应投给无关账号: %q", sinkC.text())
	}

	// friend：仅 app 连接。
	friendFrame, err := NewFriendFrame("request", 5, map[string]any{
		"request": map[string]any{"requestId": "fr1"},
	})
	if err != nil {
		t.Fatalf("NewFriendFrame: %v", err)
	}
	delivered, err = hub.PublishFriend([]string{"acc0000000001"}, friendFrame)
	if err != nil || delivered != 2 {
		t.Fatalf("PublishFriend 投递 %d（err=%v），期望 A/B（2）", delivered, err)
	}
	waitFor(t, sinkB, `"kind":"friend"`)
	if countKind(t, sinkH.text(), "friend") != 0 {
		t.Fatalf("friend 只投 app 连接，不应下发 harness: %q", sinkH.text())
	}

	// 在线快照。
	counts := hub.OnlineCounts()
	if counts.Total != 4 || counts.App != 3 || counts.Harness != 1 {
		t.Fatalf("OnlineCounts = %+v，期望 4/3/1", counts)
	}
	devices := hub.OnlineDevices("acc0000000001")
	if len(devices) != 2 || devices[0] != "d1" || devices[1] != "d2" {
		t.Fatalf("OnlineDevices(acc0000000001) = %v，期望 [d1 d2]", devices)
	}
	if !hub.HasLiveHarnessConn("h1") || hub.HasLiveHarnessConn("h2") {
		t.Fatalf("HasLiveHarnessConn 判定错误")
	}
}

// TestHubPublishAppStateOnlyApps 覆盖删除 agent 用的 app-only state 广播：只投受影响账号的 app 连接，
// 不下发 harness（不扰动 harness 订阅），也不投无关账号；对照 PublishState 仍投 app+harness。
func TestHubPublishAppStateOnlyApps(t *testing.T) {
	hub := newTestHub(t, Config{})
	connA, sinkA := registerConn(t, hub, appPrincipal("acc0000000001", "d1"))
	connB, sinkB := registerConn(t, hub, appPrincipal("acc0000000001", "d2"))
	connC, sinkC := registerConn(t, hub, appPrincipal("acc0000000002", "d3"))
	connH, sinkH := registerConn(t, hub, harnessPrincipal("acc0000000001", "d4", "h1", "a1", "a2"))
	for _, conn := range []*Conn{connA, connB, connC, connH} {
		writeHandshakeFrame(t, conn, helloFor(conn.Principal(), false))
		handoff(t, conn)
	}

	delivered, err := hub.PublishAppState([]string{"acc0000000001"}, 202, StateRevChanged)
	if err != nil || delivered != 2 {
		t.Fatalf("PublishAppState 投递 %d（err=%v），期望 A/B（2）", delivered, err)
	}
	waitFor(t, sinkA, `"kind":"state"`)
	waitFor(t, sinkB, `"kind":"state"`)
	if countKind(t, sinkH.text(), "state") != 0 {
		t.Fatalf("PublishAppState 不得下发 harness: %q", sinkH.text())
	}
	if countKind(t, sinkC.text(), "state") != 0 {
		t.Fatalf("PublishAppState 不应投给无关账号: %q", sinkC.text())
	}

	// 对照：PublishState（attach/detach/删 harness 等）仍投 app+harness 连接。
	delivered, err = hub.PublishState([]string{"acc0000000001"}, 203, StateRevChanged)
	if err != nil || delivered != 3 {
		t.Fatalf("PublishState 投递 %d（err=%v），期望 A/B/H（3）", delivered, err)
	}
	waitFor(t, sinkH, `"reason":"rev_changed"`)
}

// ---------------------------------------------------------------------------
// 连接上限（10/2/2 + harness 不占 app 配额）
// ---------------------------------------------------------------------------

func TestHubConnectionLimits(t *testing.T) {
	t.Run("per-account-app", func(t *testing.T) {
		hub := newTestHub(t, Config{})
		for index := 0; index < DefaultMaxAppPerAccount; index++ {
			conn, _ := registerConn(t, hub, appPrincipal("acc0000000001", "d"+strconv.Itoa(index)))
			closedConn := conn
			t.Cleanup(func() { hub.Unregister(closedConn) })
		}
		expectRegisterError(t, hub, appPrincipal("acc0000000001", "d99"), ErrLimitReached)
		// 其他账号不受影响。
		conn, _ := registerConn(t, hub, appPrincipal("acc0000000002", "d99"))
		t.Cleanup(func() { hub.Unregister(conn) })
	})

	t.Run("per-device-app", func(t *testing.T) {
		hub := newTestHub(t, Config{})
		for index := 0; index < DefaultMaxAppPerDevice; index++ {
			conn, _ := registerConn(t, hub, appPrincipal("acc0000000001", "d1"))
			closedConn := conn
			t.Cleanup(func() { hub.Unregister(closedConn) })
		}
		expectRegisterError(t, hub, appPrincipal("acc0000000001", "d1"), ErrLimitReached)
	})

	t.Run("per-harness-and-quota-separation", func(t *testing.T) {
		hub := newTestHub(t, Config{})
		// harness 不占 app 配额：10 条 app + 2 条 harness 可共存。
		for index := 0; index < DefaultMaxAppPerAccount; index++ {
			conn, _ := registerConn(t, hub, appPrincipal("acc0000000001", "d"+strconv.Itoa(index)))
			closedConn := conn
			t.Cleanup(func() { hub.Unregister(closedConn) })
		}
		for index := 0; index < DefaultMaxPerHarness; index++ {
			conn, _ := registerConn(t, hub, harnessPrincipal("acc0000000001", "dh"+strconv.Itoa(index), "h1", "a1"))
			closedConn := conn
			t.Cleanup(func() { hub.Unregister(closedConn) })
		}
		expectRegisterError(t, hub, harnessPrincipal("acc0000000001", "dh9", "h1", "a1"), ErrLimitReached)
		expectRegisterError(t, hub, appPrincipal("acc0000000001", "d99"), ErrLimitReached)
		counts := hub.OnlineCounts()
		if counts.App != DefaultMaxAppPerAccount || counts.Harness != DefaultMaxPerHarness {
			t.Fatalf("OnlineCounts = %+v，期望 app=10 harness=2", counts)
		}
	})

	t.Run("hub-closed-rejects", func(t *testing.T) {
		hub := newTestHub(t, Config{})
		hub.CloseAll(ClosedServerShutdown, time.Second)
		if !hub.Closed() {
			t.Fatalf("CloseAll 后 Hub.Closed() 应为 true")
		}
		expectRegisterError(t, hub, appPrincipal("acc0000000001", "d1"), ErrHubClosed)
	})

	t.Run("invalid-principal", func(t *testing.T) {
		hub := newTestHub(t, Config{})
		expectRegisterError(t, hub, Principal{AccountID: "acc0000000001"}, ErrInvalidPrincipal)
		expectRegisterError(t, hub, Principal{AccountID: "acc0000000001", DeviceID: "d1", Role: RoleHarness},
			ErrInvalidPrincipal)
	})
}

// ---------------------------------------------------------------------------
// 背压：慢消费者推 closed{slow_consumer} 后断开
// ---------------------------------------------------------------------------

func TestHubSlowConsumerDisconnect(t *testing.T) {
	hub := newTestHub(t, Config{
		Queue: QueueLimits{MaxFrames: 3, MaxBytes: 1 << 20, GlobalMaxBytes: 4 << 20, DropWatermark: 0.7},
	})
	conn, sink := registerConn(t, hub, appPrincipal("acc0000000001", "d1"))
	writeHandshakeFrame(t, conn, helloFor(conn.Principal(), false))

	// 握手完成后开启写阻塞：writer 的第一帧写会卡住（模拟慢消费者/停读）。
	gate := make(chan struct{})
	sink.setGate(gate)
	handoff(t, conn)

	publishMessage(t, hub, MessageRouting{
		ConversationID: "c1", Seq: 1, AccountIDs: []string{"acc0000000001"},
	}, messagePayload(t, "c1", 1, "account", "acc0000000002"), 1)
	waitUntil(t, "writer 进入写阻塞", func() bool { return sink.writesStarted.Load() >= 2 })

	// 队列上限 3 帧：继续发布直到 L 类帧溢出 → 慢消费者断开并清队列推 closed。
	for seq := int64(2); seq <= 6; seq++ {
		_, _ = hub.PublishMessage(MessageRouting{
			ConversationID: "c1", Seq: seq, AccountIDs: []string{"acc0000000001"},
		}, messagePayload(t, "c1", seq, "account", "acc0000000002"))
	}
	waitUntil(t, "慢消费者计数", func() bool { return hub.Stats().SlowConsumers == 1 })

	close(gate)
	waitDone(t, conn)

	frames := decodeFrames(t, sink.text())
	kinds := make([]string, 0, len(frames))
	for _, frame := range frames {
		kinds = append(kinds, frameKind(frame))
	}
	if len(kinds) == 0 || kinds[len(kinds)-1] != "closed" {
		t.Fatalf("最后一帧必须是 closed，实际 kinds=%v", kinds)
	}
	closed := frames[len(frames)-1]
	if closed["reason"] != "slow_consumer" {
		t.Fatalf("closed.reason = %v，期望 slow_consumer", closed["reason"])
	}
	if countKind(t, sink.text(), "message") != 1 {
		t.Fatalf("慢消费者应清空积压，只保留已开始写的第一帧，实际 %q", sink.text())
	}
	stats := hub.Stats()
	if stats.SlowConsumers != 1 {
		t.Fatalf("SlowConsumers = %d，期望 1", stats.SlowConsumers)
	}
	if stats.QueuedBytes != 0 {
		t.Fatalf("断开后全局队列字节应归零，实际 %d", stats.QueuedBytes)
	}
	if counts := hub.OnlineCounts(); counts.Total != 0 {
		t.Fatalf("断开后连接应注销，实际 %+v", counts)
	}
}

// ---------------------------------------------------------------------------
// 补发：先补发后实时、水位去重、harness 去自回声
// ---------------------------------------------------------------------------

func TestHubReplayOrderAndWatermark(t *testing.T) {
	hub := newTestHub(t, Config{})
	source := newFakeReplaySource()
	source.messages["c1"] = []ReplayMessage{
		replayMessage(t, "c1", 2, "account", "acc0000000002"),
		replayMessage(t, "c1", 3, "account", "acc0000000002"),
	}

	conn, sink := registerConn(t, hub, appPrincipal("acc0000000001", "d1"))
	items, err := ParseSince("c1:1")
	if err != nil {
		t.Fatalf("ParseSince: %v", err)
	}
	writeHandshakeFrame(t, conn, helloFor(conn.Principal(), true))

	// 注册后、补发期间的实时帧：seq=3 与补发重叠（应被水位去重），seq=4 是新增（应投递）。
	publishMessage(t, hub, MessageRouting{
		ConversationID: "c1", Seq: 3, AccountIDs: []string{"acc0000000001"},
	}, messagePayload(t, "c1", 3, "account", "acc0000000002"), 1)
	publishMessage(t, hub, MessageRouting{
		ConversationID: "c1", Seq: 4, AccountIDs: []string{"acc0000000001"},
	}, messagePayload(t, "c1", 4, "account", "acc0000000002"), 1)

	if err := Replay(context.Background(), conn, source, items); err != nil {
		t.Fatalf("Replay: %v", err)
	}
	request := source.lastRequest(t)
	if request.AfterSeq != 1 || request.Limit != ReplayMax || request.ConversationID != "c1" ||
		request.AccountID != "acc0000000001" || request.DeviceID != "d1" || request.Role != RoleApp {
		t.Fatalf("补发请求字段非法: %+v", request)
	}
	writeHandshakeFrame(t, conn, mustState(t, 100, StateReplayComplete))
	handoff(t, conn)

	waitFor(t, sink, `"seq":4`)
	waitUntil(t, "实时帧刷出", func() bool { return countKind(t, sink.text(), "message") == 3 })
	conn.Close(ClosedServerShutdown)
	waitDone(t, conn)

	frames := decodeFrames(t, sink.text())
	kinds := make([]string, 0, len(frames))
	for _, frame := range frames {
		kinds = append(kinds, frameKind(frame))
	}
	wantKinds := []string{"hello", "message", "message", "state", "message", "closed"}
	if len(kinds) != len(wantKinds) {
		t.Fatalf("帧序列 = %v，期望 %v", kinds, wantKinds)
	}
	for index := range wantKinds {
		if kinds[index] != wantKinds[index] {
			t.Fatalf("帧序列 = %v，期望 %v", kinds, wantKinds)
		}
	}
	seqs := messageSeqs(t, sink.text())
	wantSeqs := []int64{2, 3, 4}
	if len(seqs) != len(wantSeqs) {
		t.Fatalf("message seq 序列 = %v，期望 %v", seqs, wantSeqs)
	}
	for index := range wantSeqs {
		if seqs[index] != wantSeqs[index] {
			t.Fatalf("message seq 序列 = %v，期望 %v（补发升序、水位去重、实时衔接）", seqs, wantSeqs)
		}
	}
	if frames[3]["reason"] != string(StateReplayComplete) {
		t.Fatalf("replay_complete 位置/原因非法: %v", frames[3])
	}
}

func TestHubReplayHarnessEchoFilter(t *testing.T) {
	hub := newTestHub(t, Config{})
	source := newFakeReplaySource()
	source.messages["c2"] = []ReplayMessage{
		replayMessage(t, "c2", 1, "agent", "a1"), // 本 harness 承载 agent 发出 → 不补发
		replayMessage(t, "c2", 2, "account", "acc0000000001"),
	}

	conn, sink := registerConn(t, hub, harnessPrincipal("acc0000000001", "d3", "h1", "a1"))
	if _, err := ParseSince("c2"); err == nil {
		t.Fatalf("since=c2 应解析失败")
	}
	items, err := ParseSince("c2:0")
	if err != nil {
		t.Fatalf("ParseSince: %v", err)
	}
	writeHandshakeFrame(t, conn, helloFor(conn.Principal(), true))

	// 防御性场景：若发布侧未过滤，同 seq 的实时回声帧也应被水位丢弃。
	publishMessage(t, hub, MessageRouting{
		ConversationID: "c2", Seq: 1, AgentIDs: []string{"a1"},
	}, messagePayload(t, "c2", 1, "agent", "a1"), 1)

	if err := Replay(context.Background(), conn, source, items); err != nil {
		t.Fatalf("Replay: %v", err)
	}
	writeHandshakeFrame(t, conn, mustState(t, 100, StateReplayComplete))
	handoff(t, conn)

	waitFor(t, sink, `"seq":2`)
	waitUntil(t, "补发与回声处理完成", func() bool { return countKind(t, sink.text(), "message") == 1 })
	conn.Close(ClosedServerShutdown)
	waitDone(t, conn)

	seqs := messageSeqs(t, sink.text())
	if len(seqs) != 1 || seqs[0] != 2 {
		t.Fatalf("harness 补发 seq = %v，期望仅 [2]（去自回声 + 水位去重）", seqs)
	}
	if countKind(t, sink.text(), "read") != 0 || countKind(t, sink.text(), "typing") != 0 {
		t.Fatalf("harness 连接不得收到 read/typing: %q", sink.text())
	}
}

// ---------------------------------------------------------------------------
// 心跳只写注释行，不写事件帧
// ---------------------------------------------------------------------------

func TestHubHeartbeatDoesNotWriteEvents(t *testing.T) {
	hub := newTestHub(t, Config{HeartbeatInterval: 5 * time.Millisecond})
	conn, sink := registerConn(t, hub, appPrincipal("acc0000000001", "d1"))
	writeHandshakeFrame(t, conn, helloFor(conn.Principal(), false))
	handoff(t, conn)

	waitUntil(t, "至少 3 次心跳", func() bool {
		return strings.Count(sink.text(), KeepAliveLine) >= 3
	})
	frames := decodeFrames(t, sink.text())
	if len(frames) != 1 || frameKind(frames[0]) != "hello" {
		t.Fatalf("心跳期不应写事件帧，实际 data 帧 = %v", frames)
	}
	if !strings.Contains(sink.text(), ": keep-alive") {
		t.Fatalf("心跳必须是注释行 : keep-alive，实际 %q", sink.text())
	}

	conn.Close(ClosedServerShutdown)
	waitDone(t, conn)
	if countKind(t, sink.text(), "closed") != 1 {
		t.Fatalf("关闭时应写 closed 帧: %q", sink.text())
	}
}

// ---------------------------------------------------------------------------
// 优雅关闭与 CloseBy
// ---------------------------------------------------------------------------

func TestHubGracefulShutdown(t *testing.T) {
	hub := newTestHub(t, Config{})
	type fixture struct {
		conn *Conn
		sink *testSink
	}
	fixtures := make([]fixture, 0, 3)
	for index := 0; index < 3; index++ {
		conn, sink := registerConn(t, hub, appPrincipal("acc0000000001", "d"+strconv.Itoa(index)))
		writeHandshakeFrame(t, conn, helloFor(conn.Principal(), false))
		handoff(t, conn)
		fixtures = append(fixtures, fixture{conn: conn, sink: sink})
	}

	hub.CloseAll(ClosedServerShutdown, time.Second)
	for _, item := range fixtures {
		waitDone(t, item.conn)
		if countKind(t, item.sink.text(), "closed") != 1 {
			t.Fatalf("优雅关闭应推 closed 帧: %q", item.sink.text())
		}
		frames := decodeFrames(t, item.sink.text())
		closed := frames[len(frames)-1]
		if closed["reason"] != string(ClosedServerShutdown) {
			t.Fatalf("closed.reason = %v，期望 server_shutdown", closed["reason"])
		}
	}
	if counts := hub.OnlineCounts(); counts.Total != 0 {
		t.Fatalf("优雅关闭后连接应清空，实际 %+v", counts)
	}
	if hub.Stats().QueuedBytes != 0 {
		t.Fatalf("优雅关闭后全局队列字节应为 0，实际 %d", hub.Stats().QueuedBytes)
	}
}

func TestHubCloseByTokenAndDevice(t *testing.T) {
	hub := newTestHub(t, Config{})
	principalA := appPrincipal("acc0000000001", "d1")
	principalA.TokenID = "tok1"
	connA, sinkA := registerConn(t, hub, principalA)
	principalB := appPrincipal("acc0000000001", "d2")
	principalB.TokenID = "tok2"
	connB, sinkB := registerConn(t, hub, principalB)
	connH, sinkH := registerConn(t, hub, harnessPrincipal("acc0000000001", "d3", "h1", "a1"))
	for _, conn := range []*Conn{connA, connB, connH} {
		writeHandshakeFrame(t, conn, helloFor(conn.Principal(), false))
		handoff(t, conn)
	}

	if closed := hub.CloseBy(ConnFilter{TokenID: "tok1"}, ClosedTokenRevoked); closed != 1 {
		t.Fatalf("CloseBy(token) 关闭 %d 条，期望 1", closed)
	}
	waitDone(t, connA)
	if countKind(t, sinkA.text(), "closed") != 1 {
		t.Fatalf("token 吊销应推 closed: %q", sinkA.text())
	}
	if countKind(t, sinkB.text(), "closed") != 0 || countKind(t, sinkH.text(), "closed") != 0 {
		t.Fatalf("CloseBy(token) 不应关闭其它连接")
	}

	if closed := hub.CloseBy(ConnFilter{DeviceID: "d2", Role: RoleApp}, ClosedDeviceRevoked); closed != 1 {
		t.Fatalf("CloseBy(device) 关闭 %d 条，期望 1", closed)
	}
	waitDone(t, connB)
	if countKind(t, sinkB.text(), "closed") != 1 {
		t.Fatalf("设备吊销应推 closed: %q", sinkB.text())
	}
}

// 编译期断言：*testSink 实现 Sink。
var _ Sink = (*testSink)(nil)
