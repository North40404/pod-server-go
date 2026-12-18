package main

// SERVER-05 回归：app 发送 message/typing 时，origin device 的 app 连接不能收到回显；
// 同账号其它设备 app 连接与 harness 仍按原目标集合收 message。发送端连接通过 QueueFrames
// 直接观察（事件 → newDomainEmitter → Hub.PublishMessage/PublishTyping → enqueue，同步）。

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"pod-server-go/internal/domain"
	"pod-server-go/internal/sse"
)

type emitTestSink struct{}

func (emitTestSink) Write(p []byte) (int, error)      { return len(p), nil }
func (emitTestSink) Flush() error                     { return nil }
func (emitTestSink) SetWriteDeadline(time.Time) error { return nil }

func emitRegisterConn(t *testing.T, hub *sse.Hub, p sse.Principal) *sse.Conn {
	t.Helper()
	conn, err := hub.Register(context.Background(), p, emitTestSink{})
	if err != nil {
		t.Fatalf("Hub.Register(%+v): %v", p, err)
	}
	return conn
}

func TestDomainEmitterSkipsOriginDeviceForMessageAndTyping(t *testing.T) {
	hub := sse.New(sse.Config{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	t.Cleanup(func() { hub.CloseAll(sse.ClosedServerShutdown, 50*time.Millisecond) })

	senderConn := emitRegisterConn(t, hub, sse.Principal{AccountID: "acc0000000001", DeviceID: "d1", Role: sse.RoleApp})
	otherDeviceConn := emitRegisterConn(t, hub, sse.Principal{AccountID: "acc0000000001", DeviceID: "d2", Role: sse.RoleApp})
	otherAccountConn := emitRegisterConn(t, hub, sse.Principal{AccountID: "acc0000000002", DeviceID: "d9", Role: sse.RoleApp})
	harnessConn := emitRegisterConn(t, hub, sse.Principal{AccountID: "acc0000000001", DeviceID: "dh1", Role: sse.RoleHarness, HarnessID: "h1", Agents: []string{"a1"}})

	emitter := newDomainEmitter(hub, slog.New(slog.NewTextHandler(io.Discard, nil)))
	owner := "acc0000000001"
	ownerName := "阿岚"
	emitter(domain.Event{
		Kind:           domain.EventMessageCommitted,
		ConversationID: "c1",
		Message: &domain.Message{
			MessageID: "m1", ConversationID: "c1", Seq: 1,
			Sender: domain.Sender{Kind: domain.KindAccount, ID: &owner, Name: &ownerName},
			Text:   "hi", At: 1, Attachments: []domain.MessageAttachment{}, Mentions: []domain.MemberRef{},
		},
		Targets: domain.EventTargets{
			AccountIDs:      []string{"acc0000000001"},
			Agents:          []domain.AgentBinding{{AgentID: "a1", HarnessID: "h1", AccountID: "acc0000000001"}},
			SenderAccountID: "acc0000000001",
			OriginDeviceID:  "d1",
		},
	})
	if got := senderConn.QueueFrames(); got != 0 {
		t.Fatalf("发起设备 d1 的 app 连接不应收到自己的 message 帧，队列=%d", got)
	}
	if got := otherDeviceConn.QueueFrames(); got != 1 {
		t.Fatalf("同账号其它设备 d2 应收到 message 帧，队列=%d", got)
	}
	if got := harnessConn.QueueFrames(); got != 1 {
		t.Fatalf("承载 agent 的 harness 应收到 message 帧，队列=%d", got)
	}
	if got := otherAccountConn.QueueFrames(); got != 0 {
		t.Fatalf("无关账号不应收到 message 帧，队列=%d", got)
	}

	emitter(domain.Event{
		Kind:           domain.EventTyping,
		ConversationID: "c1",
		Typing:         &domain.TypingState{Member: domain.MemberRef{Kind: domain.KindAccount, ID: owner}, State: domain.TypingStart, ExpiresAt: 5000},
		Targets:        domain.EventTargets{AccountIDs: []string{"acc0000000001"}, OriginDeviceID: "d1"},
	})
	if got := senderConn.QueueFrames(); got != 0 {
		t.Fatalf("发起设备 d1 的 app 连接不应收到自己的 typing 帧，队列=%d", got)
	}
	if got := otherDeviceConn.QueueFrames(); got != 2 {
		t.Fatalf("同账号其它设备 d2 应收到 typing 帧（累计 2 帧），队列=%d", got)
	}
	if got := harnessConn.QueueFrames(); got != 1 {
		t.Fatalf("typing 不得下发 harness，队列=%d", got)
	}
	if got := otherAccountConn.QueueFrames(); got != 0 {
		t.Fatalf("无关账号不应收到 typing 帧，队列=%d", got)
	}
}
