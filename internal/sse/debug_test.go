// 本文件覆盖 SSE 排障埋点（debug.go）的契约：默认关闭时零统计；开启后能记录「入队→出队」慢等待
// 与慢写分段，供 cmd/pod-server 的 /debug/sse 暴露。
package sse

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"
)

// delaySink 是带固定写延迟的内存 Sink（模拟慢写，用于触发 SlowWrite 埋点）。
type delaySink struct {
	mu    sync.Mutex
	delay time.Duration
	buf   bytes.Buffer
}

func (s *delaySink) Write(payload []byte) (int, error) {
	time.Sleep(s.delay)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(payload)
}

func (s *delaySink) Flush() error                       { return nil }
func (s *delaySink) SetWriteDeadline(_ time.Time) error { return nil }

// TestDebugStatsDefaultOff 确认默认（Config.Debug=nil）下埋点完全关闭、统计恒为零。
func TestDebugStatsDefaultOff(t *testing.T) {
	hub := newTestHub(t, Config{})
	if hub.DebugEnabled() {
		t.Fatal("默认不应开启 SSE 埋点")
	}
	if got := hub.DebugStats(); got != (DebugStats{}) {
		t.Fatalf("未开启埋点时应返回零值，实际 %+v", got)
	}
	conn, sink := registerConn(t, hub, appPrincipal("acc0000000001", "d1"))
	handoff(t, conn)
	publishMessage(t, hub, MessageRouting{ConversationID: "c1", Seq: 1, AccountIDs: []string{"acc0000000001"}},
		messagePayload(t, "c1", 1, "account", "acc0000000001"), 1)
	waitFor(t, sink, `"seq":1`)
	if got := hub.DebugStats(); got != (DebugStats{}) {
		t.Fatalf("未开启埋点时统计应保持零值，实际 %+v", got)
	}
}

// TestDebugStatsRecordsSlowQueueWait 确认 writer 被阻塞期间入队的帧会被记为慢队列等待。
func TestDebugStatsRecordsSlowQueueWait(t *testing.T) {
	hub := newTestHub(t, Config{Debug: &DebugOptions{
		SlowQueueWait: time.Millisecond,
		SlowWrite:     time.Hour, // 本用例不关心慢写
	}})
	if !hub.DebugEnabled() {
		t.Fatal("Debug 注入后应开启埋点")
	}
	conn, sink := registerConn(t, hub, appPrincipal("acc0000000001", "d1"))
	gate := make(chan struct{})
	sink.setGate(gate)
	handoff(t, conn)

	// 第一帧让 writer 阻塞在 Sink.Write（持有 gate）。
	publishMessage(t, hub, MessageRouting{ConversationID: "c1", Seq: 1, AccountIDs: []string{"acc0000000001"}},
		messagePayload(t, "c1", 1, "account", "acc0000000001"), 1)
	waitUntil(t, "writer 开始第一帧写", func() bool { return sink.writesStarted.Load() >= 1 })

	// 第二帧在 writer 阻塞期间入队：入队→出队等待会超过 1ms 阈值。
	publishMessage(t, hub, MessageRouting{ConversationID: "c1", Seq: 2, AccountIDs: []string{"acc0000000001"}},
		messagePayload(t, "c1", 2, "account", "acc0000000001"), 1)
	time.Sleep(20 * time.Millisecond)
	close(gate)
	waitFor(t, sink, `"seq":2`)

	stats := hub.DebugStats()
	if stats.SlowQueueWait < 1 {
		t.Fatalf("应记录至少 1 次慢队列等待，实际 %+v", stats)
	}
	if stats.QueueWaitMaxMs < 1 {
		t.Fatalf("QueueWaitMaxMs 应 >= 1ms（实际 %.3f）", stats.QueueWaitMaxMs)
	}
}

// TestDebugStatsRecordsSlowWrite 确认单帧写超过阈值时会被记录（并给出分段最大值）。
func TestDebugStatsRecordsSlowWrite(t *testing.T) {
	hub := newTestHub(t, Config{Debug: &DebugOptions{
		SlowQueueWait: time.Hour, // 本用例不关心队列等待
		SlowWrite:     time.Millisecond,
	}})
	sink := &delaySink{delay: 5 * time.Millisecond}
	conn, err := hub.Register(context.Background(), appPrincipal("acc0000000001", "d1"), sink)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	handoff(t, conn)
	publishMessage(t, hub, MessageRouting{ConversationID: "c1", Seq: 1, AccountIDs: []string{"acc0000000001"}},
		messagePayload(t, "c1", 1, "account", "acc0000000001"), 1)

	waitUntil(t, "记录慢写", func() bool { return hub.DebugStats().SlowWrite >= 1 })
	stats := hub.DebugStats()
	if stats.WriteMaxMs < 1 {
		t.Fatalf("WriteMaxMs 应 >= 1ms（实际 %.3f）", stats.WriteMaxMs)
	}
	// 收尾：关闭 hub 让 writer 退出（避免 goroutine 泄漏影响其它用例）。
	hub.CloseAll(ClosedServerShutdown, 50*time.Millisecond)
}
