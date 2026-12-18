package domain_test

// SERVER-03 并发 SSE 顺序回归：同一个会话的 message 事件（即 SSE message 帧的唯一来源）
// 必须按 seq 升序发布。newDomainEmitter 同步调用 Hub.PublishMessage，因此 event handler 的
// 进入/完成顺序就是目标连接入队顺序；这里用一个对 seq=1 延迟等待 seq=2 的 emitter 强制
// 暴露「先提交 seq=1 的 goroutine 尚未 emit，seq=2 已提交并 emit」的竞态。

import (
	"context"
	"sync"
	"testing"
	"time"

	"pod-server-go/internal/domain"
)

func TestConcurrentSendPublishesMessageEventsInSeqOrder(t *testing.T) {
	f := newFixture(t)
	conv := f.createDMAgent()

	var mu sync.Mutex
	var emitted []int64
	seq1Entered := make(chan struct{})
	seq2Emitted := make(chan struct{})
	var once1, once2 sync.Once
	emit := func(event domain.Event) {
		if event.Kind != domain.EventMessageCommitted || event.Message == nil {
			return
		}
		seq := event.Message.Seq
		if seq == 1 {
			once1.Do(func() { close(seq1Entered) })
			// 若发布已按会话串行（修复后），seq=2 被锁挡住，最多等 1s 后继续；
			// 若未串行（修复前），seq=2 会立刻在另一 goroutine 中 emit 并唤醒这里，
			// 记录顺序变成 [2, 1]，断言失败。
			select {
			case <-seq2Emitted:
			case <-time.After(time.Second):
			}
		}
		mu.Lock()
		emitted = append(emitted, seq)
		mu.Unlock()
		if seq == 2 {
			once2.Do(func() { close(seq2Emitted) })
		}
	}
	f.messages = domain.NewMessageService(f.repo, f.repo, f.repo, f.repo,
		domain.WithMessageClock(f.clock), domain.WithMessageEvents(emit))

	errCh := make(chan error, 2)
	go func() {
		_, err := f.messages.Send(context.Background(), f.appIdentity("d1"), conv.ConversationID,
			domain.SendMessageInput{ClientMsgID: "order-1", Text: "first"})
		errCh <- err
	}()
	select {
	case <-seq1Entered:
	case <-time.After(3 * time.Second):
		t.Fatal("seq=1 的 message 事件未在超时内进入 emit")
	}
	go func() {
		_, err := f.messages.Send(context.Background(), f.appIdentity("d2"), conv.ConversationID,
			domain.SendMessageInput{ClientMsgID: "order-2", Text: "second"})
		errCh <- err
	}()
	for i := 0; i < 2; i++ {
		if err := <-errCh; err != nil {
			t.Fatalf("并发 Send 失败: %v", err)
		}
	}
	mu.Lock()
	got := append([]int64(nil), emitted...)
	mu.Unlock()
	if len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("同会话并发 Send 的 message 事件发布顺序 = %v，期望 [1 2]（SSE message 帧必须按 seq 升序）", got)
	}
}
