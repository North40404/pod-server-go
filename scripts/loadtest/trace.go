// 本文件是压测工具的**默认关闭**原始事件追踪（-trace 参数）：把每条「发送成功」与「SSE 帧到达」
// 按发生时刻写成 JSONL，用于把端到端尾延迟拆到「客户端发送 → 服务端提交(message.at) → 客户端读到」
// 三段并检查 FIFO 配对是否成立。不指定 -trace 时零开销（不建文件、不加锁）。
package main

import (
	"bufio"
	"encoding/json"
	"os"
	"sync"
)

// eventTrace 是并发安全的 JSONL 事件输出（带 1 MiB 缓冲）。
type eventTrace struct {
	mu   sync.Mutex
	file *os.File
	w    *bufio.Writer
}

// newEventTrace 创建/截断 trace 文件。
func newEventTrace(path string) (*eventTrace, error) {
	file, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	return &eventTrace{file: file, w: bufio.NewWriterSize(file, 1<<20)}, nil
}

// emit 写一条事件（json 序列化失败时静默丢弃，不影响压测）。
func (t *eventTrace) emit(value any) {
	if t == nil {
		return
	}
	payload, err := json.Marshal(value)
	if err != nil {
		return
	}
	t.mu.Lock()
	t.w.Write(payload)
	t.w.WriteByte('\n')
	t.mu.Unlock()
}

// close 刷缓冲并关闭文件。
func (t *eventTrace) close() error {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.w.Flush(); err != nil {
		_ = t.file.Close()
		return err
	}
	return t.file.Close()
}

// traceSend 记录一次发送成功（t0=发送开始，t1=POST 响应读完，均为 UnixNano）。
func (s *loadStats) traceSend(connIndex int, counter int64, t0, t1 int64) {
	if s.trace == nil {
		return
	}
	s.trace.emit(map[string]any{"k": "send", "c": connIndex, "n": counter, "t0": t0, "t1": t1})
}

// traceArrival 记录一条 message 帧到达（at=帧内 message.at，毫秒）。
func (s *loadStats) traceArrival(connIndex int, seq, at, arrivalUnixNano int64) {
	if s.trace == nil {
		return
	}
	s.trace.emit(map[string]any{"k": "arr", "c": connIndex, "seq": seq, "at": at, "t": arrivalUnixNano})
}
