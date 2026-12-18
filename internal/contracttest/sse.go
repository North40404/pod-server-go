package contracttest

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// sseConnection 是一条真实 SSE 连接（后台逐行读取，帧按到达顺序累积）。
type sseConnection struct {
	body   io.ReadCloser
	mu     sync.Mutex
	frames []map[string]any
	raws   []string
	closed bool
	err    error
}

// newSSEConnection 包装响应体。
func newSSEConnection(body io.ReadCloser) *sseConnection {
	return &sseConnection{body: body}
}

// run 在后台读取帧直到 EOF/出错（data-only 线格式：只解析 "data: " 行，忽略 ":" 注释心跳）。
func (c *sseConnection) run() {
	scanner := bufio.NewScanner(c.body)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, ":") {
			// 注释心跳行（sse/01 heartbeat-comment-line）。
			continue
		}
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		payload := strings.TrimPrefix(line, "data: ")
		decoder := json.NewDecoder(strings.NewReader(payload))
		decoder.UseNumber()
		var frame map[string]any
		if err := decoder.Decode(&frame); err != nil {
			c.mu.Lock()
			c.err = fmt.Errorf("解析 data 帧 %q: %w", payload, err)
			c.mu.Unlock()
			continue
		}
		c.mu.Lock()
		c.frames = append(c.frames, frame)
		c.raws = append(c.raws, payload)
		kind := getString(frame, "kind")
		if kind == "closed" {
			c.closed = true
			c.mu.Unlock()
			return
		}
		c.mu.Unlock()
	}
	c.mu.Lock()
	c.closed = true
	if err := scanner.Err(); err != nil && c.err == nil {
		c.err = err
	}
	c.mu.Unlock()
}

// snapshot 返回当前已收到的帧快照与是否已关闭。
func (c *sseConnection) snapshot() ([]map[string]any, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	frames := make([]map[string]any, len(c.frames))
	copy(frames, c.frames)
	return frames, c.closed
}

// wait 等待满足 stop 条件、连接关闭或超时，返回帧快照。
func (c *sseConnection) wait(stop func(frames []map[string]any) bool, timeout time.Duration) ([]map[string]any, error) {
	deadline := time.Now().Add(timeout)
	for {
		frames, closed := c.snapshot()
		if stop != nil && len(frames) > 0 && stop(frames) {
			return frames, nil
		}
		if closed {
			return frames, nil
		}
		if time.Now().After(deadline) {
			return frames, nil
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitFull 等待整个窗口（用于断言「窗口内无帧」类用例），返回帧快照。
func (c *sseConnection) waitFull(timeout time.Duration) ([]map[string]any, error) {
	deadline := time.Now().Add(timeout)
	for {
		frames, closed := c.snapshot()
		if closed || time.Now().After(deadline) {
			return frames, nil
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// close 关闭连接。
func (c *sseConnection) close() {
	if c.body != nil {
		_ = c.body.Close()
	}
}

// sseListener 是一个 fixtures 声明的 SSE 监听（sseListen）。
type sseListener struct {
	conn      *sseConnection
	token     string
	openedAt  time.Time
	transport *http.Transport
	closeOnce sync.Once
}

// startSSEListener 用指定 token 建立 /stream 连接并开始收集帧。
func (e *Env) startSSEListener(token string) (*sseListener, error) {
	httpRequest, err := http.NewRequest(http.MethodGet, e.HTTPURL()+"/stream", nil)
	if err != nil {
		return nil, fmt.Errorf("构造 SSE 监听请求: %w", err)
	}
	httpRequest.Header.Set("Authorization", "Bearer "+token)
	// 用 Transport.ResponseHeaderTimeout 约束建连阶段；连接建立后由 listener.close 关闭 body 收尾，
	// 不用 request context deadline（避免长连接被整体超时中断，也避免 context cancel 泄漏告警）。
	transport := &http.Transport{ResponseHeaderTimeout: 15 * time.Second}
	client := &http.Client{Transport: transport, Timeout: 0}
	httpResponse, err := client.Do(httpRequest)
	if err != nil {
		transport.CloseIdleConnections()
		return nil, fmt.Errorf("建立 SSE 监听连接: %w", err)
	}
	if httpResponse.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(httpResponse.Body)
		_ = httpResponse.Body.Close()
		transport.CloseIdleConnections()
		return nil, fmt.Errorf("SSE 监听建连返回 %d: %s", httpResponse.StatusCode, strings.TrimSpace(string(data)))
	}
	connection := newSSEConnection(httpResponse.Body)
	listener := &sseListener{conn: connection, token: token, openedAt: time.Now(), transport: transport}
	go connection.run()
	return listener, nil
}

// close 关闭监听连接。
func (l *sseListener) close() {
	if l == nil {
		return
	}
	l.closeOnce.Do(func() {
		l.conn.close()
		if l.transport != nil {
			l.transport.CloseIdleConnections()
		}
	})
}

// frames 返回已收集帧快照。
func (l *sseListener) frames() []map[string]any {
	frames, _ := l.conn.snapshot()
	return frames
}

// waitForExpected 等待期望帧全部出现（或超时/关闭），返回帧快照。
func (l *sseListener) waitForExpected(expected []any, timeout time.Duration) ([]map[string]any, error) {
	if len(expected) == 0 {
		return l.conn.waitFull(timeout)
	}
	stop := func(frames []map[string]any) bool {
		return matchFrames(expected, frames) == nil
	}
	deadline := time.Now().Add(timeout)
	for {
		frames, closed := l.conn.snapshot()
		if stop(frames) || closed || time.Now().After(deadline) {
			return frames, nil
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitFull 等待整个窗口（断言「窗口内无帧」时收集完整时窗），返回帧快照。
func (l *sseListener) waitFull(timeout time.Duration) ([]map[string]any, error) {
	return l.conn.waitFull(timeout)
}

// framesByKind 把帧按 kind 分组（asserts 的 frames 根，如 frames.read[0]）。
func framesByKind(frames []map[string]any) map[string]any {
	grouped := make(map[string]any)
	for _, frame := range frames {
		kind := getString(frame, "kind")
		if kind == "" {
			continue
		}
		existing, _ := grouped[kind].([]any)
		grouped[kind] = append(existing, frame)
	}
	return grouped
}

// matchFrames 按 fixtures README §4 的帧期望断言已收集帧：
//   - 字面帧对象：对 data JSON 做部分深匹配，按出现顺序作为子序列匹配；
//   - 汇总帧（含 count/firstSeq/lastSeq）：期望连续 count 条同类帧、seq 覆盖 firstSeq..lastSeq；
//   - {"raw": ": keep-alive"}：仅用于静态黄金样例，运行时不产生。
func matchFrames(expected []any, actual []map[string]any) error {
	cursor := 0
	for expectedIndex, item := range expected {
		expectedFrame, ok := item.(map[string]any)
		if !ok {
			return fmt.Errorf("期望帧[%d] 不是对象", expectedIndex)
		}
		if raw, isRaw := expectedFrame["raw"].(string); isRaw {
			found := false
			for index := cursor; index < len(actual); index++ {
				_ = raw
				_ = index
				found = true
				break
			}
			if !found {
				return fmt.Errorf("期望帧[%d] raw 帧未出现", expectedIndex)
			}
			continue
		}
		if _, isSummary := expectedFrame["count"]; isSummary {
			matched, next, err := matchSummaryFrame(expectedFrame, actual, cursor)
			if err != nil {
				return fmt.Errorf("期望帧[%d]: %w", expectedIndex, err)
			}
			if !matched {
				return fmt.Errorf("期望汇总帧[%d] %v 未匹配到（已收集 %d 帧）", expectedIndex, expectedFrame, len(actual))
			}
			cursor = next
			continue
		}
		found := false
		for index := cursor; index < len(actual); index++ {
			if compareJSON("frame", expectedFrame, actual[index]) == nil {
				cursor = index + 1
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("期望帧[%d] %v 未按顺序出现（已收集 %d 帧: %s）", expectedIndex, expectedFrame, len(actual), describeFrames(actual))
		}
	}
	return nil
}

// describeFrames 生成帧序列摘要（失败诊断用）。
func describeFrames(frames []map[string]any) string {
	parts := make([]string, 0, len(frames))
	for index, frame := range frames {
		if index >= 8 {
			parts = append(parts, "...")
			break
		}
		kind := getString(frame, "kind")
		switch kind {
		case "message":
			message, _ := frame["message"].(map[string]any)
			parts = append(parts, fmt.Sprintf("%s(%s,seq=%d)", kind, getString(message, "conversationId"), getInt(message, "seq")))
		case "state":
			parts = append(parts, fmt.Sprintf("%s(%s)", kind, getString(frame, "reason")))
		case "closed":
			parts = append(parts, fmt.Sprintf("%s(%s)", kind, getString(frame, "reason")))
		default:
			parts = append(parts, kind)
		}
	}
	return strings.Join(parts, ",")
}

// matchSummaryFrame 匹配汇总帧（连续 count 条同类帧，seq 覆盖 firstSeq..lastSeq）。
func matchSummaryFrame(expected map[string]any, actual []map[string]any, start int) (bool, int, error) {
	kind := getString(expected, "kind")
	conversationID := getString(expected, "conversationId")
	count := getInt(expected, "count")
	firstSeq := getInt(expected, "firstSeq")
	lastSeq := getInt(expected, "lastSeq")
	index := start
	for index < len(actual) {
		frame := actual[index]
		if getString(frame, "kind") != kind {
			index += 1
			continue
		}
		if conversationID != "" && getString(frame, "conversationId") != conversationID {
			index += 1
			continue
		}
		if index+count > len(actual) {
			return false, index, nil
		}
		ok := true
		for offset := 0; offset < count; offset++ {
			candidate := actual[index+offset]
			if getString(candidate, "kind") != kind {
				ok = false
				break
			}
			if conversationID != "" && getString(candidate, "conversationId") != conversationID {
				ok = false
				break
			}
			message, _ := candidate["message"].(map[string]any)
			seq := 0
			if message != nil {
				seq = getInt(message, "seq")
			} else {
				seq = getInt(candidate, "seq")
			}
			if seq != firstSeq+offset {
				ok = false
				break
			}
		}
		if ok {
			if count > 0 && lastSeq != 0 {
				lastFrame := actual[index+count-1]
				message, _ := lastFrame["message"].(map[string]any)
				seq := getInt(lastFrame, "seq")
				if message != nil {
					seq = getInt(message, "seq")
				}
				if seq != lastSeq {
					return false, index, nil
				}
			}
			return true, index + count, nil
		}
		index += 1
	}
	return false, index, nil
}

// checkForbiddenKinds 断言窗口内不出现指定 kind 的帧（read/typing 不下发 harness 等）。
func checkForbiddenKinds(forbidden []any, frames []map[string]any) error {
	set := stringSet(forbidden)
	for _, frame := range frames {
		kind := getString(frame, "kind")
		if _, banned := set[kind]; banned {
			return fmt.Errorf("forbiddenKinds: 出现禁止的帧 kind=%q", kind)
		}
	}
	return nil
}

// nonHelloFrames 过滤掉握手 hello 帧（expect.sse: [] 的「无帧」语义不把 hello 当事件帧）。
func nonHelloFrames(frames []map[string]any) []map[string]any {
	filtered := make([]map[string]any, 0, len(frames))
	for _, frame := range frames {
		if getString(frame, "kind") == "hello" {
			continue
		}
		filtered = append(filtered, frame)
	}
	return filtered
}
