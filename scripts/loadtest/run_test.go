// 本文件覆盖压测工具的纯函数契约：clientMsgId 唯一性（P1 尾延迟假象的根因回归测试）、
// 消息体唯一性、帧判别解析（message.seq / message.at）。
package main

import (
	"strings"
	"testing"
	"time"
)

// TestClientMessageIDUniqueAcrossExactSecondSpacing 回归 P1「~1s 尾延迟」根因：
// 两次发送相隔恰好 N 秒（Windows 定时器下常见）时，旧实现用 sentAt 的亚 100ms 时间片做后缀，
// clientMsgId 与正文完全重复 → 服务端幂等判重不推新帧 → 压测 FIFO 配对整体错位一条消息。
// 新实现必须保证不同发送序号永远生成不同 clientMsgId / 正文。
func TestClientMessageIDUniqueAcrossExactSecondSpacing(t *testing.T) {
	base := time.Unix(1797097966, 462600000)
	seenIDs := make(map[string]struct{})
	seenBodies := make(map[string]struct{})
	for counter := int64(1); counter <= 10; counter++ {
		// 每次相差恰好 1 秒：旧实现的后缀（ns%100000、ns/100000%1000、ns%1000000）全部相同。
		sentAt := base.Add(time.Duration(counter-1) * time.Second)
		id := clientMessageID(3, counter, sentAt)
		body := clientMessageBody(id, counter)
		if _, exists := seenIDs[id]; exists {
			t.Fatalf("clientMsgId 重复：counter=%d id=%q", counter, id)
		}
		if _, exists := seenBodies[body]; exists {
			t.Fatalf("消息体重复（bodyHash 会相同）：counter=%d body=%q", counter, body)
		}
		seenIDs[id] = struct{}{}
		seenBodies[body] = struct{}{}
	}
}

// TestLegacyClientMessageIDCollidesOnExactSecondSpacing 固定「修复前的低熵实现确实会碰撞」这一事实，
// 保证 -legacy-msg-id 复现模式不会在后续重构中悄悄失真。
func TestLegacyClientMessageIDCollidesOnExactSecondSpacing(t *testing.T) {
	base := time.Unix(1797097966, 462600000)
	firstID := legacyClientMessageID(3, base)
	secondID := legacyClientMessageID(3, base.Add(time.Second))
	if firstID != secondID {
		t.Fatalf("旧实现应在恰好 1s 间隔下碰撞：%q vs %q", firstID, secondID)
	}
	firstBody := legacyClientMessageBody(firstID, base)
	secondBody := legacyClientMessageBody(secondID, base.Add(time.Second))
	if firstBody != secondBody {
		t.Fatalf("旧实现的正文也应碰撞：%q vs %q", firstBody, secondBody)
	}
	// 新实现不得碰撞（回归断言）。
	if clientMessageID(3, 1, base) == clientMessageID(3, 2, base.Add(time.Second)) {
		t.Fatal("新实现不应在恰好 1s 间隔下碰撞")
	}
}

// TestClientMessageIDDiffersByConnection 确认不同连接的 clientMsgId 也互不相同。
func TestClientMessageIDDiffersByConnection(t *testing.T) {
	sentAt := time.Unix(1797097966, 0)
	if clientMessageID(1, 1, sentAt) == clientMessageID(2, 1, sentAt) {
		t.Fatal("不同连接同一时刻的 clientMsgId 不应相同")
	}
}

// TestParseFrameEnvelopeMessage 确认 message 帧解析出 seq 与 at（尾延迟分段归因依赖 message.at）。
func TestParseFrameEnvelopeMessage(t *testing.T) {
	line := "data: {\"kind\":\"message\",\"conversationId\":\"c1\",\"message\":{\"seq\":7,\"at\":1797097966000,\"text\":\"hi\"}}\n"
	envelope, ok := parseFrameEnvelope(line)
	if !ok {
		t.Fatal("parseFrameEnvelope 应成功")
	}
	if envelope.Kind != "message" || envelope.ConversationID != "c1" {
		t.Fatalf("帧判别字段错误: %+v", envelope)
	}
	if envelope.Message.Seq != 7 || envelope.Message.At != 1797097966000 {
		t.Fatalf("message.seq/at 解析错误: %+v", envelope.Message)
	}
}

// TestParseFrameEnvelopeIgnoresKeepAlive 确认注释心跳行被忽略。
func TestParseFrameEnvelopeIgnoresKeepAlive(t *testing.T) {
	if _, ok := parseFrameEnvelope(": keep-alive\n"); ok {
		t.Fatal("注释心跳不应被当作数据帧")
	}
	if _, ok := parseFrameEnvelope("data: not-json\n"); ok {
		t.Fatal("非法 JSON 不应被当作数据帧")
	}
}

// TestSummarizeQuantiles 确认分位实现（nearest-rank，P99=ceil(0.99n)）。
func TestSummarizeQuantiles(t *testing.T) {
	samples := make([]int64, 100)
	for index := range samples {
		samples[index] = int64(index+1) * int64(time.Millisecond)
	}
	metric := summarize(samples)
	if metric.Count != 100 || metric.P50Ms != 50 || metric.P95Ms != 95 || metric.P99Ms != 99 {
		t.Fatalf("分位实现错误: %+v", metric)
	}
}

// TestHistogramBuckets 确认直方图档位计数（>1000ms 归入最后一档）。
func TestHistogramBuckets(t *testing.T) {
	samples := []int64{
		int64(5 * time.Millisecond),
		int64(20 * time.Millisecond),
		int64(1500 * time.Millisecond),
	}
	buckets := histogram(samples)
	total := int64(0)
	var over1000 int64
	for _, bucket := range buckets {
		total += bucket.Count
		if strings.Contains(bucket.Range, ">1000") {
			over1000 = bucket.Count
		}
	}
	if total != 3 || over1000 != 1 {
		t.Fatalf("直方图计数错误: %+v", buckets)
	}
}
