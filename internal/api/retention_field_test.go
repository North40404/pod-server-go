package api

import (
	"encoding/json"
	"testing"

	"pod-server-go/internal/domain"
)

// TestListMessagesResponseRetainedFromSeqJSON 保证 wire JSON 自带 retainedFromSeq（不是只在 Go 内部有值）。
func TestListMessagesResponseRetainedFromSeqJSON(t *testing.T) {
	payload := listMessagesResponse{OK: true, MessagePage: domain.MessagePage{
		ConversationID: "c1", Messages: []domain.Message{}, HasMore: false, LastSeq: 1000, RetainedFromSeq: 801,
	}}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if got, ok := decoded["retainedFromSeq"].(float64); !ok || got != 801 {
		t.Fatalf("响应 JSON 缺 retainedFromSeq 或值不对: %s", raw)
	}
	if _, exists := decoded["messages"]; !exists {
		t.Fatalf("messages 字段丢失: %s", raw)
	}
}
