package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"pod-server-go/internal/config"
	"pod-server-go/internal/store"
)

type fakeRetentionRepo struct {
	ids     []string
	results map[string][]store.RetentionTrimResult
	errs    map[string]error
	calls   map[string]int
	lastPol store.RetentionPolicy
}

func newFakeRetentionRepo(ids ...string) *fakeRetentionRepo {
	return &fakeRetentionRepo{ids: ids, results: map[string][]store.RetentionTrimResult{}, errs: map[string]error{}, calls: map[string]int{}}
}

func (f *fakeRetentionRepo) ListRetentionConversationIDs(context.Context) ([]string, error) {
	return f.ids, nil
}

func (f *fakeRetentionRepo) TrimConversationForRetention(_ context.Context, conversationID string, policy store.RetentionPolicy, _ int64) (store.RetentionTrimResult, error) {
	f.lastPol = policy
	idx := f.calls[conversationID]
	f.calls[conversationID]++
	if err, ok := f.errs[conversationID]; ok {
		return store.RetentionTrimResult{ConversationID: conversationID}, err
	}
	seq := f.results[conversationID]
	if idx >= len(seq) {
		return store.RetentionTrimResult{ConversationID: conversationID}, nil
	}
	return seq[idx], nil
}

func retentionTestConfig() config.Retention {
	return config.Retention{Mode: config.RetentionModeCleanup, MaxMessagesPerConversation: 1000, MaxAgeDays: 30, SweepIntervalMinutes: 60, BatchSize: 500}
}

func TestRetentionWorkerSweepOncePathAndStats(t *testing.T) {
	repo := newFakeRetentionRepo("c1", "c2")
	repo.results["c1"] = []store.RetentionTrimResult{
		{ConversationID: "c1", DeletedMessages: 2, ReplyRefsCleared: 1, ChatFilesMarkedDeleted: 1, FloorAfter: 2},
		{ConversationID: "c1", DeletedMessages: 1, FloorAfter: 3},
	}
	stats := newRetentionStats(config.RetentionModeCleanup)
	worker := newRetentionWorker(repo, nil, retentionTestConfig(), testLogger(), stats)
	fixedNow := time.Unix(1700000, 0)
	worker.now = func() time.Time { return fixedNow }

	summary, err := worker.sweepOnce(context.Background())
	if err != nil {
		t.Fatalf("sweepOnce: %v", err)
	}
	if summary.ConversationsScanned != 2 || summary.ConversationsTrimmed != 1 || summary.MessagesDeleted != 3 ||
		summary.ReplyRefsCleared != 1 || summary.ChatFilesMarkedDeleted != 1 {
		t.Fatalf("summary 不符: %+v", summary)
	}
	if repo.calls["c1"] != 3 || repo.calls["c2"] != 1 {
		t.Fatalf("worker 必须循环到 DeletedMessages=0: calls=%v", repo.calls)
	}
	if repo.lastPol.MaxMessagesPerConversation != 1000 || repo.lastPol.MaxAgeDays != 30 || repo.lastPol.BatchSize != 500 {
		t.Fatalf("policy 未从 config 映射: %+v", repo.lastPol)
	}
	if stats.sweeps.Load() != 1 || stats.sweepErrors.Load() != 0 || stats.messagesDeleted.Load() != 3 ||
		stats.replyRefsCleared.Load() != 1 || stats.chatFilesMarkedDeleted.Load() != 1 ||
		stats.lastSuccessUnix.Load() != fixedNow.Unix() || stats.eligibleMessages.Load() != 3 {
		t.Fatalf("stats 不符: sweeps=%d errs=%d msgs=%d success=%d eligible=%d",
			stats.sweeps.Load(), stats.sweepErrors.Load(), stats.messagesDeleted.Load(), stats.lastSuccessUnix.Load(), stats.eligibleMessages.Load())
	}
}

func TestRetentionWorkerContinuesAfterConversationError(t *testing.T) {
	repo := newFakeRetentionRepo("bad", "good")
	repo.errs["bad"] = errors.New("boom")
	repo.results["good"] = []store.RetentionTrimResult{{ConversationID: "good", DeletedMessages: 1, FloorAfter: 1}}
	stats := newRetentionStats(config.RetentionModeCleanup)
	worker := newRetentionWorker(repo, nil, retentionTestConfig(), testLogger(), stats)
	worker.now = func() time.Time { return time.Unix(1700000, 0) }
	summary, err := worker.sweepOnce(context.Background())
	if err != nil {
		t.Fatalf("sweepOnce 可继续的单会话错误不应返回 fatal error: %v", err)
	}
	if summary.Errors != 1 || summary.MessagesDeleted != 1 || summary.ConversationsTrimmed != 1 {
		t.Fatalf("应当记录 bad 错误并继续 good: %+v", summary)
	}
	if stats.sweepErrors.Load() != 1 || stats.messagesDeleted.Load() != 1 {
		t.Fatalf("stats 错误/删除计数不符")
	}
	if stats.lastSuccessUnix.Load() != 0 {
		t.Fatalf("有错误时不应更新 last_success: %d", stats.lastSuccessUnix.Load())
	}
}

func TestRetentionMetricsExposition(t *testing.T) {
	stats := newRetentionStats(config.RetentionModeCleanup)
	stats.sweeps.Store(3)
	stats.sweepErrors.Store(2)
	stats.messagesDeleted.Store(11)
	stats.replyRefsCleared.Store(4)
	stats.chatFilesMarkedDeleted.Store(5)
	stats.lastSuccessUnix.Store(1700000123)
	stats.lastDurationMS.Store(42)
	stats.eligibleMessages.Store(9)
	provider := newServerMetrics(nil, nil, "", false, stats)
	text, err := provider.MetricsText(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	samples := parseMetricsExposition(t, text)
	want := map[string]string{
		"retention_sweeps_total": "3", "retention_sweep_errors_total": "2",
		"retention_messages_deleted_total": "11", "retention_reply_refs_cleared_total": "4",
		"retention_chat_files_marked_deleted_total": "5", "retention_last_success_timestamp_seconds": "1700000123",
		"retention_last_duration_ms": "42", "retention_eligible_messages": "9",
	}
	for name, value := range want {
		if samples[name] != value {
			t.Fatalf("metric %s=%q，期望 %q", name, samples[name], value)
		}
	}
	if !strings.Contains(text, "retention_mode{mode=\"cleanup\"} 1") {
		t.Fatalf("缺少 retention_mode 标签: %s", text)
	}
}
