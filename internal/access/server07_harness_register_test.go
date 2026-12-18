package access_test

// SERVER-07 回归：
//  1) 两个并发 RegisterHarness（同 harness/device）只能得到一条 active harness；后到者拿到 same id/duplicate。
//     用「外部持有写事务锁 → 两个调用都先通过旧的事务外幂等读、阻塞在 BEGIN IMMEDIATE」的方式确定性复现。
//  2) schema v6 的 partial unique index 禁止同一 (account_id, device_id) 同时有两条未吊销 harness；
//     吊销后允许新建（partial 条件兼容）。

import (
	"context"
	"testing"
	"time"

	"pod-server-go/internal/access"
	"pod-server-go/internal/store"
)

func TestRegisterHarnessConcurrentIdempotent(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	// 先占住写锁：两个 racer 都能完成旧实现里的事务外幂等读（读在 WAL 下不被写锁阻挡），
	// 然后都堵在 WithinTx 的 BEGIN IMMEDIATE；释放后若没有事务内复查/唯一约束，会各插一条。
	locked := make(chan struct{})
	release := make(chan struct{})
	lockDone := make(chan error, 1)
	go func() {
		lockDone <- env.db.WithinTx(ctx, func(tx *store.Tx) error {
			close(locked)
			<-release
			return nil
		})
	}()
	<-locked

	type result struct {
		created bool
		id      string
		err     error
	}
	results := make(chan result, 2)
	for i := 0; i < 2; i++ {
		go func() {
			created, harness, err := env.service.RegisterHarness(ctx, freeHarnessPrincipal, access.RegisterHarnessInput{
				Type: "dsh", Name: "并发桥接", Version: "0.5.0",
			})
			results <- result{created: created, id: harness.HarnessID, err: err}
		}()
	}
	// 让两个 racer 完成事务外幂等读并堵在写锁上（300ms 远大于本地 2 次 SELECT 的时间）。
	time.Sleep(300 * time.Millisecond)
	close(release)
	if err := <-lockDone; err != nil {
		t.Fatalf("释放写锁: %v", err)
	}
	r1 := <-results
	r2 := <-results
	if r1.err != nil || r2.err != nil {
		t.Fatalf("并发 RegisterHarness err: %v / %v", r1.err, r2.err)
	}
	if r1.id == "" || r2.id == "" || r1.id != r2.id {
		t.Fatalf("并发 RegisterHarness 应返回同一个 harnessId，得到 %q / %q", r1.id, r2.id)
	}
	if r1.created == r2.created {
		t.Fatalf("必须恰好一个 created=true，实际 %v / %v", r1.created, r2.created)
	}
	active := 0
	harnesses, err := store.ListHarnessesByAccount(ctx, env.db, "acc0000000001")
	if err != nil {
		t.Fatalf("ListHarnessesByAccount: %v", err)
	}
	for _, h := range harnesses {
		if h.DeviceID == "d2" {
			active++
		}
	}
	if active != 1 {
		t.Fatalf("同一 harness 设备应只有 1 条 active harness，实际 %d（并发注册产生了重复）", active)
	}
}

func TestHarnessActiveUniqueIndexRejectsDuplicate(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	now := time.Now().UnixMilli()
	first := &store.Harness{ID: "h9001", AccountID: "acc0000000002", DeviceID: "d3", Type: "dsh",
		Name: "唯一索引一", Version: "0.5.0", Capabilities: "{}", CreatedAt: now}
	if err := store.CreateHarness(ctx, env.db, first); err != nil {
		t.Fatalf("CreateHarness first: %v", err)
	}
	second := *first
	second.ID = "h9002"
	second.Name = "唯一索引二"
	if err := store.CreateHarness(ctx, env.db, &second); err == nil {
		t.Fatalf("同一 (account_id, device_id) 的第二条 active harness 应被 unique index 拒绝，实际成功")
	} else if !store.IsUniqueViolation(err) {
		t.Fatalf("应返回 unique violation，实际: %v", err)
	}
	// partial 条件：吊销旧行后，同设备应允许注册新的 active harness。
	if err := store.RevokeHarness(ctx, env.db, "h9001", now+1); err != nil {
		t.Fatalf("RevokeHarness: %v", err)
	}
	third := second
	third.ID = "h9003"
	if err := store.CreateHarness(ctx, env.db, &third); err != nil {
		t.Fatalf("吊销旧行后应允许新建 active harness: %v", err)
	}
}
