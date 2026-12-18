// 本文件是压测工具的统计底座：延迟分位、直方图、状态码计数与每秒时间序列。
//
// 设计：只依赖标准库（任务要求 stdlib 优先）；所有采样都按纳秒记录、输出时统一换算成毫秒；
// goroutine 之间通过互斥锁聚合（500 连接 × 1 msg/s 的规模下锁竞争可忽略）。
package main

import (
	"math"
	"sort"
	"sync"
	"time"
)

// metric 是单组延迟的汇总（毫秒）；count=0 时其余字段为 0。
type metric struct {
	Count  int     `json:"count"`
	MinMs  float64 `json:"minMs"`
	MeanMs float64 `json:"meanMs"`
	P50Ms  float64 `json:"p50Ms"`
	P90Ms  float64 `json:"p90Ms"`
	P95Ms  float64 `json:"p95Ms"`
	P99Ms  float64 `json:"p99Ms"`
	MaxMs  float64 `json:"maxMs"`
}

// summarize 对纳秒样本排序后取 nearest-rank 分位（P99 = 第 ceil(0.99*n) 个）。
func summarize(samples []int64) metric {
	if len(samples) == 0 {
		return metric{}
	}
	sorted := append([]int64(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	quantile := func(p float64) float64 {
		index := int(math.Ceil(p*float64(len(sorted)))) - 1
		if index < 0 {
			index = 0
		}
		if index >= len(sorted) {
			index = len(sorted) - 1
		}
		return float64(sorted[index]) / float64(time.Millisecond)
	}
	var total int64
	for _, value := range sorted {
		total += value
	}
	mean := float64(total) / float64(len(sorted)) / float64(time.Millisecond)
	return metric{
		Count:  len(sorted),
		MinMs:  float64(sorted[0]) / float64(time.Millisecond),
		MeanMs: mean,
		P50Ms:  quantile(0.50),
		P90Ms:  quantile(0.90),
		P95Ms:  quantile(0.95),
		P99Ms:  quantile(0.99),
		MaxMs:  float64(sorted[len(sorted)-1]) / float64(time.Millisecond),
	}
}

// histBucket 是直方图的一个区间（左闭右开，最后一档为“大于上限”）。
type histBucket struct {
	Range string `json:"range"`
	Count int64  `json:"count"`
}

// histogram 把纳秒样本按毫秒区间分桶，便于在报告里看长尾形态。
func histogram(samples []int64) []histBucket {
	edges := []struct {
		label string
		upper float64 // 毫秒上限；<0 表示无上限
	}{
		{"<=10ms", 10},
		{"10-50ms", 50},
		{"50-100ms", 100},
		{"100-200ms", 200},
		{"200-500ms", 500},
		{"500-1000ms", 1000},
		{">1000ms", -1},
	}
	buckets := make([]histBucket, len(edges))
	for index, edge := range edges {
		buckets[index].Range = edge.label
	}
	for _, sample := range samples {
		ms := float64(sample) / float64(time.Millisecond)
		for index, edge := range edges {
			if edge.upper < 0 || ms < edge.upper {
				buckets[index].Count++
				break
			}
		}
	}
	return buckets
}

// latencies 是并发安全的纳秒延迟收集器（预热阶段不计入：由调用方控制开始时间）。
type latencies struct {
	mu     sync.Mutex
	values []int64
}

// add 记录一个纳秒延迟样本。
func (l *latencies) add(nanoseconds int64) {
	l.mu.Lock()
	l.values = append(l.values, nanoseconds)
	l.mu.Unlock()
}

// snapshot 返回样本副本（不阻塞后续写入）。
func (l *latencies) snapshot() []int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]int64(nil), l.values...)
}

// statusCounts 是 HTTP 状态码/错误归类的计数表（并发安全）。
type statusCounts struct {
	mu     sync.Mutex
	counts map[string]int64
}

// add 让 key 的计数 +1；key 为状态码字符串或错误分类名。
func (s *statusCounts) add(key string) {
	s.mu.Lock()
	if s.counts == nil {
		s.counts = make(map[string]int64)
	}
	s.counts[key]++
	s.mu.Unlock()
}

// snapshot 返回计数副本。
func (s *statusCounts) snapshot() map[string]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make(map[string]int64, len(s.counts))
	for key, value := range s.counts {
		result[key] = value
	}
	return result
}

// seriesPoint 是运行期每秒的吞吐/错误计数（second 从发送阶段开始计）。
type seriesPoint struct {
	Second   int   `json:"second"`
	Sent     int64 `json:"sent"`
	Received int64 `json:"received"`
	Errors   int64 `json:"errors"`
	// Late100 / Late1s 是当秒配对完成且端到端 >100ms / >1s 的数量（用于判断长尾是否时间聚集）。
	Late100 int64 `json:"late100ms"`
	Late1s  int64 `json:"late1000ms"`
}

// rateSeries 记录发送/接收/错误事件的每秒分布（用于观察吞吐是否衰减、连接是否被压垮）。
type rateSeries struct {
	mu      sync.Mutex
	base    time.Time
	sent    []int64
	recv    []int64
	errs    []int64
	late100 []int64
	late1s  []int64
}

// newRateSeries 构造以 base 为第 0 秒起点的时间序列。
func newRateSeries(base time.Time) *rateSeries {
	return &rateSeries{base: base, sent: []int64{}, recv: []int64{}, errs: []int64{}}
}

// grows 保证第 index 秒的桶存在。
func (r *rateSeries) grow(index int) {
	for len(r.sent) <= index {
		r.sent = append(r.sent, 0)
		r.recv = append(r.recv, 0)
		r.errs = append(r.errs, 0)
		r.late100 = append(r.late100, 0)
		r.late1s = append(r.late1s, 0)
	}
}

// markLate 记录一次长尾配对（按配对完成时刻归入秒桶）。
func (r *rateSeries) markLatency(t time.Time, late100, late1s bool) {
	if !late100 && !late1s {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	index := int(t.Sub(r.base) / time.Second)
	if index < 0 {
		index = 0
	}
	r.grow(index)
	if late100 {
		r.late100[index]++
	}
	if late1s {
		r.late1s[index]++
	}
}

// markSent 记录一次发送尝试（t 为事件时刻）。
func (r *rateSeries) markSent(t time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	index := int(t.Sub(r.base) / time.Second)
	if index < 0 {
		index = 0
	}
	r.grow(index)
	r.sent[index]++
}

// markReceived 记录一次 SSE 消息帧到达。
func (r *rateSeries) markReceived(t time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	index := int(t.Sub(r.base) / time.Second)
	if index < 0 {
		index = 0
	}
	r.grow(index)
	r.recv[index]++
}

// markError 记录一次发送错误/非 2xx。
func (r *rateSeries) markError(t time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	index := int(t.Sub(r.base) / time.Second)
	if index < 0 {
		index = 0
	}
	r.grow(index)
	r.errs[index]++
}

// export 返回按秒排列的时间序列副本。
func (r *rateSeries) export() []seriesPoint {
	r.mu.Lock()
	defer r.mu.Unlock()
	points := make([]seriesPoint, len(r.sent))
	for index := range r.sent {
		points[index] = seriesPoint{
			Second:   index,
			Sent:     r.sent[index],
			Received: r.recv[index],
			Errors:   r.errs[index],
			Late100:  r.late100[index],
			Late1s:   r.late1s[index],
		}
	}
	return points
}
