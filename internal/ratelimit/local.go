package ratelimit

import (
	"math"
	"sync"
	"time"

	"github.com/hashicorp/golang-lru/v2/expirable"
)

// localBuckets 是 Redis 不可用时的进程内令牌桶，语义与 Lua 脚本一致，只是不跨实例共享。
// 调用方负责把速率和容量按 1/N 缩小（DESIGN.md §5.1 的偏差分析）。不实现配额：配额的降级策略单独配置。
type localBuckets struct {
	mu      sync.Mutex
	buckets *expirable.LRU[string, *localBucket]
}

type localBucket struct {
	tokens float64
	ts     time.Time
}

func newLocalBuckets() *localBuckets {
	// 闲置 10 分钟的桶早已补满，淘汰后重新创建（满桶）与原状态等价。
	return &localBuckets{buckets: expirable.NewLRU[string, *localBucket](100_000, nil, 10*time.Minute)}
}

// load 返回补充后的桶。调用方必须持有 mu。
func (l *localBuckets) load(s bucketSpec, now time.Time) *localBucket {
	b, ok := l.buckets.Get(s.key)
	if !ok {
		b = &localBucket{tokens: s.cap, ts: now}
		l.buckets.Add(s.key, b)
		return b
	}
	if elapsed := now.Sub(b.ts); elapsed > 0 {
		b.tokens += float64(elapsed.Milliseconds()) * s.rate
	}
	b.tokens = math.Min(b.tokens, s.cap)
	b.ts = now
	return b
}

// reserve 与 reserve.lua 相同的全过或全不过语义（不含配额）。
// globalTPMCap 用于判断 request_too_large：本地容量是全局的 1/N，一个全局可以通过的大请求
// 不应该因为降级而永远被拒——本地桶满时允许它通过并进入欠账。
func (l *localBuckets) reserve(rpm, tpm bucketSpec, cost int64, globalTPMCap float64, now time.Time) rawDecision {
	l.mu.Lock()
	defer l.mu.Unlock()
	r, t := l.load(rpm, now), l.load(tpm, now)
	c := float64(cost)
	d := rawDecision{}
	fill := func() {
		d.rpmRemaining, d.rpmReset = remaining(r.tokens), msUntil(rpm.cap-r.tokens, rpm.rate)
		d.tpmRemaining, d.tpmReset = remaining(t.tokens), msUntil(tpm.cap-t.tokens, tpm.rate)
	}
	if c > globalTPMCap {
		d.dim = DimRequestTooLarge
		fill()
		return d
	}
	need := math.Min(c, tpm.cap)
	rWait, tWait := msUntil(1-r.tokens, rpm.rate), msUntil(need-t.tokens, tpm.rate)
	if rWait > 0 || tWait > 0 {
		d.dim, d.retry = DimRPM, max(rWait, tWait)
		if tWait > rWait {
			d.dim = DimTPM
		}
		fill()
		return d
	}
	r.tokens--
	t.tokens -= c
	d.allowed = true
	fill()
	return d
}

// adjust 对账：余额减去 delta，限制在 [-maxDebt, cap]。
func (l *localBuckets) adjust(s bucketSpec, delta int64, maxDebt float64, now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.load(s, now)
	b.tokens = math.Max(-maxDebt, math.Min(s.cap, b.tokens-float64(delta)))
}

func remaining(tokens float64) int64 { return int64(math.Floor(math.Max(tokens, 0))) }

func msUntil(need, rate float64) time.Duration {
	if need <= 0 {
		return 0
	}
	return time.Duration(math.Ceil(need/rate)) * time.Millisecond
}
