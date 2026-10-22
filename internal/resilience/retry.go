package resilience

import (
	"math/rand/v2"
	"sync"
	"time"
)

// FullJitter 返回第 attempt 次重试（从 1 开始）前的等待时间：rand(0, min(cap, base × 2^(attempt-1)))。
// 完全随机化让多个客户端/实例的重试在时间上分散，不会同步撞向刚恢复的上游（AWS 架构博客的 full jitter）。
func FullJitter(attempt int, base, cap time.Duration, r *rand.Rand) time.Duration {
	if attempt < 1 || base <= 0 {
		return 0
	}
	d := base << min(attempt-1, 30)
	if d <= 0 || d > cap {
		d = cap
	}
	if r == nil {
		return time.Duration(rand.Int64N(int64(d) + 1))
	}
	return time.Duration(r.Int64N(int64(d) + 1))
}

// RetryBudget 限制重试流量占原始流量的比例（DESIGN.md §14.4，思路同 Finagle RetryBudget）：
// 滑动窗口内 重试数 ≤ ratio × 原始请求数 + minPerSec × 窗口秒数。
// 上游大面积故障时，重试最多给上游增加 ratio 的负载，而不是让每个请求都重试一次、把负载翻倍；
// minPerSec 保证低流量时仍然可以重试。
type RetryBudget struct {
	mu        sync.Mutex
	ratio     float64
	minPerSec float64
	windowDur time.Duration
	now       func() time.Time
	win       *window // cTotal = 原始请求，cFailure 槽位复用为重试计数
}

const cRetry = cFailure

func NewRetryBudget(ratio, minPerSec float64, windowDur time.Duration, now func() time.Time) *RetryBudget {
	if now == nil {
		now = time.Now
	}
	if windowDur <= 0 {
		windowDur = 10 * time.Second
	}
	return &RetryBudget{ratio: ratio, minPerSec: minPerSec, windowDur: windowDur, now: now, win: newWindow(windowDur, 10)}
}

// Deposit 记录一个原始请求。
func (b *RetryBudget) Deposit() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.win.add(b.now(), cTotal, 1)
}

// TryWithdraw 尝试为一次重试取得预算。
func (b *RetryBudget) TryWithdraw() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	allowed := b.ratio*float64(b.win.sum(now, cTotal)) + b.minPerSec*b.windowDur.Seconds()
	if float64(b.win.sum(now, cRetry))+1 > allowed {
		return false
	}
	b.win.add(now, cRetry, 1)
	return true
}
