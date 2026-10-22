package ratelimit

import (
	"sync"
	"time"
)

// breaker 是 Redis 短路器：连续失败 threshold 次后短路 openFor，这段时间内不再访问 Redis，
// 请求直接走降级逻辑，避免每个请求都白等一次超时。冷却结束后只放行一个探测请求，
// 其余请求在探测返回前继续降级；探测成功则恢复，失败则再短路一轮（DESIGN.md §11.6）。
//
// 它只看“连续失败”而不是滑动窗口失败率：Redis 的故障通常是全有或全无，连续失败足以判断；
// Phase 4 针对上游的熔断器才需要失败率和慢调用比例。
type breaker struct {
	mu        sync.Mutex
	threshold int
	openFor   time.Duration
	now       func() time.Time
	onChange  func(open bool)

	failures  int
	open      bool
	openUntil time.Time
	probing   bool
}

func newBreaker(threshold int, openFor time.Duration, now func() time.Time, onChange func(open bool)) *breaker {
	return &breaker{threshold: threshold, openFor: openFor, now: now, onChange: onChange}
}

// allow 返回是否可以访问 Redis；probe 为 true 表示这是冷却结束后的探测请求，调用方必须用 record 报告结果。
func (b *breaker) allow() (ok, probe bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.open {
		return true, false
	}
	if b.probing || b.now().Before(b.openUntil) {
		return false, false
	}
	b.probing = true
	return true, true
}

// closed 报告当前是否允许普通（非探测）访问。对账等不适合做探测的调用用它判断。
func (b *breaker) closed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return !b.open
}

// record 报告一次 Redis 调用的结果。超时也是失败（调用方传入的 err 包含 context.DeadlineExceeded）。
func (b *breaker) record(probe bool, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if probe {
		b.probing = false
	}
	if err == nil {
		b.failures = 0
		if b.open {
			b.open = false
			b.notify(false)
		}
		return
	}
	b.failures++
	if probe || (!b.open && b.failures >= b.threshold) {
		wasOpen := b.open
		b.open = true
		b.openUntil = b.now().Add(b.openFor)
		if !wasOpen {
			b.notify(true)
		}
	}
}

func (b *breaker) notify(open bool) {
	if b.onChange != nil {
		b.onChange(open)
	}
}
