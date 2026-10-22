package resilience

import (
	"errors"
	"sync"
	"time"
)

// State 是熔断器状态，数值与 llm_circuit_breaker_state 指标一致。
type State int

const (
	Closed State = iota
	HalfOpen
	Open
)

func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case HalfOpen:
		return "half_open"
	default:
		return "open"
	}
}

// ErrOpen 表示熔断器拒绝了调用（打开，或半开且探测名额已满）。
var ErrOpen = errors.New("circuit breaker is open")

// BreakerConfig 见 DESIGN.md §14.3。
type BreakerConfig struct {
	Window         time.Duration
	Buckets        int
	MinRequests    int
	FailureRate    float64
	SlowCallRate   float64
	OpenDuration   time.Duration
	HalfOpenProbes int
}

// Outcome 是一次调用对熔断器而言的结果。
type Outcome int

const (
	// Success：调用成功（流式：拿到首个 chunk）。
	Success Outcome = iota
	// Failure：上游不健康的信号（5xx、超时、连接错误、协议错误）。
	Failure
	// Ignored：与上游健康无关（key 级的 401/402/429、请求本身的 400、客户端取消），不计入统计。
	Ignored
)

// Breaker 是三态熔断器（Closed / Open / Half-Open），统计基于时间滑动窗口的失败率与慢调用率。
//
// 与 sony/gobreaker 的区别：gobreaker 在 Closed 状态按 Interval 周期整体清零计数（翻滚窗口），
// 没有慢调用的概念；这里用环形桶滑动窗口，并同时看失败率和慢调用率（接近 resilience4j）。
// generation 机制与 gobreaker 相同：状态切换后，切换前发出的调用的结果被丢弃。
type Breaker struct {
	mu       sync.Mutex
	cfg      BreakerConfig
	now      func() time.Time
	onChange func(from, to State)

	state      State
	generation uint64
	win        *window
	openedAt   time.Time
	probes     int // 半开状态下正在进行的探测数
	probeOK    int // 半开状态下已成功的探测数
}

func NewBreaker(cfg BreakerConfig, now func() time.Time, onChange func(from, to State)) *Breaker {
	if now == nil {
		now = time.Now
	}
	if cfg.HalfOpenProbes < 1 {
		cfg.HalfOpenProbes = 1
	}
	return &Breaker{cfg: cfg, now: now, onChange: onChange, win: newWindow(cfg.Window, cfg.Buckets)}
}

// Ticket 代表一次被允许的调用，调用结束时必须调用一次 Done。
type Ticket struct {
	b          *Breaker
	generation uint64
	probe      bool
}

// Allow 判断是否允许一次调用。打开状态在 OpenDuration 之后惰性地转为半开。
func (b *Breaker) Allow() (*Ticket, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	if b.state == Open && !now.Before(b.openedAt.Add(b.cfg.OpenDuration)) {
		b.transition(HalfOpen, now)
	}
	switch b.state {
	case Open:
		return nil, ErrOpen
	case HalfOpen:
		if b.probes >= b.cfg.HalfOpenProbes-b.probeOK {
			return nil, ErrOpen
		}
		b.probes++
		return &Ticket{b: b, generation: b.generation, probe: true}, nil
	default:
		return &Ticket{b: b, generation: b.generation}, nil
	}
}

// Done 上报调用结果。slow 表示慢调用（流式按 TTFT 判断，由调用方决定）。
// 半开状态下：全部探测成功才关闭，任一失败立即重新打开；Ignored 只归还探测名额。
func (t *Ticket) Done(o Outcome, slow bool) {
	if t == nil {
		return
	}
	b := t.b
	b.mu.Lock()
	defer b.mu.Unlock()
	if t.generation != b.generation {
		return // 状态已经切换过，这次调用的结果不再代表当前状态
	}
	now := b.now()
	if t.probe {
		b.probes--
		switch o {
		case Failure:
			b.transition(Open, now)
		case Success:
			if slow {
				b.transition(Open, now) // 探测仍然是慢调用：上游没有恢复
				return
			}
			b.probeOK++
			if b.probeOK >= b.cfg.HalfOpenProbes {
				b.transition(Closed, now)
			}
		}
		return
	}
	if o == Ignored {
		return
	}
	b.win.add(now, cTotal, 1)
	if o == Failure {
		b.win.add(now, cFailure, 1)
	}
	if slow {
		b.win.add(now, cSlow, 1)
	}
	b.evaluate(now)
}

// RecordFailure 向滑动窗口追加一次失败（流式请求在首个 chunk 之后中途失败时使用）。
// 只计入失败率统计，不参与半开状态的探测判定（探测在首个 chunk 时已经判定）。
func (b *Breaker) RecordFailure() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state != Closed {
		return
	}
	now := b.now()
	b.win.add(now, cTotal, 1)
	b.win.add(now, cFailure, 1)
	b.evaluate(now)
}

// State 返回当前状态（打开状态到期但还没有调用触发转换时，仍报告 Open）。
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// RetryAfter 返回距离允许探测还有多久；非打开状态返回 0。
func (b *Breaker) RetryAfter() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state != Open {
		return 0
	}
	return max(0, b.openedAt.Add(b.cfg.OpenDuration).Sub(b.now()))
}

func (b *Breaker) evaluate(now time.Time) {
	total := b.win.sum(now, cTotal)
	if b.state != Closed || total < b.cfg.MinRequests || total == 0 {
		return
	}
	failRate := float64(b.win.sum(now, cFailure)) / float64(total)
	slowRate := float64(b.win.sum(now, cSlow)) / float64(total)
	if failRate >= b.cfg.FailureRate || (b.cfg.SlowCallRate > 0 && slowRate >= b.cfg.SlowCallRate) {
		b.transition(Open, now)
	}
}

func (b *Breaker) transition(to State, now time.Time) {
	from := b.state
	if from == to && to != Open {
		return
	}
	b.state = to
	b.generation++
	b.probes, b.probeOK = 0, 0
	switch to {
	case Open:
		b.openedAt = now
	case Closed:
		b.win.reset()
	}
	if b.onChange != nil && from != to {
		b.onChange(from, to)
	}
}
