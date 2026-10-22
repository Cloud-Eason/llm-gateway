package resilience

import (
	"math/rand/v2"
	"sync"
	"testing"
	"time"
)

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *clock { return &clock{t: time.Date(2026, 10, 22, 12, 0, 0, 0, time.UTC)} }
func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}
func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

var cfg = BreakerConfig{Window: 10 * time.Second, Buckets: 10, MinRequests: 10, FailureRate: 0.5,
	SlowCallRate: 0.8, OpenDuration: 15 * time.Second, HalfOpenProbes: 3}

func call(t *testing.T, b *Breaker, o Outcome, slow bool) {
	t.Helper()
	tk, err := b.Allow()
	if err != nil {
		t.Fatalf("Allow: %v (state %s)", err, b.State())
	}
	tk.Done(o, slow)
}

func TestBreakerRespectsMinRequestsAndFailureRate(t *testing.T) {
	c := newClock()
	b := NewBreaker(cfg, c.now, nil)
	for i := 0; i < 9; i++ {
		call(t, b, Failure, false)
	}
	if b.State() != Closed {
		t.Fatal("9 failures < min_requests (10) must not open the breaker")
	}
	call(t, b, Success, false) // 10 次中 9 次失败
	if b.State() != Open {
		t.Fatalf("90%% failures over min_requests must open, got %s", b.State())
	}
	if _, err := b.Allow(); err != ErrOpen {
		t.Fatal("open breaker must reject")
	}
	if ra := b.RetryAfter(); ra != 15*time.Second {
		t.Fatalf("RetryAfter = %s, want 15s", ra)
	}
}

func TestBreakerIgnoresKeyLevelAndClientErrors(t *testing.T) {
	b := NewBreaker(cfg, newClock().now, nil)
	for i := 0; i < 50; i++ {
		call(t, b, Ignored, false)
	}
	for i := 0; i < 10; i++ {
		call(t, b, Success, false)
	}
	if b.State() != Closed {
		t.Fatal("ignored outcomes must not count")
	}
}

func TestBreakerSlowCallRateAndSlidingWindow(t *testing.T) {
	c := newClock()
	b := NewBreaker(cfg, c.now, nil)
	for i := 0; i < 7; i++ {
		call(t, b, Success, true)
	}
	c.advance(9 * time.Second)
	for i := 0; i < 3; i++ {
		call(t, b, Success, true)
	}
	if b.State() != Open {
		t.Fatal("100% slow calls within the window must open the breaker")
	}

	b2 := NewBreaker(cfg, c.now, nil)
	for i := 0; i < 9; i++ {
		call(t, b2, Failure, false)
	}
	c.advance(11 * time.Second) // 旧的失败滑出窗口
	call(t, b2, Failure, false)
	if b2.State() != Closed {
		t.Fatal("failures outside the sliding window must not count")
	}
}

func TestBreakerHalfOpenProbes(t *testing.T) {
	c := newClock()
	var transitions []string
	b := NewBreaker(cfg, c.now, func(from, to State) { transitions = append(transitions, from.String()+">"+to.String()) })
	for i := 0; i < 10; i++ {
		call(t, b, Failure, false)
	}
	c.advance(15 * time.Second)

	var tickets []*Ticket
	for i := 0; i < 3; i++ {
		tk, err := b.Allow()
		if err != nil {
			t.Fatalf("probe %d rejected: %v", i, err)
		}
		tickets = append(tickets, tk)
	}
	if _, err := b.Allow(); err != ErrOpen {
		t.Fatal("only half_open_probes concurrent probes are allowed")
	}
	tickets[0].Done(Ignored, false) // 归还名额，但不算成功
	tk, err := b.Allow()
	if err != nil {
		t.Fatal("an ignored probe must free its slot")
	}
	tickets[0] = tk
	tickets[0].Done(Success, false)
	tickets[1].Done(Success, false)
	if b.State() != HalfOpen {
		t.Fatal("must stay half-open until all probes succeed")
	}
	tickets[2].Done(Success, false)
	if b.State() != Closed {
		t.Fatalf("all probes succeeded, want closed, got %s", b.State())
	}

	// 任一探测失败：立即重新打开
	for i := 0; i < 10; i++ {
		call(t, b, Failure, false)
	}
	c.advance(15 * time.Second)
	p1, _ := b.Allow()
	p2, _ := b.Allow()
	p1.Done(Failure, false)
	if b.State() != Open {
		t.Fatal("a failed probe must re-open the breaker")
	}
	p2.Done(Success, false) // 旧 generation 的结果被丢弃
	if b.State() != Open {
		t.Fatal("result from a previous generation must be ignored")
	}
	want := []string{"closed>open", "open>half_open", "half_open>closed", "closed>open", "open>half_open", "half_open>open"}
	if len(transitions) != len(want) {
		t.Fatalf("transitions = %v, want %v", transitions, want)
	}
}

func TestStaleTicketFromBeforeOpenIsDiscarded(t *testing.T) {
	c := newClock()
	b := NewBreaker(cfg, c.now, nil)
	slow, _ := b.Allow() // 打开之前发出、很久之后才返回的调用
	for i := 0; i < 10; i++ {
		call(t, b, Failure, false)
	}
	c.advance(15 * time.Second)
	probe, _ := b.Allow()
	slow.Done(Failure, false)
	if b.State() != HalfOpen {
		t.Fatal("a stale failure must not affect the half-open state")
	}
	probe.Done(Success, false)
}

func TestRecordFailureOnlyFeedsTheWindow(t *testing.T) {
	c := newClock()
	b := NewBreaker(cfg, c.now, nil)
	for i := 0; i < 10; i++ {
		call(t, b, Success, false) // 10 个流都在首个 chunk 时成功
	}
	for i := 0; i < 10; i++ {
		b.RecordFailure() // 之后都中途失败
	}
	if b.State() != Open {
		t.Fatal("mid-stream failures must count toward the failure rate (10/20 = 50%)")
	}
	c.advance(15 * time.Second)
	probe, _ := b.Allow()
	b.RecordFailure() // 半开状态下的中途失败不影响探测判定
	if b.State() != HalfOpen {
		t.Fatal("RecordFailure must not affect half-open probing")
	}
	probe.Done(Success, false)
}

func TestFullJitterRange(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for attempt, upper := range map[int]time.Duration{1: 100 * time.Millisecond, 2: 200 * time.Millisecond, 3: 400 * time.Millisecond, 10: 2 * time.Second} {
		var maxSeen time.Duration
		for i := 0; i < 2000; i++ {
			d := FullJitter(attempt, 100*time.Millisecond, 2*time.Second, r)
			if d < 0 || d > upper {
				t.Fatalf("attempt %d: %s outside [0, %s]", attempt, d, upper)
			}
			maxSeen = max(maxSeen, d)
		}
		if maxSeen < upper*8/10 {
			t.Errorf("attempt %d: max %s, jitter should cover the full range up to %s", attempt, maxSeen, upper)
		}
	}
}

func TestRetryBudget(t *testing.T) {
	c := newClock()
	b := NewRetryBudget(0.1, 0, 10*time.Second, c.now)
	for i := 0; i < 100; i++ {
		b.Deposit()
	}
	granted := 0
	for i := 0; i < 50; i++ {
		if b.TryWithdraw() {
			granted++
		}
	}
	if granted != 10 {
		t.Fatalf("granted %d retries for 100 requests, want 10 (10%%)", granted)
	}
	c.advance(11 * time.Second) // 窗口滑过：旧请求和旧重试都不再计入
	if b.TryWithdraw() {
		t.Fatal("no requests in the window: no budget without a floor")
	}

	floor := NewRetryBudget(0.1, 1, 10*time.Second, c.now) // 保底 1 次/秒 × 10s
	granted = 0
	for i := 0; i < 20; i++ {
		if floor.TryWithdraw() {
			granted++
		}
	}
	if granted != 10 {
		t.Fatalf("floor granted %d, want 10", granted)
	}
}
