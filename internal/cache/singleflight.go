package cache

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
)

// Group 在进程内合并同一个 cache key 的并发未命中（DESIGN.md §16.8）。不做跨实例的分布式锁：
// 跨实例的重复调用最多是实例数 N 次；分布式锁要在每次未命中时多一次 Redis 往返，
// 还会引入“持有锁的实例崩溃、等待者等到锁超时”的新故障模式。
type Group struct {
	mu      sync.Mutex
	flights map[string]*Flight
}

func NewGroup() *Group { return &Group{flights: map[string]*Flight{}} }

// Outcome 是一次上游调用的结果。Reusable 为 true 时 Resp 可以分发给等待者（首选目标的、可缓存的完整响应）；
// Private 是 leader 自己需要的信息（例如编排报告和错误），等待者不使用。
type Outcome struct {
	Resp     *openai.ChatCompletionResponse
	Reusable bool
	Private  any
}

// Flight 是一个进行中的上游调用。
type Flight struct {
	key     string
	done    chan struct{}
	out     Outcome
	waiters int
	// cancel 非 nil 表示调用运行在脱离请求的 context 上（非流式 leader）：所有等待者都离开时由最后一个离开者取消它。
	cancel context.CancelFunc
}

// ErrNotReusable：leader 的结果不能复用（错误、不完整、fallback 的响应），等待者应自己调用上游。
var ErrNotReusable = errors.New("in-flight result is not reusable")

// ErrWaitTimeout：等待超过上限，等待者应自己调用上游。
var ErrWaitTimeout = errors.New("timed out waiting for in-flight call")

// Join 加入 key 对应的进行中调用；没有时登记一个新的，并返回 leader = true。返回的 Flight 已经计入一个等待者。
func (g *Group) Join(key string) (f *Flight, leader bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if f, ok := g.flights[key]; ok {
		f.waiters++
		return f, false
	}
	f = &Flight{key: key, done: make(chan struct{}), waiters: 1}
	g.flights[key] = f
	return f, true
}

// Detach 把 leader 的调用标记为运行在脱离请求的 context 上：只有当所有等待者都离开时才取消。
// 避免“leader 的客户端断开，导致所有等待者一起失败”。
func (g *Group) Detach(f *Flight, cancel context.CancelFunc) {
	g.mu.Lock()
	defer g.mu.Unlock()
	f.cancel = cancel
}

// Publish 由 leader 调用一次：注销 key 并唤醒所有等待者。
func (g *Group) Publish(f *Flight, out Outcome) {
	g.mu.Lock()
	if g.flights[f.key] == f {
		delete(g.flights, f.key)
	}
	g.mu.Unlock()
	f.out = out
	close(f.done)
}

// Wait 等待调用完成，最多 maxWait（0 表示只受 ctx 约束）。ctx 取消或超时时退出：
// 等待者计数减一，降到 0 且调用是脱离 context 的就取消它。
func (g *Group) Wait(ctx context.Context, f *Flight, maxWait time.Duration) (Outcome, error) {
	var timeout <-chan time.Time
	if maxWait > 0 {
		t := time.NewTimer(maxWait)
		defer t.Stop()
		timeout = t.C
	}
	select {
	case <-f.done:
		return f.out, nil
	case <-ctx.Done():
		g.leave(f)
		return Outcome{}, ctx.Err()
	case <-timeout:
		g.leave(f)
		return Outcome{}, ErrWaitTimeout
	}
}

func (g *Group) leave(f *Flight) {
	g.mu.Lock()
	defer g.mu.Unlock()
	f.waiters--
	if f.waiters == 0 && f.cancel != nil {
		f.cancel()
	}
}
