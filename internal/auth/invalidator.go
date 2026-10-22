package auth

import (
	"context"
	"encoding/hex"
	"log/slog"
	"sync"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/observability"
)

type InvalidatorOptions struct {
	// DoubleDeleteDelay 是延迟双删的延迟，默认 1s。
	DoubleDeleteDelay time.Duration
	// RetryWindow 是 Redis 删除失败后后台重试的最长持续时间，取 L2 TTL：超过它旧条目已自然过期。
	RetryWindow time.Duration
	// SyncAttempts 是同步删除的尝试次数，默认 3。
	SyncAttempts int
	Metrics      *observability.Metrics
	Logger       *slog.Logger
}

// Invalidator 在 PG 修改提交之后失效认证缓存（DESIGN.md §10.3）：
//
//	删 Redis（同步重试）→ PUBLISH → 约 1s 后异步再删一次 Redis 并再 PUBLISH 一次（延迟双删）。
//
// 删除失败时返回 degraded，并交给后台重试。后台任务在 Close 时等待结束或被取消。
type Invalidator struct {
	l2     SharedCache
	local  *Authenticator
	opts   InvalidatorOptions
	m      *observability.Metrics
	log    *slog.Logger
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func NewInvalidator(l2 SharedCache, local *Authenticator, opts InvalidatorOptions) *Invalidator {
	if opts.DoubleDeleteDelay <= 0 {
		opts.DoubleDeleteDelay = time.Second
	}
	if opts.RetryWindow <= 0 {
		opts.RetryWindow = 5 * time.Minute
	}
	if opts.SyncAttempts <= 0 {
		opts.SyncAttempts = 3
	}
	if opts.Metrics == nil {
		opts.Metrics = observability.NewMetrics()
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Invalidator{l2: l2, local: local, opts: opts, m: opts.Metrics, log: opts.Logger, ctx: ctx, cancel: cancel}
}

// Keys 失效一组 key 的缓存。返回 false 表示降级：Redis 删除或广播失败，最坏生效延迟变为 L2 TTL。
func (i *Invalidator) Keys(ctx context.Context, hashes [][]byte) bool {
	return i.invalidate(ctx, Invalidation{Hashes: hexAll(hashes)})
}

// Tenant 失效一个租户下全部 key 的缓存。
func (i *Invalidator) Tenant(ctx context.Context, tenantID string, hashes [][]byte) bool {
	return i.invalidate(ctx, Invalidation{Hashes: hexAll(hashes), TenantID: tenantID})
}

func (i *Invalidator) invalidate(ctx context.Context, inv Invalidation) bool {
	// 本实例的 L1 直接删，不依赖自己能收到自己的广播。
	if i.local != nil {
		i.local.Apply(inv)
		i.m.AuthInvalidations.WithLabelValues("local").Inc()
	}
	ok := true
	if err := i.deleteWithRetry(ctx, inv.Hashes); err != nil {
		ok = false
		i.m.AuthInvalidationFailures.WithLabelValues("delete").Inc()
		i.log.Error("auth cache delete failed, retrying in background", slog.Any("err", err))
		i.goBackground(func(ctx context.Context) { i.retryInBackground(ctx, inv) })
	}
	if err := i.l2.Publish(ctx, inv); err != nil {
		ok = false
		i.m.AuthInvalidationFailures.WithLabelValues("publish").Inc()
		i.log.Error("auth invalidation publish failed, other instances fall back to L1 TTL", slog.Any("err", err))
	}
	i.goBackground(func(ctx context.Context) { i.doubleDelete(ctx, inv) })
	return ok
}

func (i *Invalidator) deleteWithRetry(ctx context.Context, hashes []string) error {
	var err error
	backoff := 50 * time.Millisecond
	for attempt := 0; attempt < i.opts.SyncAttempts; attempt++ {
		if attempt > 0 {
			if !sleep(ctx, backoff) {
				return ctx.Err()
			}
			backoff *= 2
		}
		if err = i.l2.Delete(ctx, hashes...); err == nil {
			return nil
		}
	}
	return err
}

// doubleDelete 覆盖缓存旁路竞态：某个实例在 PG 提交前读到旧值、在第一次删除后才写回 Redis。
// 第二次删除之后还要再广播一次，因为竞态期间可能已有实例把旧值读进了 L1。
func (i *Invalidator) doubleDelete(ctx context.Context, inv Invalidation) {
	if !sleep(ctx, i.opts.DoubleDeleteDelay) {
		return
	}
	if err := i.l2.Delete(ctx, inv.Hashes...); err != nil {
		i.log.Warn("delayed second auth cache delete failed", slog.Any("err", err))
	}
	if i.local != nil {
		i.local.Apply(inv)
	}
	if err := i.l2.Publish(ctx, inv); err != nil {
		i.log.Warn("delayed second auth invalidation publish failed", slog.Any("err", err))
	}
}

// retryInBackground 以指数退避（1s→30s）重试删除，最多持续 RetryWindow；成功后补发一次广播。
func (i *Invalidator) retryInBackground(ctx context.Context, inv Invalidation) {
	deadline := time.Now().Add(i.opts.RetryWindow)
	backoff := time.Second
	for time.Now().Before(deadline) {
		if !sleep(ctx, min(backoff, time.Until(deadline))) {
			return
		}
		if err := i.l2.Delete(ctx, inv.Hashes...); err == nil {
			_ = i.l2.Publish(ctx, inv)
			i.log.Info("auth cache delete succeeded on background retry")
			return
		}
		backoff = min(2*backoff, 30*time.Second)
	}
	i.log.Error("giving up auth cache delete: retry window elapsed, stale entries have expired by TTL")
}

func (i *Invalidator) goBackground(fn func(context.Context)) {
	i.wg.Add(1)
	go func() {
		defer i.wg.Done()
		fn(i.ctx)
	}()
}

// Close 等待后台任务完成；ctx 到期时取消剩余任务（进程退出后由 TTL 兜底）。
func (i *Invalidator) Close(ctx context.Context) {
	done := make(chan struct{})
	go func() { i.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		i.cancel()
		<-done
	}
	i.cancel()
}

func hexAll(hashes [][]byte) []string {
	out := make([]string, len(hashes))
	for j, h := range hashes {
		out[j] = hex.EncodeToString(h)
	}
	return out
}

func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
