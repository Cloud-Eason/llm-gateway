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
	// DoubleDeleteDelay is the delay of the delayed double delete; default 1s.
	DoubleDeleteDelay time.Duration
	// RetryWindow is the maximum duration of background retries after a failed Redis delete; set to the L2 TTL, after which stale entries have expired anyway.
	RetryWindow time.Duration
	// SyncAttempts is the number of synchronous delete attempts; default 3.
	SyncAttempts int
	Metrics      *observability.Metrics
	Logger       *slog.Logger
}

// Invalidator invalidates the auth cache after a PG change is committed (DESIGN.md §10.3):
//
//	delete from Redis (synchronous retries) → PUBLISH → after ~1s, asynchronously delete from Redis again and PUBLISH again (delayed double delete).
//
// If deletion fails, it returns degraded and hands off to background retries. Background tasks are awaited or canceled in Close.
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

// Keys invalidates the cache for a set of keys. false means degraded: the Redis delete or broadcast failed, and the worst-case propagation delay becomes the L2 TTL.
func (i *Invalidator) Keys(ctx context.Context, hashes [][]byte) bool {
	return i.invalidate(ctx, Invalidation{Hashes: hexAll(hashes)})
}

// Tenant invalidates the cache for all keys of a tenant.
func (i *Invalidator) Tenant(ctx context.Context, tenantID string, hashes [][]byte) bool {
	return i.invalidate(ctx, Invalidation{Hashes: hexAll(hashes), TenantID: tenantID})
}

func (i *Invalidator) invalidate(ctx context.Context, inv Invalidation) bool {
	// Delete from this instance's L1 directly instead of relying on receiving our own broadcast.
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

// doubleDelete covers the cache-aside race: an instance reads the old value before the PG commit and writes it back to Redis after the first delete.
// The second delete is followed by another broadcast, because during the race some instance may already have loaded the old value into L1.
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

// retryInBackground retries the delete with exponential backoff (1s→30s) for up to RetryWindow; on success it broadcasts once more.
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

// Close waits for background tasks; when ctx expires, remaining tasks are canceled (the TTL is the safety net after the process exits).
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
