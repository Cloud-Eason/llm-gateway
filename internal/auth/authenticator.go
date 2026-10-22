package auth

import (
	"context"
	"encoding/hex"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/hashicorp/golang-lru/v2/expirable"
	"golang.org/x/sync/singleflight"

	"github.com/Cloud-Eason/llm-gateway/internal/observability"
	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/store"
)

// Source is the authoritative source of auth data (PostgreSQL).
type Source interface {
	LookupKeyByHash(ctx context.Context, hash []byte) (*store.KeyAuth, error)
}

type Options struct {
	L1Size      int
	L1TTL       time.Duration
	L2TTL       time.Duration
	NegativeTTL time.Duration
	// LookupTimeout bounds the total duration of one lookup (L2 + PG).
	LookupTimeout time.Duration
	Metrics       *observability.Metrics
	Logger        *slog.Logger
	Now           func() time.Time
}

// Authenticator looks up authorization snapshots in order: L1 (in-process LRU) → L2 (SharedCache) → Source.
type Authenticator struct {
	src  Source
	l2   SharedCache // may be nil: L1 + Source only
	pos  *expirable.LRU[string, *Principal]
	neg  *expirable.LRU[string, struct{}]
	sf   singleflight.Group
	opts Options
	m    *observability.Metrics
	log  *slog.Logger
}

func New(src Source, l2 SharedCache, opts Options) *Authenticator {
	if opts.L1Size <= 0 {
		opts.L1Size = 10000
	}
	if opts.LookupTimeout <= 0 {
		opts.LookupTimeout = 5 * time.Second
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Metrics == nil {
		opts.Metrics = observability.NewMetrics()
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Authenticator{
		src:  src,
		l2:   l2,
		pos:  expirable.NewLRU[string, *Principal](opts.L1Size, nil, opts.L1TTL),
		neg:  expirable.NewLRU[string, struct{}](opts.L1Size, nil, opts.NegativeTTL),
		opts: opts,
		m:    opts.Metrics,
		log:  opts.Logger,
	}
}

var errNotFound = errors.New("api key not found")

// Authenticate parses the Authorization header and returns the authorization snapshot. The returned error is always an *Error.
func (a *Authenticator) Authenticate(ctx context.Context, authorization string) (*Principal, *Error) {
	raw, ok := strings.CutPrefix(authorization, "Bearer ")
	if !ok || strings.TrimSpace(raw) == "" {
		return nil, ErrMissingKey
	}
	sum, ok := ParseKey(strings.TrimSpace(raw))
	if !ok {
		return nil, ErrInvalidKey
	}
	h := hex.EncodeToString(sum[:])

	if p, ok := a.pos.Get(h); ok {
		a.m.AuthCacheLookups.WithLabelValues("l1", "hit").Inc()
		return p, p.check(a.opts.Now())
	}
	if _, ok := a.neg.Get(h); ok {
		a.m.AuthCacheLookups.WithLabelValues("l1", "negative").Inc()
		return nil, ErrInvalidKey
	}
	a.m.AuthCacheLookups.WithLabelValues("l1", "miss").Inc()

	// singleflight: when a hot key's L1 entry expires, concurrent requests hit the source only once.
	// The lookup uses a context detached from the request: the first client disconnecting must not fail the other waiters.
	v, err, _ := a.sf.Do(h, func() (any, error) {
		lctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), a.opts.LookupTimeout)
		defer cancel()
		return a.load(lctx, h, sum[:])
	})
	switch {
	case errors.Is(err, errNotFound):
		a.neg.Add(h, struct{}{})
		return nil, ErrInvalidKey
	case err != nil:
		observability.LoggerFrom(ctx).Error("api key lookup failed", slog.Any("err", err))
		return nil, ErrUnavailable
	}
	p := v.(*Principal)
	a.pos.Add(h, p)
	return p, p.check(a.opts.Now())
}

// load checks L2 then Source, and backfills L2. On an L2 error it goes straight to the source: PG is authoritative, so there is no fail-open risk.
func (a *Authenticator) load(ctx context.Context, h string, hash []byte) (*Principal, error) {
	if a.l2 != nil {
		p, negative, err := a.l2.Get(ctx, h)
		switch {
		case err != nil:
			a.m.AuthCacheLookups.WithLabelValues("l2", "error").Inc()
			a.log.Warn("auth L2 cache unavailable, falling back to database", slog.Any("err", err))
		case negative:
			a.m.AuthCacheLookups.WithLabelValues("l2", "negative").Inc()
			return nil, errNotFound
		case p != nil:
			a.m.AuthCacheLookups.WithLabelValues("l2", "hit").Inc()
			return p, nil
		default:
			a.m.AuthCacheLookups.WithLabelValues("l2", "miss").Inc()
		}
	}

	rec, err := a.src.LookupKeyByHash(ctx, hash)
	if errors.Is(err, store.ErrNotFound) {
		a.m.AuthCacheLookups.WithLabelValues("db", "negative").Inc()
		a.setL2(ctx, h, nil, a.opts.NegativeTTL)
		return nil, errNotFound
	}
	if err != nil {
		a.m.AuthCacheLookups.WithLabelValues("db", "error").Inc()
		return nil, err
	}
	a.m.AuthCacheLookups.WithLabelValues("db", "hit").Inc()
	p := principalFromRecord(rec)
	a.setL2(ctx, h, p, a.opts.L2TTL)
	return p, nil
}

func (a *Authenticator) setL2(ctx context.Context, h string, p *Principal, ttl time.Duration) {
	if a.l2 == nil {
		return
	}
	if err := a.l2.Set(ctx, h, p, ttl); err != nil {
		a.log.Warn("failed to populate auth L2 cache", slog.Any("err", err))
	}
}

// Middleware authenticates the request, stores the Principal in the context and adds tenant info to the log fields.
func (a *Authenticator) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, aerr := a.Authenticate(r.Context(), r.Header.Get("Authorization"))
		if aerr != nil {
			a.m.AuthRequests.WithLabelValues(aerr.Result).Inc()
			openai.WriteError(w, aerr.HTTPError())
			return
		}
		a.m.AuthRequests.WithLabelValues("ok").Inc()
		ctx := r.Context()
		if info := observability.RequestInfoFrom(ctx); info != nil {
			info.TenantID, info.KeyPrefix = p.TenantID, p.KeyPrefix
		}
		ctx = observability.WithLogger(ctx, observability.LoggerFrom(ctx).With(
			slog.String("tenant_id", p.TenantID), slog.String("key_prefix", p.KeyPrefix)))
		next.ServeHTTP(w, r.WithContext(WithPrincipal(ctx, p)))
	})
}

// Apply removes the affected entries from this instance's L1.
func (a *Authenticator) Apply(inv Invalidation) {
	for _, h := range inv.Hashes {
		a.pos.Remove(h)
		a.neg.Remove(h)
	}
	if inv.TenantID == "" {
		return
	}
	for _, h := range a.pos.Keys() {
		if p, ok := a.pos.Peek(h); ok && p.TenantID == inv.TenantID {
			a.pos.Remove(h)
		}
	}
}

// Flush clears this instance's L1.
func (a *Authenticator) Flush() {
	a.pos.Purge()
	a.neg.Purge()
}

// Run subscribes to invalidation messages until ctx is done, retrying with backoff on subscription errors.
// Every "resubscription" after the first means the connection dropped and messages may have been lost, so the whole L1 is flushed.
func (a *Authenticator) Run(ctx context.Context) {
	if a.l2 == nil {
		return
	}
	subscribed := false
	onSubscribed := func() {
		if subscribed {
			a.Flush()
			a.m.AuthInvalidations.WithLabelValues("reconnect_flush").Inc()
			a.log.Info("auth invalidation channel resubscribed, L1 cache flushed")
		}
		subscribed = true
	}
	onMessage := func(inv Invalidation) {
		a.Apply(inv)
		a.m.AuthInvalidations.WithLabelValues("pubsub").Inc()
	}
	backoff := 100 * time.Millisecond
	for ctx.Err() == nil {
		err := a.l2.Subscribe(ctx, onSubscribed, onMessage)
		if ctx.Err() != nil {
			return
		}
		a.log.Warn("auth invalidation subscription ended, retrying", slog.Any("err", err), slog.Duration("backoff", backoff))
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, 5*time.Second)
	}
}
