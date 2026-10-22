//go:build integration

package auth_test

import (
	"context"
	"io"
	"log/slog"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"

	"github.com/Cloud-Eason/llm-gateway/internal/auth"
	"github.com/Cloud-Eason/llm-gateway/internal/observability"
	"github.com/Cloud-Eason/llm-gateway/internal/store"
	"github.com/Cloud-Eason/llm-gateway/internal/testinfra"
)

var env *testinfra.Env

func TestMain(m *testing.M) { os.Exit(testinfra.Main(m, &env)) }

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// countingSource counts lookups against PG.
type countingSource struct {
	*store.Store
	calls atomic.Int64
}

func (c *countingSource) LookupKeyByHash(ctx context.Context, hash []byte) (*store.KeyAuth, error) {
	c.calls.Add(1)
	return c.Store.LookupKeyByHash(ctx, hash)
}

// cluster simulates multiple gateway instances on the same PG + Redis.
type cluster struct {
	t      *testing.T
	st     *store.Store
	src    *countingSource
	rdb    *redis.Client
	prefix string
}

func newCluster(t *testing.T) *cluster {
	t.Helper()
	st := env.NewStore(t)
	rdb, prefix := env.NewRedis(t)
	return &cluster{t: t, st: st, src: &countingSource{Store: st}, rdb: rdb, prefix: prefix}
}

type instance struct {
	authn *auth.Authenticator
	inv   *auth.Invalidator
	m     *observability.Metrics
}

// newInstance creates a "gateway instance". subscribe=false simulates an instance that misses Pub/Sub messages.
func (c *cluster) newInstance(l1TTL time.Duration, subscribe bool) *instance {
	c.t.Helper()
	m := observability.NewMetrics()
	l2 := auth.NewRedisCache(c.rdb, c.prefix, time.Second, quiet)
	a := auth.New(c.src, l2, auth.Options{L1TTL: l1TTL, L2TTL: 5 * time.Minute, NegativeTTL: 10 * time.Second, Metrics: m, Logger: quiet})
	inv := auth.NewInvalidator(l2, a, auth.InvalidatorOptions{DoubleDeleteDelay: 100 * time.Millisecond, Metrics: m, Logger: quiet})
	ctx, cancel := context.WithCancel(context.Background())
	c.t.Cleanup(func() {
		cancel()
		inv.Close(context.Background())
	})
	if subscribe {
		go a.Run(ctx)
		// Wait until the subscription is actually established; otherwise the test's first message may arrive before it.
		waitFor(c.t, func() bool {
			n, _ := c.rdb.PubSubNumSub(context.Background(), l2.Channel()).Result()
			return n[l2.Channel()] > 0
		}, "subscription was not established")
	}
	return &instance{authn: a, inv: inv, m: m}
}

func (c *cluster) createKey(tenantID string) (auth.GeneratedKey, *store.Key) {
	c.t.Helper()
	gen, _ := auth.GenerateKey()
	k, err := c.st.CreateKey(context.Background(), store.Actor{Name: "test", RequestID: "r"}, store.NewKey{
		TenantID: tenantID, Name: "k", Hash: gen.Hash[:], Prefix: gen.Prefix, AllowedModels: []string{"*"}, RPMLimit: 1, TPMLimit: 1,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	return gen, k
}

func (c *cluster) tenant() *store.Tenant {
	c.t.Helper()
	tn, err := c.st.CreateTenant(context.Background(), store.Actor{Name: "test", RequestID: "r"}, "acme")
	if err != nil {
		c.t.Fatal(err)
	}
	return tn
}

func (c *cluster) disableKey(k *store.Key) {
	c.t.Helper()
	if _, err := c.st.UpdateKey(context.Background(), store.Actor{Name: "test", RequestID: "r"}, store.ActionKeyUpdate, k.ID,
		func(k *store.Key) error { k.Status = store.StatusDisabled; return nil }); err != nil {
		c.t.Fatal(err)
	}
}

// Instance A disables a key; instance B is invalidated immediately via Pub/Sub, long before the L1 TTL.
func TestDisableKeyPropagatesViaPubSub(t *testing.T) {
	c := newCluster(t)
	tn := c.tenant()
	gen, k := c.createKey(tn.ID)
	a := c.newInstance(time.Minute, true)
	b := c.newInstance(time.Minute, true)

	if _, err := b.authn.Authenticate(context.Background(), bearer(gen)); err != nil {
		t.Fatal(err)
	}
	c.disableKey(k)
	start := time.Now()
	if !a.inv.Keys(context.Background(), [][]byte{k.Hash}) {
		t.Fatal("invalidation reported degraded")
	}
	waitFor(t, func() bool {
		_, err := b.authn.Authenticate(context.Background(), bearer(gen))
		return err == auth.ErrKeyDisabled
	}, "instance B never saw the disabled key")
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("propagation took %s, expected sub-second via Pub/Sub", elapsed)
	}
	if got := testutil.ToFloat64(b.m.AuthInvalidations.WithLabelValues("pubsub")); got < 1 {
		t.Errorf("instance B pubsub invalidations = %v", got)
	}
}

// Pub/Sub delivery is not guaranteed: an instance that misses the message is invalidated at most after the L1 TTL (Redis was already cleared, so the lookup gets the new state).
func TestMissedPubSubFallsBackToL1TTL(t *testing.T) {
	c := newCluster(t)
	tn := c.tenant()
	gen, k := c.createKey(tn.ID)
	a := c.newInstance(time.Minute, true)
	deaf := c.newInstance(300*time.Millisecond, false)

	if _, err := deaf.authn.Authenticate(context.Background(), bearer(gen)); err != nil {
		t.Fatal(err)
	}
	c.disableKey(k)
	a.inv.Keys(context.Background(), [][]byte{k.Hash})

	if _, err := deaf.authn.Authenticate(context.Background(), bearer(gen)); err != nil {
		t.Fatalf("within L1 TTL the stale snapshot is still served (documented worst case), got %v", err)
	}
	time.Sleep(350 * time.Millisecond)
	if _, err := deaf.authn.Authenticate(context.Background(), bearer(gen)); err != auth.ErrKeyDisabled {
		t.Fatalf("after L1 TTL: got %v, want api_key_disabled", err)
	}
}

// After the subscription connection drops and reconnects, L1 is flushed to make up for messages possibly lost while disconnected.
func TestResubscribeFlushesL1(t *testing.T) {
	c := newCluster(t)
	tn := c.tenant()
	gen, _ := c.createKey(tn.ID)
	b := c.newInstance(time.Minute, true)
	_, _ = b.authn.Authenticate(context.Background(), bearer(gen))

	if err := c.rdb.Do(context.Background(), "CLIENT", "KILL", "TYPE", "pubsub").Err(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		return testutil.ToFloat64(b.m.AuthInvalidations.WithLabelValues("reconnect_flush")) >= 1
	}, "resubscription did not flush L1")

	l1Miss := b.m.AuthCacheLookups.WithLabelValues("l1", "miss")
	before := testutil.ToFloat64(l1Miss)
	_, _ = b.authn.Authenticate(context.Background(), bearer(gen))
	if testutil.ToFloat64(l1Miss) != before+1 {
		t.Fatal("L1 entry should have been flushed after resubscribe")
	}
}

func TestDisableTenantInvalidatesAllKeys(t *testing.T) {
	c := newCluster(t)
	tn := c.tenant()
	gen1, _ := c.createKey(tn.ID)
	gen2, _ := c.createKey(tn.ID)
	a := c.newInstance(time.Minute, true)
	b := c.newInstance(time.Minute, true)
	for _, g := range []auth.GeneratedKey{gen1, gen2} {
		if _, err := b.authn.Authenticate(context.Background(), bearer(g)); err != nil {
			t.Fatal(err)
		}
	}

	res, err := c.st.UpdateTenant(context.Background(), store.Actor{Name: "test", RequestID: "r"}, tn.ID,
		func(t *store.Tenant) error { t.Status = store.StatusDisabled; return nil })
	if err != nil {
		t.Fatal(err)
	}
	a.inv.Tenant(context.Background(), tn.ID, res.KeyHashes)
	for _, g := range []auth.GeneratedKey{gen1, gen2} {
		waitFor(t, func() bool {
			_, err := b.authn.Authenticate(context.Background(), bearer(g))
			return err == auth.ErrTenantDisabled
		}, "key of a disabled tenant must return tenant_disabled")
	}
}

// Negative cache: repeated requests with the same invalid key query PG only once; another instance also hits the negative cache in Redis.
func TestNegativeCacheShieldsDatabase(t *testing.T) {
	c := newCluster(t)
	a := c.newInstance(time.Minute, false)
	b := c.newInstance(time.Minute, false)
	unknown, _ := auth.GenerateKey()
	for i := 0; i < 20; i++ {
		for _, inst := range []*instance{a, b} {
			if _, err := inst.authn.Authenticate(context.Background(), bearer(unknown)); err != auth.ErrInvalidKey {
				t.Fatalf("got %v", err)
			}
		}
	}
	if got := c.src.calls.Load(); got != 1 {
		t.Fatalf("database lookups = %d, want 1", got)
	}
}
