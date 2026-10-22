package auth_test

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/auth"
	"github.com/Cloud-Eason/llm-gateway/internal/store"
)

func TestGenerateKeyFormat(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 200; i++ {
		k, err := auth.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		if len(k.Plaintext) != auth.KeyLen || !strings.HasPrefix(k.Plaintext, auth.KeyPrefix) {
			t.Fatalf("bad key %q", k.Plaintext)
		}
		if k.Prefix != k.Plaintext[:len(auth.KeyPrefix)+8] {
			t.Fatalf("prefix %q is not the first 8 random chars of %q", k.Prefix, k.Plaintext)
		}
		hash, ok := auth.ParseKey(k.Plaintext)
		if !ok || hash != k.Hash {
			t.Fatalf("generated key %q does not parse back to its hash", k.Plaintext)
		}
		if seen[k.Plaintext] {
			t.Fatal("duplicate key")
		}
		seen[k.Plaintext] = true
	}
}

func TestParseKeyRejectsMalformed(t *testing.T) {
	good, _ := auth.GenerateKey()
	for _, s := range []string{
		"",
		good.Plaintext[:auth.KeyLen-1],
		good.Plaintext + "0",
		"sk-xx-" + good.Plaintext[6:],
		good.Plaintext[:auth.KeyLen-1] + "-",
	} {
		if _, ok := auth.ParseKey(s); ok {
			t.Errorf("ParseKey(%q) should fail", s)
		}
	}
}

// ---- fakes ----

type fakeSource struct {
	mu    sync.Mutex
	keys  map[string]*store.KeyAuth // hex hash -> record
	calls atomic.Int64
	err   error
	delay time.Duration
}

func (f *fakeSource) LookupKeyByHash(_ context.Context, hash []byte) (*store.KeyAuth, error) {
	f.calls.Add(1)
	time.Sleep(f.delay)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	rec, ok := f.keys[hex.EncodeToString(hash)]
	if !ok {
		return nil, store.ErrNotFound
	}
	cp := *rec
	return &cp, nil
}

func (f *fakeSource) set(k auth.GeneratedKey, mutate func(*store.KeyAuth)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.keys == nil {
		f.keys = map[string]*store.KeyAuth{}
	}
	rec := &store.KeyAuth{
		Key: store.Key{ID: "key-" + k.Prefix, TenantID: "t1", KeyPrefix: k.Prefix, AllowedModels: []string{"chat"},
			RPMLimit: 60, TPMLimit: 1000, Status: store.StatusActive},
		TenantName: "acme", TenantStatus: store.StatusActive,
	}
	if mutate != nil {
		mutate(rec)
	}
	f.keys[hex.EncodeToString(k.Hash[:])] = rec
}

type fakeShared struct {
	mu        sync.Mutex
	data      map[string]*auth.Principal
	negative  map[string]bool
	published []auth.Invalidation
	deletes   int
	failDel   atomic.Int64 // number of upcoming Delete calls that fail
	getErr    error
}

func newFakeShared() *fakeShared {
	return &fakeShared{data: map[string]*auth.Principal{}, negative: map[string]bool{}}
}

func (f *fakeShared) Get(_ context.Context, h string) (*auth.Principal, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getErr != nil {
		return nil, false, f.getErr
	}
	return f.data[h], f.negative[h], nil
}

func (f *fakeShared) Set(_ context.Context, h string, p *auth.Principal, _ time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if p == nil {
		f.negative[h] = true
	} else {
		f.data[h] = p
	}
	return nil
}

func (f *fakeShared) Delete(_ context.Context, hashes ...string) error {
	if f.failDel.Load() > 0 {
		f.failDel.Add(-1)
		return errors.New("redis down")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deletes++
	for _, h := range hashes {
		delete(f.data, h)
		delete(f.negative, h)
	}
	return nil
}

func (f *fakeShared) Publish(_ context.Context, inv auth.Invalidation) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.published = append(f.published, inv)
	return nil
}

func (f *fakeShared) Subscribe(ctx context.Context, _ func(), _ func(auth.Invalidation)) error {
	<-ctx.Done()
	return ctx.Err()
}

func (f *fakeShared) counts() (deletes, published int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.deletes, len(f.published)
}

func newAuthenticator(src auth.Source, l2 auth.SharedCache, now func() time.Time) *auth.Authenticator {
	return auth.New(src, l2, auth.Options{L1TTL: time.Minute, L2TTL: 5 * time.Minute, NegativeTTL: time.Minute, Now: now})
}

func bearer(k auth.GeneratedKey) string { return "Bearer " + k.Plaintext }

// ---- Authenticator ----

func TestAuthenticateStatusCodes(t *testing.T) {
	now := time.Date(2026, 10, 22, 12, 0, 0, 0, time.UTC)
	src := &fakeSource{}
	gen := func(mutate func(*store.KeyAuth)) auth.GeneratedKey {
		k, _ := auth.GenerateKey()
		src.set(k, mutate)
		return k
	}
	past, future := now.Add(-time.Second), now.Add(time.Hour)
	ok := gen(nil)
	notExpired := gen(func(r *store.KeyAuth) { r.ExpiresAt = &future })
	disabled := gen(func(r *store.KeyAuth) { r.Status = store.StatusDisabled })
	expired := gen(func(r *store.KeyAuth) { r.ExpiresAt = &past })
	tenantOff := gen(func(r *store.KeyAuth) { r.TenantStatus = store.StatusDisabled })
	unknown, _ := auth.GenerateKey()

	a := newAuthenticator(src, newFakeShared(), func() time.Time { return now })
	cases := []struct {
		header string
		want   *auth.Error
	}{
		{bearer(ok), nil},
		{bearer(notExpired), nil},
		{"", auth.ErrMissingKey},
		{"Basic abc", auth.ErrMissingKey},
		{"Bearer sk-gw-short", auth.ErrInvalidKey},
		{bearer(unknown), auth.ErrInvalidKey},
		{bearer(disabled), auth.ErrKeyDisabled},
		{bearer(expired), auth.ErrKeyExpired},
		{bearer(tenantOff), auth.ErrTenantDisabled},
	}
	for _, tc := range cases {
		for round := 0; round < 2; round++ { // the second round goes through the L1 cache; results must match
			_, err := a.Authenticate(context.Background(), tc.header)
			if err != tc.want {
				t.Errorf("header %q round %d: got %v, want %v", tc.header, round, err, tc.want)
			}
		}
	}
}

func TestExpiryIsCheckedOnEveryRequestNotCached(t *testing.T) {
	var now atomic.Pointer[time.Time]
	t0 := time.Date(2026, 10, 22, 12, 0, 0, 0, time.UTC)
	now.Store(&t0)
	src := &fakeSource{}
	k, _ := auth.GenerateKey()
	exp := t0.Add(time.Minute)
	src.set(k, func(r *store.KeyAuth) { r.ExpiresAt = &exp })
	a := newAuthenticator(src, nil, func() time.Time { return *now.Load() })

	if _, err := a.Authenticate(context.Background(), bearer(k)); err != nil {
		t.Fatalf("before expiry: %v", err)
	}
	t1 := exp
	now.Store(&t1)
	if _, err := a.Authenticate(context.Background(), bearer(k)); err != auth.ErrKeyExpired {
		t.Fatalf("at expiry (served from L1): got %v, want api_key_expired", err)
	}
}

func TestCachesAvoidDatabase(t *testing.T) {
	src := &fakeSource{}
	k, _ := auth.GenerateKey()
	src.set(k, nil)
	unknown, _ := auth.GenerateKey()
	l2 := newFakeShared()
	a := newAuthenticator(src, l2, nil)

	for i := 0; i < 5; i++ {
		_, _ = a.Authenticate(context.Background(), bearer(k))
		_, _ = a.Authenticate(context.Background(), bearer(unknown))
	}
	if got := src.calls.Load(); got != 2 {
		t.Fatalf("source calls = %d, want 2 (one per key; negative result must be cached too)", got)
	}

	// Another instance: L1 is empty but L2 already has positive and negative entries, so it must not hit the source.
	b := newAuthenticator(src, l2, nil)
	if _, err := b.Authenticate(context.Background(), bearer(k)); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Authenticate(context.Background(), bearer(unknown)); err != auth.ErrInvalidKey {
		t.Fatalf("got %v, want invalid_api_key from L2 negative cache", err)
	}
	if got := src.calls.Load(); got != 2 {
		t.Fatalf("source calls = %d after second instance, want still 2", got)
	}
}

func TestSingleflightCollapsesConcurrentMisses(t *testing.T) {
	src := &fakeSource{delay: 50 * time.Millisecond}
	k, _ := auth.GenerateKey()
	src.set(k, nil)
	a := newAuthenticator(src, nil, nil)

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := a.Authenticate(context.Background(), bearer(k)); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if got := src.calls.Load(); got != 1 {
		t.Fatalf("source calls = %d, want 1", got)
	}
}

func TestL2ErrorFallsBackToSourceAndSourceErrorIs503(t *testing.T) {
	src := &fakeSource{}
	k, _ := auth.GenerateKey()
	src.set(k, nil)
	l2 := newFakeShared()
	l2.getErr = errors.New("redis timeout")

	if _, err := newAuthenticator(src, l2, nil).Authenticate(context.Background(), bearer(k)); err != nil {
		t.Fatalf("L2 failure must fall back to the database, got %v", err)
	}
	src.err = errors.New("pg down")
	if _, err := newAuthenticator(src, l2, nil).Authenticate(context.Background(), bearer(k)); err != auth.ErrUnavailable {
		t.Fatalf("got %v, want auth_unavailable", err)
	}
}

func TestApplyInvalidatesByHashAndTenant(t *testing.T) {
	src := &fakeSource{}
	k1, _ := auth.GenerateKey()
	k2, _ := auth.GenerateKey()
	other, _ := auth.GenerateKey()
	src.set(k1, nil)
	src.set(k2, nil)
	src.set(other, func(r *store.KeyAuth) { r.TenantID = "t2" })
	a := newAuthenticator(src, nil, nil)
	for _, k := range []auth.GeneratedKey{k1, k2, other} {
		_, _ = a.Authenticate(context.Background(), bearer(k))
	}

	src.set(k1, func(r *store.KeyAuth) { r.Status = store.StatusDisabled })
	a.Apply(auth.Invalidation{Hashes: []string{hex.EncodeToString(k1.Hash[:])}})
	if _, err := a.Authenticate(context.Background(), bearer(k1)); err != auth.ErrKeyDisabled {
		t.Fatalf("after invalidation: got %v, want api_key_disabled", err)
	}

	src.set(k2, func(r *store.KeyAuth) { r.TenantStatus = store.StatusDisabled })
	src.set(other, func(r *store.KeyAuth) { r.TenantID = "t2"; r.TenantStatus = store.StatusDisabled })
	a.Apply(auth.Invalidation{TenantID: "t1"}) // no hashes: clear L1 by tenant only
	if _, err := a.Authenticate(context.Background(), bearer(k2)); err != auth.ErrTenantDisabled {
		t.Fatalf("tenant invalidation: got %v, want tenant_disabled", err)
	}
	if _, err := a.Authenticate(context.Background(), bearer(other)); err != nil {
		t.Fatalf("other tenant's L1 entry must survive, got %v", err)
	}
}

// ---- Invalidator ----

func waitFor(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal(msg)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestInvalidatorDoubleDeleteRepublishes(t *testing.T) {
	l2 := newFakeShared()
	inv := auth.NewInvalidator(l2, nil, auth.InvalidatorOptions{DoubleDeleteDelay: 50 * time.Millisecond})
	defer inv.Close(context.Background())

	if !inv.Keys(context.Background(), [][]byte{{1, 2, 3}}) {
		t.Fatal("expected success")
	}
	if d, p := l2.counts(); d != 1 || p != 1 {
		t.Fatalf("immediately: deletes=%d publishes=%d, want 1/1", d, p)
	}
	waitFor(t, func() bool { d, p := l2.counts(); return d == 2 && p == 2 },
		"delayed double delete must delete and publish a second time")
}

func TestInvalidatorDegradedRetriesInBackground(t *testing.T) {
	l2 := newFakeShared()
	l2.failDel.Store(3 + 1) // 3 synchronous attempts + 1 delayed double delete all fail
	inv := auth.NewInvalidator(l2, nil, auth.InvalidatorOptions{DoubleDeleteDelay: 10 * time.Millisecond, RetryWindow: 10 * time.Second})
	defer inv.Close(context.Background())

	if inv.Keys(context.Background(), [][]byte{{9}}) {
		t.Fatal("expected degraded when Redis delete keeps failing")
	}
	waitFor(t, func() bool { d, _ := l2.counts(); return d >= 1 }, "background retry never deleted the entry")
}

func TestInvalidatorAppliesLocalL1Immediately(t *testing.T) {
	src := &fakeSource{}
	k, _ := auth.GenerateKey()
	src.set(k, nil)
	a := newAuthenticator(src, nil, nil)
	_, _ = a.Authenticate(context.Background(), bearer(k))

	src.set(k, func(r *store.KeyAuth) { r.Status = store.StatusDisabled })
	inv := auth.NewInvalidator(newFakeShared(), a, auth.InvalidatorOptions{})
	defer inv.Close(context.Background())
	inv.Keys(context.Background(), [][]byte{k.Hash[:]})

	if _, err := a.Authenticate(context.Background(), bearer(k)); err != auth.ErrKeyDisabled {
		t.Fatalf("got %v, want api_key_disabled right after invalidation", err)
	}
}
