//go:build integration

package store_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/store"
	"github.com/Cloud-Eason/llm-gateway/internal/testinfra"
)

var env *testinfra.Env

func TestMain(m *testing.M) { os.Exit(testinfra.Main(m, &env)) }

var actor = store.Actor{Name: "alice", RequestID: "req-1", RemoteAddr: "127.0.0.1:5555"}

func newKey(t *testing.T, st *store.Store, tenantID, seed string) *store.Key {
	t.Helper()
	h := sha256.Sum256([]byte(seed))
	k, err := st.CreateKey(context.Background(), actor, store.NewKey{
		TenantID: tenantID, Name: "k-" + seed, Hash: h[:], Prefix: "sk-gw-" + seed,
		AllowedModels: []string{"chat"}, RPMLimit: 60, TPMLimit: 1000,
	})
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func TestMigrateUpDownUp(t *testing.T) {
	st := env.NewStore(t) // already migrated up
	ctx := context.Background()
	for _, cmd := range []string{"down", "up", "status"} {
		if err := store.Migrate(ctx, st.Pool(), cmd, io.Discard); err != nil {
			t.Fatalf("migrate %s: %v", cmd, err)
		}
	}
	if _, err := st.CreateTenant(ctx, actor, "after-reapply"); err != nil {
		t.Fatalf("schema unusable after down/up: %v", err)
	}
}

func TestAuditLogIsAppendOnly(t *testing.T) {
	st := env.NewStore(t)
	ctx := context.Background()
	if _, err := st.CreateTenant(ctx, actor, "acme"); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		"UPDATE audit_log SET actor = 'mallory'",
		"DELETE FROM audit_log",
		"TRUNCATE audit_log",
	} {
		_, err := st.Pool().Exec(ctx, stmt)
		if err == nil || !strings.Contains(err.Error(), "append-only") {
			t.Errorf("%s: got %v, want append-only rejection", stmt, err)
		}
	}
	entries, err := st.ListAudit(ctx, store.AuditFilter{Limit: 10})
	if err != nil || len(entries) != 1 || entries[0].Actor != "alice" {
		t.Fatalf("audit log must be untouched: %+v %v", entries, err)
	}
}

func TestKeyUpdateAuditBeforeAfter(t *testing.T) {
	st := env.NewStore(t)
	ctx := context.Background()
	tenant, err := st.CreateTenant(ctx, actor, "acme")
	if err != nil {
		t.Fatal(err)
	}
	k := newKey(t, st, tenant.ID, "a")

	res, err := st.UpdateKey(ctx, actor, store.ActionKeyUpdate, k.ID, func(k *store.Key) error { k.RPMLimit = 120; return nil })
	if err != nil || !res.Changed || res.Key.RPMLimit != 120 {
		t.Fatalf("update: %+v %v", res, err)
	}
	// no actual change: no audit entry
	res, err = st.UpdateKey(ctx, actor, store.ActionKeyUpdate, k.ID, func(k *store.Key) error { k.RPMLimit = 120; return nil })
	if err != nil || res.Changed {
		t.Fatalf("no-op update must report Changed=false: %+v %v", res, err)
	}

	entries, err := st.ListAudit(ctx, store.AuditFilter{TargetID: k.ID, Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 || entries[0].Action != store.ActionKeyUpdate || entries[1].Action != store.ActionKeyCreate {
		t.Fatalf("want [key.update, key.create], got %+v", entries)
	}
	var before, after store.Key
	_ = json.Unmarshal(entries[0].Before, &before)
	_ = json.Unmarshal(entries[0].After, &after)
	if before.RPMLimit != 60 || after.RPMLimit != 120 {
		t.Fatalf("before/after rpm = %d/%d, want 60/120", before.RPMLimit, after.RPMLimit)
	}
	if entries[0].RequestID != "req-1" || entries[0].ActorVerified {
		t.Errorf("audit metadata wrong: %+v", entries[0])
	}
	if strings.Contains(string(entries[1].After), "key_hash") {
		t.Error("audit record must not contain the key hash")
	}
}

func TestAuditRollsBackWithBusinessChange(t *testing.T) {
	st := env.NewStore(t)
	ctx := context.Background()
	tenant, _ := st.CreateTenant(ctx, actor, "acme")
	k := newKey(t, st, tenant.ID, "a")

	boom := errors.New("validation failed")
	_, err := st.UpdateKey(ctx, actor, store.ActionKeyUpdate, k.ID, func(k *store.Key) error { k.RPMLimit = 999; return boom })
	if !errors.Is(err, boom) {
		t.Fatalf("got %v, want the mutate error", err)
	}
	// violates a CHECK constraint: the UPDATE fails and no audit entry may remain
	_, err = st.UpdateKey(ctx, actor, store.ActionKeyUpdate, k.ID, func(k *store.Key) error { k.Status = "bogus"; return nil })
	if err == nil {
		t.Fatal("expected a check constraint violation")
	}
	if _, err := st.CreateTenant(ctx, actor, "acme"); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("duplicate tenant: got %v, want ErrConflict", err)
	}

	entries, _ := st.ListAudit(ctx, store.AuditFilter{Limit: 50})
	if len(entries) != 2 { // tenant.create + key.create
		t.Fatalf("failed operations must not leave audit records, got %d entries", len(entries))
	}
	got, _ := st.GetKey(ctx, k.ID)
	if got.RPMLimit != 60 || got.Status != store.StatusActive {
		t.Fatalf("key must be unchanged: %+v", got)
	}
}

// Concurrent updates to the same key: FOR UPDATE makes each audit entry's before exactly the previous entry's after, so the history chains end to end.
func TestConcurrentUpdatesProduceChainedAudit(t *testing.T) {
	st := env.NewStore(t)
	ctx := context.Background()
	tenant, _ := st.CreateTenant(ctx, actor, "acme")
	k := newKey(t, st, tenant.ID, "a")

	const n = 10
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := st.UpdateKey(ctx, actor, store.ActionKeyUpdate, k.ID, func(k *store.Key) error { k.RPMLimit++; return nil }); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()

	got, _ := st.GetKey(ctx, k.ID)
	if got.RPMLimit != 60+n {
		t.Fatalf("rpm = %d, want %d (lost update)", got.RPMLimit, 60+n)
	}
	entries, _ := st.ListAudit(ctx, store.AuditFilter{Action: store.ActionKeyUpdate, Limit: 50})
	prev := 60
	for i := len(entries) - 1; i >= 0; i-- { // in chronological order
		var before, after store.Key
		_ = json.Unmarshal(entries[i].Before, &before)
		_ = json.Unmarshal(entries[i].After, &after)
		if before.RPMLimit != prev || after.RPMLimit != prev+1 {
			t.Fatalf("audit chain broken at entry %d: before=%d after=%d, expected before=%d", entries[i].ID, before.RPMLimit, after.RPMLimit, prev)
		}
		prev = after.RPMLimit
	}
}

func TestLookupKeyByHashAndTenantUpdate(t *testing.T) {
	st := env.NewStore(t)
	ctx := context.Background()
	tenant, _ := st.CreateTenant(ctx, actor, "acme")
	k1 := newKey(t, st, tenant.ID, "a")
	newKey(t, st, tenant.ID, "b")

	h := sha256.Sum256([]byte("a"))
	ka, err := st.LookupKeyByHash(ctx, h[:])
	if err != nil || ka.ID != k1.ID || ka.TenantName != "acme" || ka.TenantStatus != store.StatusActive {
		t.Fatalf("lookup: %+v %v", ka, err)
	}
	missing := sha256.Sum256([]byte("nope"))
	if _, err := st.LookupKeyByHash(ctx, missing[:]); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("got %v, want ErrNotFound", err)
	}

	res, err := st.UpdateTenant(ctx, actor, tenant.ID, func(t *store.Tenant) error { t.Status = store.StatusDisabled; return nil })
	if err != nil || !res.Changed || len(res.KeyHashes) != 2 {
		t.Fatalf("tenant update must return both key hashes: %+v %v", res, err)
	}
	ka, _ = st.LookupKeyByHash(ctx, h[:])
	if ka.TenantStatus != store.StatusDisabled {
		t.Fatalf("tenant status = %q", ka.TenantStatus)
	}
	if _, err := st.GetKey(ctx, "not-a-uuid"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("malformed id: got %v, want ErrNotFound", err)
	}
}

func TestListUsage(t *testing.T) {
	st := env.NewStore(t)
	ctx := context.Background()
	tenant, _ := st.CreateTenant(ctx, actor, "acme")
	k := newKey(t, st, tenant.ID, "a")
	_, err := st.Pool().Exec(ctx, `
		INSERT INTO usage_daily (day, tenant_id, api_key_id, model, provider, upstream_model, request_count, prompt_tokens, completion_tokens, cost_usd)
		VALUES ('2026-10-20', $1, $2, 'chat', 'deepseek', 'deepseek-chat', 3, 30, 60, 0.00012345)`, tenant.ID, k.ID)
	if err != nil {
		t.Fatal(err)
	}
	day := time.Date(2026, 10, 20, 0, 0, 0, 0, time.UTC)
	rows, err := st.ListUsage(ctx, store.UsageFilter{TenantID: tenant.ID, From: day, To: day})
	if err != nil || len(rows) != 1 || rows[0].CompletionTokens != 60 || rows[0].CostUSD != "0.00012345" {
		t.Fatalf("usage: %+v %v", rows, err)
	}
}
