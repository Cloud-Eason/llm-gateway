//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/store"
)

var meterDay = time.Date(2026, 10, 22, 0, 0, 0, 0, time.UTC)

func meteredEvent(id, tenantID, keyID string, ts time.Time) store.MeteredEvent {
	price := store.Price{InputCacheHit: 0.07, InputCacheMiss: 0.28, Output: 1.1}
	return store.MeteredEvent{
		EventID: id, Day: meterDay, TS: ts, TenantID: tenantID, APIKeyID: keyID, Model: "chat",
		Provider: "deepseek", UpstreamModel: "deepseek-chat",
		Usage: store.MeteredUsage{Prompt: 1000, CachedPrompt: 400, Completion: 500}, Price: price,
		Attempts: []store.MeteredAttempt{
			{Provider: "deepseek", UpstreamModel: "deepseek-chat", KeyID: "k0", Outcome: "502",
				Usage: store.MeteredUsage{Prompt: 1000}, Price: price},
			{Provider: "deepseek", UpstreamModel: "deepseek-chat", KeyID: "k1", Outcome: "ok",
				Usage: store.MeteredUsage{Prompt: 1000, CachedPrompt: 400, Completion: 500}, Price: price},
		},
	}
}

// A batch delivered twice, and an id repeated within one batch, are counted once; costs come from the price snapshot in NUMERIC.
func TestApplyUsageCountsEachEventOnce(t *testing.T) {
	st := env.NewStore(t)
	ctx := context.Background()
	tenant, _ := st.CreateTenant(ctx, actor, "acme")
	k := newKey(t, st, tenant.ID, "m")
	if err := st.EnsureDedupPartitions(ctx, meterDay.AddDate(0, 0, -1), meterDay.AddDate(0, 0, 1)); err != nil {
		t.Fatal(err)
	}
	ts := meterDay.Add(10 * time.Hour)
	a := meteredEvent("11111111-1111-4111-8111-111111111111", tenant.ID, k.ID, ts)
	b := meteredEvent("22222222-2222-4222-8222-222222222222", tenant.ID, k.ID, ts.Add(time.Minute))
	b.Usage, b.Attempts = store.MeteredUsage{}, nil
	b.CacheHit, b.CostSavedUSD = true, 0.00073

	n, err := st.ApplyUsage(ctx, []store.MeteredEvent{a, b, a}, []store.RejectedRecord{{Reason: "invalid", Topic: "usage-events", Partition: 2, Offset: 7, Record: []byte("{")}})
	if err != nil || n != 2 {
		t.Fatalf("first delivery: new=%d err=%v, want 2 new", n, err)
	}
	n, err = st.ApplyUsage(ctx, []store.MeteredEvent{a, b}, []store.RejectedRecord{{Reason: "invalid", Topic: "usage-events", Partition: 2, Offset: 7, Record: []byte("{")}})
	if err != nil || n != 0 {
		t.Fatalf("redelivery: new=%d err=%v, want 0 new", n, err)
	}

	var requests, hits, prompt, cached, completion int64
	var cost, saved string
	err = st.Pool().QueryRow(ctx, `SELECT request_count, cache_hit_count, prompt_tokens, cached_prompt_tokens, completion_tokens,
		cost_usd::text, cost_saved_usd::text FROM usage_daily WHERE api_key_id = $1`, k.ID).
		Scan(&requests, &hits, &prompt, &cached, &completion, &cost, &saved)
	if err != nil {
		t.Fatal(err)
	}
	// 400 × 0.07 + 600 × 0.28 + 500 × 1.1 = 746 per million tokens
	if requests != 2 || hits != 1 || prompt != 1000 || cached != 400 || completion != 500 || cost != "0.00074600" || saved != "0.00073000" {
		t.Fatalf("usage_daily = requests %d hits %d prompt %d cached %d completion %d cost %s saved %s",
			requests, hits, prompt, cached, completion, cost, saved)
	}

	var attempts int64
	var upstreamCost string
	if err := st.Pool().QueryRow(ctx, `SELECT sum(attempts), sum(est_cost_usd)::text FROM upstream_usage_daily`).Scan(&attempts, &upstreamCost); err != nil {
		t.Fatal(err)
	}
	// the failed attempt's prompt (1000 × 0.28 = 280) plus the successful one (746)
	if attempts != 2 || upstreamCost != "0.00102600" {
		t.Fatalf("upstream_usage_daily = %d attempts, cost %s", attempts, upstreamCost)
	}

	var lastUsed time.Time
	if err := st.Pool().QueryRow(ctx, `SELECT last_used_at FROM api_keys WHERE id = $1`, k.ID).Scan(&lastUsed); err != nil || !lastUsed.Equal(ts.Add(time.Minute)) {
		t.Fatalf("last_used_at = %v (%v), want %v", lastUsed, err, ts.Add(time.Minute))
	}
	var rejected int
	if err := st.Pool().QueryRow(ctx, `SELECT count(*) FROM metering_rejected`).Scan(&rejected); err != nil || rejected != 1 {
		t.Fatalf("metering_rejected = %d (%v), want 1", rejected, err)
	}
}

// A price change within a day yields a second usage_daily row instead of repricing the first (§16.13).
func TestApplyUsageKeepsPriceSnapshots(t *testing.T) {
	st := env.NewStore(t)
	ctx := context.Background()
	tenant, _ := st.CreateTenant(ctx, actor, "acme")
	k := newKey(t, st, tenant.ID, "p")
	if err := st.EnsureDedupPartitions(ctx, meterDay, meterDay); err != nil {
		t.Fatal(err)
	}
	a := meteredEvent("33333333-3333-4333-8333-333333333333", tenant.ID, k.ID, meterDay.Add(time.Hour))
	b := meteredEvent("44444444-4444-4444-8444-444444444444", tenant.ID, k.ID, meterDay.Add(2*time.Hour))
	b.Price.Output = 2.2
	if _, err := st.ApplyUsage(ctx, []store.MeteredEvent{a, b}, nil); err != nil {
		t.Fatal(err)
	}
	var rows int
	if err := st.Pool().QueryRow(ctx, `SELECT count(*) FROM usage_daily WHERE api_key_id = $1`, k.ID).Scan(&rows); err != nil || rows != 2 {
		t.Fatalf("usage_daily rows = %d (%v), want 2 (one per price snapshot)", rows, err)
	}
}

func TestDedupPartitionMaintenance(t *testing.T) {
	st := env.NewStore(t)
	ctx := context.Background()
	if err := st.EnsureDedupPartitions(ctx, meterDay.AddDate(0, 0, -9), meterDay.AddDate(0, 0, 3)); err != nil {
		t.Fatal(err)
	}
	if err := st.EnsureDedupPartitions(ctx, meterDay, meterDay); err != nil {
		t.Fatalf("creating an existing partition again must be a no-op: %v", err)
	}
	dropped, err := st.DropDedupPartitionsBefore(ctx, meterDay.AddDate(0, 0, -6))
	if err != nil || len(dropped) != 3 {
		t.Fatalf("dropped %v (%v), want the 3 days before the 7-day window", dropped, err)
	}
	var left int
	if err := st.Pool().QueryRow(ctx, `SELECT count(*) FROM pg_inherits WHERE inhparent = 'processed_events'::regclass`).Scan(&left); err != nil || left != 10 {
		t.Fatalf("partitions left = %d (%v), want 7 kept + 3 ahead", left, err)
	}
}
