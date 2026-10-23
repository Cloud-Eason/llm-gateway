package store

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// MeteredEvent is what the ledger needs from one usage event (DESIGN.md §17.5).
type MeteredEvent struct {
	EventID       string
	Day           time.Time // the event's UTC date
	TS            time.Time
	TenantID      string
	APIKeyID      string
	Model         string
	Provider      string // "" when every attempt failed
	UpstreamModel string
	Failed        bool // the request ended with an error status
	CacheHit      bool // exact, semantic or coalesced: no upstream tokens
	Fallback      bool
	Usage         MeteredUsage
	Estimated     bool // usage is the settlement estimate, not the upstream's
	Price         Price
	CostSavedUSD  float64
	Attempts      []MeteredAttempt
}

type MeteredUsage struct{ Prompt, CachedPrompt, Completion int64 }

// Price is a snapshot in USD per million tokens. It is stored as NUMERIC and is part of the ledger keys (§16.13).
type Price struct{ InputCacheHit, InputCacheMiss, Output float64 }

type MeteredAttempt struct {
	Provider, UpstreamModel, KeyID, Outcome string
	Usage                                   MeteredUsage
	Price                                   Price
}

// RejectedRecord is a Kafka record the consumer could not count (§17.4).
type RejectedRecord struct {
	Reason    string
	Topic     string
	Partition int32
	Offset    int64
	Record    []byte
}

// ApplyUsage counts a batch of events exactly once, in one transaction (DESIGN.md §17.4): it records the event ids in
// processed_events, keeps only the ids that were not there yet, adds those events to usage_daily and upstream_usage_daily,
// moves api_keys.last_used_at forward, and stores rejected records. The caller commits Kafka offsets only after this
// returns nil, so a batch delivered again finds its ids already recorded and adds nothing. It returns how many events were new.
func (s *Store) ApplyUsage(ctx context.Context, events []MeteredEvent, rejected []RejectedRecord) (int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	fresh, err := insertNewEvents(ctx, tx, events)
	if err != nil {
		return 0, err
	}
	b := &pgx.Batch{}
	queueUsage(b, fresh)
	queueUpstream(b, fresh)
	queueLastUsed(b, fresh)
	for _, r := range rejected {
		b.Queue(`INSERT INTO metering_rejected (reason, topic, kafka_partition, kafka_offset, record)
			VALUES ($1, $2, $3, $4, $5) ON CONFLICT (topic, kafka_partition, kafka_offset) DO NOTHING`,
			r.Reason, r.Topic, r.Partition, r.Offset, r.Record)
	}
	if b.Len() > 0 {
		if err := tx.SendBatch(ctx, b).Close(); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return len(fresh), nil
}

// insertNewEvents returns the events whose ids were not in processed_events. Ids repeated within the batch count once.
func insertNewEvents(ctx context.Context, tx pgx.Tx, events []MeteredEvent) ([]MeteredEvent, error) {
	if len(events) == 0 {
		return nil, nil
	}
	days := make([]time.Time, len(events))
	ids := make([]string, len(events))
	for i, e := range events {
		days[i], ids[i] = e.Day, e.EventID
	}
	rows, err := tx.Query(ctx, `
		INSERT INTO processed_events (day, event_id)
		SELECT * FROM unnest($1::date[], $2::uuid[])
		ON CONFLICT DO NOTHING
		RETURNING event_id::text`, days, ids)
	if err != nil {
		return nil, err
	}
	inserted, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	isNew := make(map[string]bool, len(inserted))
	for _, id := range inserted {
		isNew[id] = true
	}
	var fresh []MeteredEvent
	for _, e := range events {
		if isNew[strings.ToLower(e.EventID)] {
			fresh = append(fresh, e)
			delete(isNew, strings.ToLower(e.EventID)) // a second copy within the batch is a duplicate too
		}
	}
	return fresh, nil
}

// num formats a float for a NUMERIC parameter without binary rounding noise (0.28, not 0.28000000000000003).
func num(f float64) string { return strconv.FormatFloat(f, 'f', -1, 64) }

// costSQL prices token sums with a price snapshot, in NUMERIC: exact, and equal to the gateway's float up to rounding.
const costSQL = `(%[1]s::bigint::numeric * %[4]s::numeric + (%[2]s::bigint - %[1]s::bigint)::numeric * %[5]s::numeric + %[3]s::bigint::numeric * %[6]s::numeric) / 1000000`

type usageKey struct {
	day                              time.Time
	keyID, model, provider, upstream string
	price                            Price
}

type usageSum struct {
	tenantID                                     string
	requests, errors, hits, fallbacks, estimated int64
	prompt, cached, completion                   int64
	saved                                        float64
}

func queueUsage(b *pgx.Batch, events []MeteredEvent) {
	sums := map[usageKey]*usageSum{}
	var order []usageKey
	for _, e := range events {
		k := usageKey{e.Day, e.APIKeyID, e.Model, e.Provider, e.UpstreamModel, e.Price}
		s := sums[k]
		if s == nil {
			s = &usageSum{tenantID: e.TenantID}
			sums[k] = s
			order = append(order, k)
		}
		s.requests++
		s.errors += b2i(e.Failed)
		s.hits += b2i(e.CacheHit)
		s.fallbacks += b2i(e.Fallback)
		s.estimated += b2i(e.Estimated)
		s.prompt += e.Usage.Prompt
		s.cached += e.Usage.CachedPrompt
		s.completion += e.Usage.Completion
		s.saved += e.CostSavedUSD
	}
	cost := fmt.Sprintf(costSQL, "$16", "$14", "$15", "$7", "$8", "$9")
	sql := `
		INSERT INTO usage_daily (day, tenant_id, api_key_id, model, provider, upstream_model,
			price_input_cache_hit, price_input_cache_miss, price_output,
			request_count, error_count, cache_hit_count, fallback_count, prompt_tokens, completion_tokens,
			cached_prompt_tokens, estimated_usage_count, cost_saved_usd, cost_usd)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, ` + cost + `)
		ON CONFLICT (day, api_key_id, model, provider, upstream_model, price_input_cache_hit, price_input_cache_miss, price_output)
		DO UPDATE SET
			request_count         = usage_daily.request_count + EXCLUDED.request_count,
			error_count           = usage_daily.error_count + EXCLUDED.error_count,
			cache_hit_count       = usage_daily.cache_hit_count + EXCLUDED.cache_hit_count,
			fallback_count        = usage_daily.fallback_count + EXCLUDED.fallback_count,
			prompt_tokens         = usage_daily.prompt_tokens + EXCLUDED.prompt_tokens,
			completion_tokens     = usage_daily.completion_tokens + EXCLUDED.completion_tokens,
			cached_prompt_tokens  = usage_daily.cached_prompt_tokens + EXCLUDED.cached_prompt_tokens,
			estimated_usage_count = usage_daily.estimated_usage_count + EXCLUDED.estimated_usage_count,
			cost_saved_usd        = usage_daily.cost_saved_usd + EXCLUDED.cost_saved_usd,
			cost_usd              = usage_daily.cost_usd + EXCLUDED.cost_usd`
	for _, k := range order {
		s := sums[k]
		b.Queue(sql, k.day, s.tenantID, k.keyID, k.model, k.provider, k.upstream,
			num(k.price.InputCacheHit), num(k.price.InputCacheMiss), num(k.price.Output),
			s.requests, s.errors, s.hits, s.fallbacks, s.prompt, s.completion, s.cached, s.estimated, num(s.saved))
	}
}

type upstreamKey struct {
	day                                time.Time
	provider, upstream, keyID, outcome string
	price                              Price
}

func queueUpstream(b *pgx.Batch, events []MeteredEvent) {
	sums := map[upstreamKey]*MeteredUsage{}
	counts := map[upstreamKey]int64{}
	var order []upstreamKey
	for _, e := range events {
		for _, a := range e.Attempts {
			k := upstreamKey{e.Day, a.Provider, a.UpstreamModel, a.KeyID, a.Outcome, a.Price}
			s := sums[k]
			if s == nil {
				s = &MeteredUsage{}
				sums[k] = s
				order = append(order, k)
			}
			counts[k]++
			s.Prompt += a.Usage.Prompt
			s.CachedPrompt += a.Usage.CachedPrompt
			s.Completion += a.Usage.Completion
		}
	}
	cost := fmt.Sprintf(costSQL, "$11", "$10", "$12", "$6", "$7", "$8")
	sql := `
		INSERT INTO upstream_usage_daily (day, provider, upstream_model, upstream_key_id, outcome,
			price_input_cache_hit, price_input_cache_miss, price_output,
			attempts, prompt_tokens, cached_prompt_tokens, completion_tokens, est_cost_usd)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, ` + cost + `)
		ON CONFLICT (day, provider, upstream_model, upstream_key_id, outcome, price_input_cache_hit, price_input_cache_miss, price_output)
		DO UPDATE SET
			attempts             = upstream_usage_daily.attempts + EXCLUDED.attempts,
			prompt_tokens        = upstream_usage_daily.prompt_tokens + EXCLUDED.prompt_tokens,
			cached_prompt_tokens = upstream_usage_daily.cached_prompt_tokens + EXCLUDED.cached_prompt_tokens,
			completion_tokens    = upstream_usage_daily.completion_tokens + EXCLUDED.completion_tokens,
			est_cost_usd         = upstream_usage_daily.est_cost_usd + EXCLUDED.est_cost_usd`
	for _, k := range order {
		s := sums[k]
		b.Queue(sql, k.day, k.provider, k.upstream, k.keyID, k.outcome,
			num(k.price.InputCacheHit), num(k.price.InputCacheMiss), num(k.price.Output),
			counts[k], s.Prompt, s.CachedPrompt, s.Completion)
	}
}

// queueLastUsed moves api_keys.last_used_at forward to each key's latest event (§17.4 step 5); a max, so order does not matter.
func queueLastUsed(b *pgx.Batch, events []MeteredEvent) {
	latest := map[string]time.Time{}
	for _, e := range events {
		if e.TS.After(latest[e.APIKeyID]) {
			latest[e.APIKeyID] = e.TS
		}
	}
	if len(latest) == 0 {
		return
	}
	ids := make([]string, 0, len(latest))
	ts := make([]time.Time, 0, len(latest))
	for id, t := range latest {
		ids, ts = append(ids, id), append(ts, t)
	}
	b.Queue(`
		UPDATE api_keys k SET last_used_at = GREATEST(k.last_used_at, v.ts)
		FROM unnest($1::uuid[], $2::timestamptz[]) AS v(id, ts)
		WHERE k.id = v.id`, ids, ts)
}

func b2i(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// EnsureDedupPartitions creates the daily partitions of processed_events for every day in [from, to] (§17.6).
func (s *Store) EnsureDedupPartitions(ctx context.Context, from, to time.Time) error {
	for d := from.UTC().Truncate(24 * time.Hour); !d.After(to); d = d.AddDate(0, 0, 1) {
		_, err := s.pool.Exec(ctx, fmt.Sprintf(
			`CREATE TABLE IF NOT EXISTS %s PARTITION OF processed_events FOR VALUES FROM ('%s') TO ('%s')`,
			partitionName(d), d.Format(time.DateOnly), d.AddDate(0, 0, 1).Format(time.DateOnly)))
		if err != nil {
			return fmt.Errorf("create dedup partition for %s: %w", d.Format(time.DateOnly), err)
		}
	}
	return nil
}

// DropDedupPartitionsBefore drops the partitions of days before day. Dropping is a metadata operation, unlike DELETE.
func (s *Store) DropDedupPartitionsBefore(ctx context.Context, day time.Time) ([]string, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
		WHERE i.inhparent = 'processed_events'::regclass`)
	if err != nil {
		return nil, err
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	cutoff := partitionName(day.UTC().Truncate(24 * time.Hour))
	var dropped []string
	for _, n := range names {
		if strings.HasPrefix(n, "processed_events_") && n < cutoff { // names sort by date
			if _, err := s.pool.Exec(ctx, `DROP TABLE IF EXISTS `+pgx.Identifier{n}.Sanitize()); err != nil {
				return dropped, err
			}
			dropped = append(dropped, n)
		}
	}
	return dropped, nil
}

func partitionName(day time.Time) string { return "processed_events_" + day.Format("20060102") }
