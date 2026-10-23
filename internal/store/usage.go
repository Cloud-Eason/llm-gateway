package store

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

// UsageRow is one row of usage_daily, the user-side ledger written by the metering consumer (DESIGN.md §17.5).
// NUMERIC columns are returned as strings to avoid float precision loss.
type UsageRow struct {
	Day                 time.Time `json:"day"`
	TenantID            string    `json:"tenant_id"`
	APIKeyID            string    `json:"api_key_id"`
	Model               string    `json:"model"`
	Provider            string    `json:"provider"` // "" when every attempt failed
	UpstreamModel       string    `json:"upstream_model"`
	PriceInputCacheHit  string    `json:"price_input_cache_hit"` // the price snapshot of these requests, USD per million tokens
	PriceInputCacheMiss string    `json:"price_input_cache_miss"`
	PriceOutput         string    `json:"price_output"`
	RequestCount        int64     `json:"request_count"`
	ErrorCount          int64     `json:"error_count"`
	CacheHitCount       int64     `json:"cache_hit_count"`
	FallbackCount       int64     `json:"fallback_count"`
	EstimatedUsageCount int64     `json:"estimated_usage_count"` // requests billed on the settlement estimate (no usage from upstream)
	PromptTokens        int64     `json:"prompt_tokens"`
	CachedPromptTokens  int64     `json:"cached_prompt_tokens"`
	CompletionTokens    int64     `json:"completion_tokens"`
	CostUSD             string    `json:"cost_usd"`
	CostSavedUSD        string    `json:"cost_saved_usd"`
}

// UsageFilter's date range is the closed interval [From, To].
type UsageFilter struct {
	TenantID string
	KeyID    string
	From     time.Time
	To       time.Time
}

func (s *Store) ListUsage(ctx context.Context, f UsageFilter) ([]UsageRow, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT day, tenant_id, api_key_id, model, provider, upstream_model,
		       price_input_cache_hit::text, price_input_cache_miss::text, price_output::text,
		       request_count, error_count, cache_hit_count, fallback_count, estimated_usage_count,
		       prompt_tokens, cached_prompt_tokens, completion_tokens, cost_usd::text, cost_saved_usd::text
		FROM usage_daily
		WHERE day BETWEEN $1 AND $2
		  AND ($3 = '' OR tenant_id::text = $3)
		  AND ($4 = '' OR api_key_id::text = $4)
		ORDER BY day, tenant_id, api_key_id, model`,
		f.From, f.To, f.TenantID, f.KeyID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[UsageRow])
}

// UpstreamUsageRow is one row of upstream_usage_daily: every attempt per upstream key, to reconcile against upstream
// bills (DESIGN.md §17.5).
type UpstreamUsageRow struct {
	Day                 time.Time `json:"day"`
	Provider            string    `json:"provider"`
	UpstreamModel       string    `json:"upstream_model"`
	UpstreamKeyID       string    `json:"upstream_key_id"`
	Outcome             string    `json:"outcome"`
	PriceInputCacheHit  string    `json:"price_input_cache_hit"`
	PriceInputCacheMiss string    `json:"price_input_cache_miss"`
	PriceOutput         string    `json:"price_output"`
	Attempts            int64     `json:"attempts"`
	PromptTokens        int64     `json:"prompt_tokens"`
	CachedPromptTokens  int64     `json:"cached_prompt_tokens"`
	CompletionTokens    int64     `json:"completion_tokens"`
	EstCostUSD          string    `json:"est_cost_usd"`
}

// ListUpstreamUsage returns upstream_usage_daily for [from, to], optionally for one provider.
func (s *Store) ListUpstreamUsage(ctx context.Context, provider string, from, to time.Time) ([]UpstreamUsageRow, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT day, provider, upstream_model, upstream_key_id, outcome,
		       price_input_cache_hit::text, price_input_cache_miss::text, price_output::text,
		       attempts, prompt_tokens, cached_prompt_tokens, completion_tokens, est_cost_usd::text
		FROM upstream_usage_daily
		WHERE day BETWEEN $1 AND $2 AND ($3 = '' OR provider = $3)
		ORDER BY day, provider, upstream_model, upstream_key_id, outcome`,
		from, to, provider)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[UpstreamUsageRow])
}
