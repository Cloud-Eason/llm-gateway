package store

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

// UsageRow is one row of usage_daily (written by the metering consumer in Phase 7).
type UsageRow struct {
	Day              time.Time `json:"day"`
	TenantID         string    `json:"tenant_id"`
	APIKeyID         string    `json:"api_key_id"`
	Model            string    `json:"model"`
	Provider         string    `json:"provider"`
	UpstreamModel    string    `json:"upstream_model"`
	RequestCount     int64     `json:"request_count"`
	ErrorCount       int64     `json:"error_count"`
	CacheHitCount    int64     `json:"cache_hit_count"`
	FallbackCount    int64     `json:"fallback_count"`
	PromptTokens     int64     `json:"prompt_tokens"`
	CompletionTokens int64     `json:"completion_tokens"`
	CostUSD          string    `json:"cost_usd"` // NUMERIC is returned as a string to avoid float precision loss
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
		SELECT day, tenant_id, api_key_id, model, provider, upstream_model, request_count, error_count,
		       cache_hit_count, fallback_count, prompt_tokens, completion_tokens, cost_usd::text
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
