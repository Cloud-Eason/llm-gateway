-- Phase 7a: usage metering (DESIGN.md §17.5). usage_daily has been empty until now, so its key can change in place.

-- +goose Up
-- The price snapshot joins the key: a price change within a day yields a second row, and past costs are never recomputed (§16.13).
ALTER TABLE usage_daily
    ADD COLUMN price_input_cache_hit  NUMERIC(18, 8) NOT NULL DEFAULT 0,
    ADD COLUMN price_input_cache_miss NUMERIC(18, 8) NOT NULL DEFAULT 0,
    ADD COLUMN price_output           NUMERIC(18, 8) NOT NULL DEFAULT 0,
    ADD COLUMN cached_prompt_tokens   BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN cost_saved_usd         NUMERIC(18, 8) NOT NULL DEFAULT 0,
    ADD COLUMN estimated_usage_count  BIGINT NOT NULL DEFAULT 0;
ALTER TABLE usage_daily DROP CONSTRAINT usage_daily_pkey;
ALTER TABLE usage_daily ADD PRIMARY KEY
    (day, api_key_id, model, provider, upstream_model, price_input_cache_hit, price_input_cache_miss, price_output);

-- The upstream-side ledger: every attempt, per upstream key, to reconcile against upstream bills (§17.5).
CREATE TABLE upstream_usage_daily (
    day                    DATE NOT NULL,
    provider               TEXT NOT NULL,
    upstream_model         TEXT NOT NULL,
    upstream_key_id        TEXT NOT NULL,   -- the gateway's id of the upstream key, never the secret
    outcome                TEXT NOT NULL,
    price_input_cache_hit  NUMERIC(18, 8) NOT NULL,
    price_input_cache_miss NUMERIC(18, 8) NOT NULL,
    price_output           NUMERIC(18, 8) NOT NULL,
    attempts               BIGINT NOT NULL DEFAULT 0,
    prompt_tokens          BIGINT NOT NULL DEFAULT 0,
    cached_prompt_tokens   BIGINT NOT NULL DEFAULT 0,
    completion_tokens      BIGINT NOT NULL DEFAULT 0,
    est_cost_usd           NUMERIC(18, 8) NOT NULL DEFAULT 0,
    PRIMARY KEY (day, provider, upstream_model, upstream_key_id, outcome, price_input_cache_hit, price_input_cache_miss, price_output)
);

-- Consumer-side deduplication by the gateway's event_id, partitioned by the event's own UTC day and kept 7 days (§17.6).
-- Partitions are created and dropped by cmd/metering.
CREATE TABLE processed_events (
    day       DATE NOT NULL,
    event_id  UUID NOT NULL,
    PRIMARY KEY (day, event_id)
) PARTITION BY RANGE (day);

-- Records the consumer could not count: undecodable, invalid, or outside the dedup window (§17.4).
CREATE TABLE metering_rejected (
    id           BIGSERIAL PRIMARY KEY,
    rejected_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    reason       TEXT NOT NULL,
    topic        TEXT NOT NULL,
    kafka_partition INT NOT NULL,
    kafka_offset BIGINT NOT NULL,
    record       BYTEA NOT NULL,
    UNIQUE (topic, kafka_partition, kafka_offset)
);

-- Derived from metering data rather than written per request (§10.1).
ALTER TABLE api_keys ADD COLUMN last_used_at TIMESTAMPTZ;

-- +goose Down
ALTER TABLE api_keys DROP COLUMN last_used_at;
DROP TABLE metering_rejected;
DROP TABLE processed_events;
DROP TABLE upstream_usage_daily;
ALTER TABLE usage_daily DROP CONSTRAINT usage_daily_pkey;
ALTER TABLE usage_daily ADD PRIMARY KEY (day, api_key_id, model, provider, upstream_model);
ALTER TABLE usage_daily
    DROP COLUMN price_input_cache_hit,
    DROP COLUMN price_input_cache_miss,
    DROP COLUMN price_output,
    DROP COLUMN cached_prompt_tokens,
    DROP COLUMN cost_saved_usd,
    DROP COLUMN estimated_usage_count;
