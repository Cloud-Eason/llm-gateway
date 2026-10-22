-- Phase 2: tenants, API keys, quotas, usage rollups, audit log. See docs/DESIGN.md §4, §10 for the design.

-- +goose Up
CREATE TABLE tenants (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name        TEXT NOT NULL UNIQUE,
    status      TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'disabled')),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE api_keys (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL REFERENCES tenants (id),
    name            TEXT NOT NULL,
    key_hash        BYTEA NOT NULL UNIQUE CHECK (length(key_hash) = 32),  -- SHA-256(plaintext)
    key_prefix      TEXT NOT NULL,                                         -- 'sk-gw-' + first 8 chars of the random part
    allowed_models  TEXT[] NOT NULL DEFAULT '{}',                          -- '{*}' = all (including aliases added later)
    rpm_limit       INT NOT NULL CHECK (rpm_limit > 0),
    tpm_limit       INT NOT NULL CHECK (tpm_limit > 0),
    status          TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'disabled')),
    expires_at      TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX api_keys_tenant_id_idx ON api_keys (tenant_id);

CREATE TABLE quotas (
    api_key_id           UUID PRIMARY KEY REFERENCES api_keys (id),
    daily_token_limit    BIGINT CHECK (daily_token_limit > 0),     -- NULL = unlimited
    monthly_token_limit  BIGINT CHECK (monthly_token_limit > 0),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Written by the Phase 7 metering consumer; read-only for the Phase 2 Admin API.
CREATE TABLE usage_daily (
    day                DATE NOT NULL,
    tenant_id          UUID NOT NULL,
    api_key_id         UUID NOT NULL,
    model              TEXT NOT NULL,
    provider           TEXT NOT NULL,
    upstream_model     TEXT NOT NULL,
    request_count      BIGINT NOT NULL DEFAULT 0,
    error_count        BIGINT NOT NULL DEFAULT 0,
    cache_hit_count    BIGINT NOT NULL DEFAULT 0,
    fallback_count     BIGINT NOT NULL DEFAULT 0,
    prompt_tokens      BIGINT NOT NULL DEFAULT 0,
    completion_tokens  BIGINT NOT NULL DEFAULT 0,
    cost_usd           NUMERIC(18, 8) NOT NULL DEFAULT 0,
    PRIMARY KEY (day, api_key_id, model, provider, upstream_model)
);
CREATE INDEX usage_daily_tenant_day_idx ON usage_daily (tenant_id, day);

CREATE TABLE audit_log (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    actor           TEXT NOT NULL,                    -- X-Admin-Actor, self-reported by the caller, unverified
    actor_verified  BOOLEAN NOT NULL DEFAULT false,   -- reserved: true once upgraded to per-person tokens
    action          TEXT NOT NULL,
    target_type     TEXT NOT NULL,
    target_id       TEXT NOT NULL,
    before          JSONB,
    after           JSONB,
    request_id      TEXT NOT NULL,
    remote_addr     TEXT
);
CREATE INDEX audit_log_target_idx ON audit_log (target_id, id DESC);
CREATE INDEX audit_log_actor_idx ON audit_log (actor, id DESC);

-- The audit table is append-only. The triggers guard against mistakes (including by the owner role), not against a DBA allowed to disable triggers;
-- real tamper resistance needs role separation + external append-only storage, see DESIGN.md §10.5.
-- +goose StatementBegin
CREATE FUNCTION audit_log_reject_change() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'audit_log is append-only: % is not allowed', TG_OP
        USING ERRCODE = 'insufficient_privilege';
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER audit_log_no_update_delete
    BEFORE UPDATE OR DELETE ON audit_log
    FOR EACH ROW EXECUTE FUNCTION audit_log_reject_change();

-- TRUNCATE does not fire row-level triggers, so it must be blocked separately with a statement-level trigger.
CREATE TRIGGER audit_log_no_truncate
    BEFORE TRUNCATE ON audit_log
    FOR EACH STATEMENT EXECUTE FUNCTION audit_log_reject_change();

-- +goose Down
DROP TABLE audit_log;
DROP FUNCTION audit_log_reject_change();
DROP TABLE usage_daily;
DROP TABLE quotas;
DROP TABLE api_keys;
DROP TABLE tenants;
