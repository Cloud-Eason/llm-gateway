-- Phase 2：租户、API Key、配额、用量汇总、审计日志。设计说明见 docs/DESIGN.md §4、§10。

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
    key_hash        BYTEA NOT NULL UNIQUE CHECK (length(key_hash) = 32),  -- SHA-256(明文)
    key_prefix      TEXT NOT NULL,                                         -- 'sk-gw-' + 随机部分前 8 位
    allowed_models  TEXT[] NOT NULL DEFAULT '{}',                          -- '{*}' = 全部（含将来新增的别名）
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
    daily_token_limit    BIGINT CHECK (daily_token_limit > 0),     -- NULL = 不限
    monthly_token_limit  BIGINT CHECK (monthly_token_limit > 0),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 由 Phase 7 的 metering consumer 写入；Phase 2 的 Admin API 只读。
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
    actor           TEXT NOT NULL,                    -- X-Admin-Actor，调用方自报，未经验证
    actor_verified  BOOLEAN NOT NULL DEFAULT false,   -- 预留：升级为每人独立 token 后为 true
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

-- 审计表只允许追加。触发器防的是误操作（包括 owner 角色），不防有权限禁用触发器的 DBA，
-- 真正防篡改需要角色拆分 + 外部只追加存储，见 DESIGN.md §10.5。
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

-- TRUNCATE 不会触发行级触发器，必须单独用语句级触发器拦截。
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
