-- Phase 6：租户级的语义缓存开关（别名配置为 opt_in 时生效，DESIGN.md §16.9）。

-- +goose Up
ALTER TABLE tenants ADD COLUMN semantic_cache BOOLEAN NOT NULL DEFAULT false;

-- +goose Down
ALTER TABLE tenants DROP COLUMN semantic_cache;
