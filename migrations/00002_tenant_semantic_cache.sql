-- Phase 6: per-tenant semantic cache switch (takes effect when the alias is configured as opt_in, DESIGN.md §16.9).

-- +goose Up
ALTER TABLE tenants ADD COLUMN semantic_cache BOOLEAN NOT NULL DEFAULT false;

-- +goose Down
ALTER TABLE tenants DROP COLUMN semantic_cache;
