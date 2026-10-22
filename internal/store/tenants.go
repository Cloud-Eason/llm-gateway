package store

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	StatusActive   = "active"
	StatusDisabled = "disabled"
)

type Tenant struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Status string `json:"status"`
	// SemanticCache is the tenant-level semantic-cache switch (effective when the alias is configured as opt_in).
	SemanticCache bool      `json:"semantic_cache"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

const tenantColumns = `id, name, status, semantic_cache, created_at, updated_at`

func scanTenant(row pgx.Row) (*Tenant, error) {
	var t Tenant
	if err := row.Scan(&t.ID, &t.Name, &t.Status, &t.SemanticCache, &t.CreatedAt, &t.UpdatedAt); err != nil {
		return nil, mapErr(err)
	}
	return &t, nil
}

func (s *Store) CreateTenant(ctx context.Context, a Actor, name string) (*Tenant, error) {
	var t *Tenant
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		t, err = scanTenant(tx.QueryRow(ctx, `INSERT INTO tenants (name) VALUES ($1) RETURNING `+tenantColumns, name))
		if err != nil {
			return err
		}
		return writeAudit(ctx, tx, a, ActionTenantCreate, "tenant", t.ID, nil, t)
	})
	return t, mapErr(err)
}

func (s *Store) GetTenant(ctx context.Context, id string) (*Tenant, error) {
	return scanTenant(s.pool.QueryRow(ctx, `SELECT `+tenantColumns+` FROM tenants WHERE id = $1`, id))
}

func (s *Store) ListTenants(ctx context.Context) ([]Tenant, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+tenantColumns+` FROM tenants ORDER BY created_at`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Tenant, error) {
		t, err := scanTenant(row)
		if err != nil {
			return Tenant{}, err
		}
		return *t, nil
	})
}

// TenantUpdate is the result of UpdateTenant. KeyHashes are the hashes of all keys under the tenant,
// read in the same transaction so the caller can invalidate the auth cache (tenant status and name are in each key's authorization snapshot).
type TenantUpdate struct {
	Tenant    *Tenant
	Changed   bool
	KeyHashes [][]byte
}

// UpdateTenant runs in one transaction: lock the tenant row → apply changes → write the audit log. No audit entry is written when nothing changed.
func (s *Store) UpdateTenant(ctx context.Context, a Actor, id string, mutate func(*Tenant) error) (*TenantUpdate, error) {
	var res TenantUpdate
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		before, err := scanTenant(tx.QueryRow(ctx, `SELECT `+tenantColumns+` FROM tenants WHERE id = $1 FOR UPDATE`, id))
		if err != nil {
			return err
		}
		after := *before
		if err := mutate(&after); err != nil {
			return err
		}
		if after.Name == before.Name && after.Status == before.Status && after.SemanticCache == before.SemanticCache {
			res.Tenant = before
			return nil
		}
		res.Tenant, err = scanTenant(tx.QueryRow(ctx, `
			UPDATE tenants SET name = $2, status = $3, semantic_cache = $4, updated_at = now() WHERE id = $1
			RETURNING `+tenantColumns, id, after.Name, after.Status, after.SemanticCache))
		if err != nil {
			return err
		}
		res.Changed = true
		if err := writeAudit(ctx, tx, a, ActionTenantUpdate, "tenant", id, before, res.Tenant); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT key_hash FROM api_keys WHERE tenant_id = $1`, id)
		if err != nil {
			return err
		}
		res.KeyHashes, err = pgx.CollectRows(rows, pgx.RowTo[[]byte])
		return err
	})
	if err != nil {
		return nil, mapErr(err)
	}
	return &res, nil
}
