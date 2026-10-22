package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Actor describes who initiated an admin operation; written to the audit log.
// Name comes from the X-Admin-Actor request header; it is self-reported by the caller and unverified (DESIGN.md §10.6).
type Actor struct {
	Name       string
	RequestID  string
	RemoteAddr string
}

// AuditEntry is one record in audit_log.
type AuditEntry struct {
	ID            int64           `json:"id"`
	At            time.Time       `json:"at"`
	Actor         string          `json:"actor"`
	ActorVerified bool            `json:"actor_verified"`
	Action        string          `json:"action"`
	TargetType    string          `json:"target_type"`
	TargetID      string          `json:"target_id"`
	Before        json.RawMessage `json:"before"`
	After         json.RawMessage `json:"after"`
	RequestID     string          `json:"request_id"`
	RemoteAddr    string          `json:"remote_addr,omitempty"`
}

// Audit action names.
const (
	ActionTenantCreate   = "tenant.create"
	ActionTenantUpdate   = "tenant.update"
	ActionKeyCreate      = "key.create"
	ActionKeyUpdate      = "key.update"
	ActionKeyQuotaUpdate = "key.quota.update"
)

// writeAudit must be called inside the transaction of the business change: the audit entry and the change commit or roll back together.
// A nil before / after is written as NULL (create operations have no before).
func writeAudit(ctx context.Context, tx pgx.Tx, a Actor, action, targetType, targetID string, before, after any) error {
	b, err := marshalNullable(before)
	if err != nil {
		return err
	}
	af, err := marshalNullable(after)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO audit_log (actor, action, target_type, target_id, before, after, request_id, remote_addr)
		VALUES ($1, $2, $3, $4, $5, $6, $7, NULLIF($8, ''))`,
		a.Name, action, targetType, targetID, b, af, a.RequestID, a.RemoteAddr)
	if err != nil {
		return fmt.Errorf("write audit log: %w", err)
	}
	return nil
}

func marshalNullable(v any) ([]byte, error) {
	if v == nil {
		return nil, nil
	}
	return json.Marshal(v)
}

// AuditFilter holds the query conditions; empty fields mean no filter. BeforeID is a cursor: only records with id < BeforeID are returned.
type AuditFilter struct {
	Actor    string
	TargetID string
	Action   string
	BeforeID int64
	Limit    int
}

// ListAudit returns audit records in descending id order.
func (s *Store) ListAudit(ctx context.Context, f AuditFilter) ([]AuditEntry, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, at, actor, actor_verified, action, target_type, target_id, before, after, request_id, COALESCE(remote_addr, '')
		FROM audit_log
		WHERE ($1 = '' OR actor = $1)
		  AND ($2 = '' OR target_id = $2)
		  AND ($3 = '' OR action = $3)
		  AND ($4 = 0 OR id < $4)
		ORDER BY id DESC
		LIMIT $5`,
		f.Actor, f.TargetID, f.Action, f.BeforeID, f.Limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (AuditEntry, error) {
		var e AuditEntry
		err := row.Scan(&e.ID, &e.At, &e.Actor, &e.ActorVerified, &e.Action, &e.TargetType, &e.TargetID,
			&e.Before, &e.After, &e.RequestID, &e.RemoteAddr)
		return e, err
	})
}
