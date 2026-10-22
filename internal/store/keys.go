package store

import (
	"context"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

// Key 是一个 API Key 及其配额。明文从不入库；Hash 不序列化到 JSON（审计记录和 Admin 响应里都不出现）。
type Key struct {
	ID                string     `json:"id"`
	TenantID          string     `json:"tenant_id"`
	Name              string     `json:"name"`
	KeyPrefix         string     `json:"key_prefix"`
	AllowedModels     []string   `json:"allowed_models"`
	RPMLimit          int        `json:"rpm_limit"`
	TPMLimit          int        `json:"tpm_limit"`
	Status            string     `json:"status"`
	ExpiresAt         *time.Time `json:"expires_at"`
	DailyTokenLimit   *int64     `json:"daily_token_limit"`
	MonthlyTokenLimit *int64     `json:"monthly_token_limit"`
	CreatedAt         time.Time  `json:"created_at"`
	UpdatedAt         time.Time  `json:"updated_at"`
	Hash              []byte     `json:"-"`
}

// sameSettings 比较所有可修改的字段，用于跳过无变化的更新（不写审计、不失效缓存）。
func (k *Key) sameSettings(o *Key) bool {
	return k.Name == o.Name && slices.Equal(k.AllowedModels, o.AllowedModels) &&
		k.RPMLimit == o.RPMLimit && k.TPMLimit == o.TPMLimit && k.Status == o.Status &&
		equalPtr(k.ExpiresAt, o.ExpiresAt, func(a, b time.Time) bool { return a.Equal(b) }) &&
		equalPtr(k.DailyTokenLimit, o.DailyTokenLimit, func(a, b int64) bool { return a == b }) &&
		equalPtr(k.MonthlyTokenLimit, o.MonthlyTokenLimit, func(a, b int64) bool { return a == b })
}

func equalPtr[T any](a, b *T, eq func(T, T) bool) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return eq(*a, *b)
}

// KeyAuth 是认证需要的全部信息：key 本身加所属租户的状态。
type KeyAuth struct {
	Key
	TenantName          string
	TenantStatus        string
	TenantSemanticCache bool
}

const keySelect = `
	SELECT k.id, k.tenant_id, k.name, k.key_prefix, k.allowed_models, k.rpm_limit, k.tpm_limit, k.status,
	       k.expires_at, q.daily_token_limit, q.monthly_token_limit, k.created_at, k.updated_at, k.key_hash
	FROM api_keys k LEFT JOIN quotas q ON q.api_key_id = k.id`

func scanKey(row pgx.Row, extra ...any) (*Key, error) {
	var k Key
	dest := append([]any{&k.ID, &k.TenantID, &k.Name, &k.KeyPrefix, &k.AllowedModels, &k.RPMLimit, &k.TPMLimit, &k.Status,
		&k.ExpiresAt, &k.DailyTokenLimit, &k.MonthlyTokenLimit, &k.CreatedAt, &k.UpdatedAt, &k.Hash}, extra...)
	if err := row.Scan(dest...); err != nil {
		return nil, mapErr(err)
	}
	if k.AllowedModels == nil {
		k.AllowedModels = []string{}
	}
	return &k, nil
}

// NewKey 是创建 key 的参数。Hash 和 Prefix 由 auth 包生成。
type NewKey struct {
	TenantID          string
	Name              string
	Hash              []byte
	Prefix            string
	AllowedModels     []string
	RPMLimit          int
	TPMLimit          int
	ExpiresAt         *time.Time
	DailyTokenLimit   *int64
	MonthlyTokenLimit *int64
}

func (s *Store) CreateKey(ctx context.Context, a Actor, nk NewKey) (*Key, error) {
	var k *Key
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var id string
		err := tx.QueryRow(ctx, `
			INSERT INTO api_keys (tenant_id, name, key_hash, key_prefix, allowed_models, rpm_limit, tpm_limit, expires_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING id`,
			nk.TenantID, nk.Name, nk.Hash, nk.Prefix, nk.AllowedModels, nk.RPMLimit, nk.TPMLimit, nk.ExpiresAt).Scan(&id)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO quotas (api_key_id, daily_token_limit, monthly_token_limit) VALUES ($1, $2, $3)`,
			id, nk.DailyTokenLimit, nk.MonthlyTokenLimit); err != nil {
			return err
		}
		if k, err = scanKey(tx.QueryRow(ctx, keySelect+` WHERE k.id = $1`, id)); err != nil {
			return err
		}
		return writeAudit(ctx, tx, a, ActionKeyCreate, "api_key", id, nil, k)
	})
	if err != nil {
		return nil, mapErr(err)
	}
	return k, nil
}

func (s *Store) GetKey(ctx context.Context, id string) (*Key, error) {
	return scanKey(s.pool.QueryRow(ctx, keySelect+` WHERE k.id = $1`, id))
}

// ListKeys 列出 key；tenantID 为空时列出全部。
func (s *Store) ListKeys(ctx context.Context, tenantID string) ([]Key, error) {
	rows, err := s.pool.Query(ctx, keySelect+` WHERE ($1 = '' OR k.tenant_id::text = $1) ORDER BY k.created_at`, tenantID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Key, error) {
		k, err := scanKey(row)
		if err != nil {
			return Key{}, err
		}
		return *k, nil
	})
}

// KeyUpdate 是 UpdateKey 的结果。Changed 为 false 时没有写入任何东西，调用方也不需要失效缓存。
type KeyUpdate struct {
	Key     *Key
	Changed bool
}

// UpdateKey 在一个事务里：锁定 key 行 → 由 mutate 修改副本 → 写回 api_keys 与 quotas → 写审计。
// action 区分普通修改和配额修改，便于按 action 查询审计。
func (s *Store) UpdateKey(ctx context.Context, a Actor, action, id string, mutate func(*Key) error) (*KeyUpdate, error) {
	var res KeyUpdate
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// LEFT JOIN 的可空一侧不能加行锁，只锁 api_keys；quotas 只经由这里修改，锁住 key 行即可串行化。
		before, err := scanKey(tx.QueryRow(ctx, keySelect+` WHERE k.id = $1 FOR UPDATE OF k`, id))
		if err != nil {
			return err
		}
		after := *before
		after.AllowedModels = slices.Clone(before.AllowedModels)
		if err := mutate(&after); err != nil {
			return err
		}
		if after.sameSettings(before) {
			res.Key = before
			return nil
		}
		if _, err := tx.Exec(ctx, `
			UPDATE api_keys SET name = $2, allowed_models = $3, rpm_limit = $4, tpm_limit = $5, status = $6,
			       expires_at = $7, updated_at = now()
			WHERE id = $1`,
			id, after.Name, after.AllowedModels, after.RPMLimit, after.TPMLimit, after.Status, after.ExpiresAt); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO quotas (api_key_id, daily_token_limit, monthly_token_limit) VALUES ($1, $2, $3)
			ON CONFLICT (api_key_id) DO UPDATE
			SET daily_token_limit = EXCLUDED.daily_token_limit, monthly_token_limit = EXCLUDED.monthly_token_limit, updated_at = now()`,
			id, after.DailyTokenLimit, after.MonthlyTokenLimit); err != nil {
			return err
		}
		if res.Key, err = scanKey(tx.QueryRow(ctx, keySelect+` WHERE k.id = $1`, id)); err != nil {
			return err
		}
		res.Changed = true
		return writeAudit(ctx, tx, a, action, "api_key", id, before, res.Key)
	})
	if err != nil {
		return nil, mapErr(err)
	}
	return &res, nil
}

// LookupKeyByHash 是认证的回源查询：一次查询拿到 key、配额和租户状态。
func (s *Store) LookupKeyByHash(ctx context.Context, hash []byte) (*KeyAuth, error) {
	var ka KeyAuth
	k, err := scanKey(s.pool.QueryRow(ctx, `
		SELECT k.id, k.tenant_id, k.name, k.key_prefix, k.allowed_models, k.rpm_limit, k.tpm_limit, k.status,
		       k.expires_at, q.daily_token_limit, q.monthly_token_limit, k.created_at, k.updated_at, k.key_hash,
		       t.name, t.status, t.semantic_cache
		FROM api_keys k
		JOIN tenants t ON t.id = k.tenant_id
		LEFT JOIN quotas q ON q.api_key_id = k.id
		WHERE k.key_hash = $1`, hash), &ka.TenantName, &ka.TenantStatus, &ka.TenantSemanticCache)
	if err != nil {
		return nil, err
	}
	ka.Key = *k
	return &ka, nil
}
