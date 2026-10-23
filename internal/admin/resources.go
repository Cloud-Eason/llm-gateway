package admin

import (
	"bytes"
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/auth"
	"github.com/Cloud-Eason/llm-gateway/internal/store"
)

// Nullable distinguishes three JSON cases: "field absent", "field is null" and "field has a value"; used for PATCH merge semantics.
type Nullable[T any] struct {
	Set   bool // the field is present in the request
	Valid bool // the value is not null
	V     T
}

func (n *Nullable[T]) UnmarshalJSON(b []byte) error {
	n.Set = true
	if bytes.Equal(bytes.TrimSpace(b), []byte("null")) {
		n.Valid = false
		return nil
	}
	n.Valid = true
	return json.Unmarshal(b, &n.V)
}

func (n Nullable[T]) ptr() *T {
	if !n.Valid {
		return nil
	}
	v := n.V
	return &v
}

func validName(field, s string) (string, error) {
	s = strings.TrimSpace(s)
	if s == "" || len(s) > 128 {
		return "", invalid("%s must be 1-128 characters", field)
	}
	return s, nil
}

func validStatus(s string) error {
	if s != store.StatusActive && s != store.StatusDisabled {
		return invalid("status must be %q or %q", store.StatusActive, store.StatusDisabled)
	}
	return nil
}

// validModels deduplicates and validates aliases. Aliases need not exist yet: access can be granted before a model goes live.
func validModels(models []string) ([]string, error) {
	out := make([]string, 0, len(models))
	for _, m := range models {
		m = strings.TrimSpace(m)
		if m == "" || len(m) > 128 {
			return nil, invalid("allowed_models entries must be 1-128 characters")
		}
		if !slices.Contains(out, m) {
			out = append(out, m)
		}
	}
	return out, nil
}

func validLimit(field string, v int) error {
	if v <= 0 {
		return invalid("%s must be a positive integer", field)
	}
	return nil
}

func validQuota(field string, v *int64) error {
	if v != nil && *v <= 0 {
		return invalid("%s must be positive or null (unlimited)", field)
	}
	return nil
}

// ---- tenants ----

func (h *handler) createTenant(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name string `json:"name"`
	}
	if err := decode(r, &body); err != nil {
		fail(w, r, err)
		return
	}
	name, err := validName("name", body.Name)
	if err != nil {
		fail(w, r, err)
		return
	}
	t, err := h.store.CreateTenant(r.Context(), actorFrom(r), name)
	if err != nil {
		fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"tenant": t})
}

func (h *handler) listTenants(w http.ResponseWriter, r *http.Request) {
	ts, err := h.store.ListTenants(r.Context())
	if err != nil {
		fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": ts})
}

func (h *handler) updateTenant(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name          *string `json:"name"`
		Status        *string `json:"status"`
		SemanticCache *bool   `json:"semantic_cache"`
	}
	if err := decode(r, &body); err != nil {
		fail(w, r, err)
		return
	}
	res, err := h.store.UpdateTenant(r.Context(), actorFrom(r), r.PathValue("id"), func(t *store.Tenant) error {
		if body.Name != nil {
			name, err := validName("name", *body.Name)
			if err != nil {
				return err
			}
			t.Name = name
		}
		if body.Status != nil {
			if err := validStatus(*body.Status); err != nil {
				return err
			}
			t.Status = *body.Status
		}
		if body.SemanticCache != nil {
			t.SemanticCache = *body.SemanticCache
		}
		return nil
	})
	if err != nil {
		fail(w, r, err)
		return
	}
	ok := true
	if res.Changed {
		// PG has committed; now invalidate the cache (the ordering in DESIGN.md §10.3). Tenant name and status are in every key's authorization snapshot.
		ok = h.inv.Tenant(r.Context(), res.Tenant.ID, res.KeyHashes)
	}
	writeJSON(w, http.StatusOK, map[string]any{"tenant": res.Tenant, "cache_invalidation": invalidationResult(res.Changed, ok)})
}

// ---- keys ----

func (h *handler) createKey(w http.ResponseWriter, r *http.Request) {
	var body struct {
		TenantID          string     `json:"tenant_id"`
		Name              string     `json:"name"`
		AllowedModels     []string   `json:"allowed_models"`
		RPMLimit          int        `json:"rpm_limit"`
		TPMLimit          int        `json:"tpm_limit"`
		DailyTokenLimit   *int64     `json:"daily_token_limit"`
		MonthlyTokenLimit *int64     `json:"monthly_token_limit"`
		ExpiresAt         *time.Time `json:"expires_at"`
	}
	if err := decode(r, &body); err != nil {
		fail(w, r, err)
		return
	}
	nk, err := func() (store.NewKey, error) {
		name, err := validName("name", body.Name)
		if err != nil {
			return store.NewKey{}, err
		}
		models, err := validModels(body.AllowedModels)
		if err != nil {
			return store.NewKey{}, err
		}
		for _, e := range []error{
			validLimit("rpm_limit", body.RPMLimit), validLimit("tpm_limit", body.TPMLimit),
			validQuota("daily_token_limit", body.DailyTokenLimit), validQuota("monthly_token_limit", body.MonthlyTokenLimit),
		} {
			if e != nil {
				return store.NewKey{}, e
			}
		}
		if body.ExpiresAt != nil && !body.ExpiresAt.After(time.Now()) {
			return store.NewKey{}, invalid("expires_at must be in the future")
		}
		return store.NewKey{TenantID: body.TenantID, Name: name, AllowedModels: models, RPMLimit: body.RPMLimit, TPMLimit: body.TPMLimit,
			DailyTokenLimit: body.DailyTokenLimit, MonthlyTokenLimit: body.MonthlyTokenLimit, ExpiresAt: body.ExpiresAt}, nil
	}()
	if err != nil {
		fail(w, r, err)
		return
	}
	tenant, err := h.store.GetTenant(r.Context(), body.TenantID)
	if err != nil {
		fail(w, r, err)
		return
	}
	if tenant.Status != store.StatusActive {
		writeErr(w, http.StatusConflict, "tenant_disabled", "Cannot create keys for a disabled tenant")
		return
	}

	gen, err := auth.GenerateKey()
	if err != nil {
		fail(w, r, err)
		return
	}
	nk.Hash, nk.Prefix = gen.Hash[:], gen.Prefix
	k, err := h.store.CreateKey(r.Context(), actorFrom(r), nk)
	if err != nil {
		fail(w, r, err)
		return
	}
	// The plaintext appears only in this one response: forbid any intermediary from caching it.
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusCreated, map[string]any{"key": k, "api_key": gen.Plaintext})
}

func (h *handler) listKeys(w http.ResponseWriter, r *http.Request) {
	ks, err := h.store.ListKeys(r.Context(), r.URL.Query().Get("tenant_id"))
	if err != nil {
		fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": ks})
}

func (h *handler) getKey(w http.ResponseWriter, r *http.Request) {
	k, err := h.store.GetKey(r.Context(), r.PathValue("id"))
	if err != nil {
		fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"key": k})
}

func (h *handler) updateKey(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name          *string             `json:"name"`
		AllowedModels *[]string           `json:"allowed_models"`
		RPMLimit      *int                `json:"rpm_limit"`
		TPMLimit      *int                `json:"tpm_limit"`
		Status        *string             `json:"status"`
		ExpiresAt     Nullable[time.Time] `json:"expires_at"` // null clears the expiry
	}
	if err := decode(r, &body); err != nil {
		fail(w, r, err)
		return
	}
	h.mutateKey(w, r, store.ActionKeyUpdate, func(k *store.Key) error {
		if body.Name != nil {
			name, err := validName("name", *body.Name)
			if err != nil {
				return err
			}
			k.Name = name
		}
		if body.AllowedModels != nil {
			models, err := validModels(*body.AllowedModels)
			if err != nil {
				return err
			}
			k.AllowedModels = models
		}
		if body.RPMLimit != nil {
			if err := validLimit("rpm_limit", *body.RPMLimit); err != nil {
				return err
			}
			k.RPMLimit = *body.RPMLimit
		}
		if body.TPMLimit != nil {
			if err := validLimit("tpm_limit", *body.TPMLimit); err != nil {
				return err
			}
			k.TPMLimit = *body.TPMLimit
		}
		if body.Status != nil {
			if err := validStatus(*body.Status); err != nil {
				return err
			}
			k.Status = *body.Status
		}
		if body.ExpiresAt.Set {
			k.ExpiresAt = body.ExpiresAt.ptr()
		}
		return nil
	})
}

// setQuota has PUT semantics: both fields are replaced together; omitted means null (unlimited).
func (h *handler) setQuota(w http.ResponseWriter, r *http.Request) {
	var body struct {
		DailyTokenLimit   *int64 `json:"daily_token_limit"`
		MonthlyTokenLimit *int64 `json:"monthly_token_limit"`
	}
	if err := decode(r, &body); err != nil {
		fail(w, r, err)
		return
	}
	h.mutateKey(w, r, store.ActionKeyQuotaUpdate, func(k *store.Key) error {
		if err := validQuota("daily_token_limit", body.DailyTokenLimit); err != nil {
			return err
		}
		if err := validQuota("monthly_token_limit", body.MonthlyTokenLimit); err != nil {
			return err
		}
		k.DailyTokenLimit, k.MonthlyTokenLimit = body.DailyTokenLimit, body.MonthlyTokenLimit
		return nil
	})
}

func (h *handler) mutateKey(w http.ResponseWriter, r *http.Request, action string, mutate func(*store.Key) error) {
	res, err := h.store.UpdateKey(r.Context(), actorFrom(r), action, r.PathValue("id"), mutate)
	if err != nil {
		fail(w, r, err)
		return
	}
	ok := true
	if res.Changed {
		ok = h.inv.Keys(r.Context(), [][]byte{res.Key.Hash})
	}
	writeJSON(w, http.StatusOK, map[string]any{"key": res.Key, "cache_invalidation": invalidationResult(res.Changed, ok)})
}

// ---- queries ----

func (h *handler) usage(w http.ResponseWriter, r *http.Request) {
	from, to, err := dateRange(r)
	if err != nil {
		fail(w, r, err)
		return
	}
	q := r.URL.Query()
	rows, err := h.store.ListUsage(r.Context(), store.UsageFilter{TenantID: q.Get("tenant_id"), KeyID: q.Get("key_id"), From: from, To: to})
	if err != nil {
		fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": rows, "from": from.Format(time.DateOnly), "to": to.Format(time.DateOnly)})
}

// upstreamUsage serves the upstream-side ledger, for reconciliation against upstream bills (DESIGN.md §17.5).
func (h *handler) upstreamUsage(w http.ResponseWriter, r *http.Request) {
	from, to, err := dateRange(r)
	if err != nil {
		fail(w, r, err)
		return
	}
	rows, err := h.store.ListUpstreamUsage(r.Context(), r.URL.Query().Get("provider"), from, to)
	if err != nil {
		fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": rows, "from": from.Format(time.DateOnly), "to": to.Format(time.DateOnly)})
}

// dateRange reads from/to (YYYY-MM-DD, UTC days, inclusive); default: the 30 days ending today.
func dateRange(r *http.Request) (from, to time.Time, err error) {
	q := r.URL.Query()
	parse := func(name string, def time.Time) (time.Time, error) {
		v := q.Get(name)
		if v == "" {
			return def, nil
		}
		t, err := time.Parse(time.DateOnly, v)
		if err != nil {
			return time.Time{}, invalid("%s must be YYYY-MM-DD", name)
		}
		return t, nil
	}
	today := time.Now().UTC().Truncate(24 * time.Hour)
	if to, err = parse("to", today); err != nil {
		return
	}
	if from, err = parse("from", to.AddDate(0, 0, -29)); err != nil {
		return
	}
	if from.After(to) {
		err = invalid("from must not be after to")
	}
	return
}

func (h *handler) audit(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := store.AuditFilter{Actor: q.Get("actor"), TargetID: q.Get("target_id"), Action: q.Get("action"), Limit: 50}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 200 {
			fail(w, r, invalid("limit must be 1-200"))
			return
		}
		f.Limit = n
	}
	if v := q.Get("before_id"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 1 {
			fail(w, r, invalid("before_id must be a positive integer"))
			return
		}
		f.BeforeID = n
	}
	entries, err := h.store.ListAudit(r.Context(), f)
	if err != nil {
		fail(w, r, err)
		return
	}
	resp := map[string]any{"data": entries, "next_before_id": nil}
	if len(entries) == f.Limit {
		resp["next_before_id"] = entries[len(entries)-1].ID
	}
	writeJSON(w, http.StatusOK, resp)
}
