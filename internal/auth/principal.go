package auth

import (
	"context"
	"net/http"
	"slices"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/store"
)

// AllModels in allowed_models means all model aliases, current and future.
const AllModels = "*"

// Principal is a key's "authorization snapshot": it is what the auth cache stores (JSON-serialized into Redis).
// Status fields are stored as-is and checked after the snapshot is fetched, so disabled, expired and tenant-deactivated keys get accurate error codes.
type Principal struct {
	KeyID             string   `json:"key_id"`
	KeyPrefix         string   `json:"key_prefix"`
	TenantID          string   `json:"tenant_id"`
	TenantName        string   `json:"tenant_name"`
	AllowedModels     []string `json:"allowed_models"`
	RPMLimit          int      `json:"rpm_limit"`
	TPMLimit          int      `json:"tpm_limit"`
	DailyTokenLimit   *int64   `json:"daily_token_limit,omitempty"`
	MonthlyTokenLimit *int64   `json:"monthly_token_limit,omitempty"`
	KeyStatus         string   `json:"key_status"`
	TenantStatus      string   `json:"tenant_status"`
	// SemanticCache is the owning tenant's semantic-cache switch (DESIGN.md §16.9).
	SemanticCache bool       `json:"semantic_cache,omitempty"`
	ExpiresAt     *time.Time `json:"expires_at,omitempty"`
}

func principalFromRecord(ka *store.KeyAuth) *Principal {
	return &Principal{
		KeyID:             ka.ID,
		KeyPrefix:         ka.KeyPrefix,
		TenantID:          ka.TenantID,
		TenantName:        ka.TenantName,
		AllowedModels:     ka.AllowedModels,
		RPMLimit:          ka.RPMLimit,
		TPMLimit:          ka.TPMLimit,
		DailyTokenLimit:   ka.DailyTokenLimit,
		MonthlyTokenLimit: ka.MonthlyTokenLimit,
		KeyStatus:         ka.Status,
		TenantStatus:      ka.TenantStatus,
		SemanticCache:     ka.TenantSemanticCache,
		ExpiresAt:         ka.ExpiresAt,
	}
}

// CanUse reports whether the key may use a given model alias.
func (p *Principal) CanUse(alias string) bool {
	return slices.Contains(p.AllowedModels, AllModels) || slices.Contains(p.AllowedModels, alias)
}

// check validates the status in the snapshot. Expiry is evaluated against the current time on every request, independent of the cache TTL.
func (p *Principal) check(now time.Time) *Error {
	switch {
	case p.TenantStatus != store.StatusActive:
		return ErrTenantDisabled
	case p.KeyStatus != store.StatusActive:
		return ErrKeyDisabled
	case p.ExpiresAt != nil && !now.Before(*p.ExpiresAt):
		return ErrKeyExpired
	}
	return nil
}

// Error is the reason authentication failed. Result is used as a metric label.
type Error struct {
	Status  int
	Code    string
	Message string
	Result  string
}

func (e *Error) Error() string { return e.Code }

func (e *Error) HTTPError() *openai.HTTPError {
	typ := openai.ErrTypeAuthentication
	if e.Status >= 500 {
		typ = openai.ErrTypeAPI
	}
	return openai.NewHTTPError(e.Status, typ, e.Code, e.Message)
}

// Distinguishing disabled, expired and tenant-deactivated is safe: keys are 256-bit random strings that cannot be enumerated,
// and anyone who sees the specific reason already holds the key (DESIGN.md §10.4).
var (
	ErrMissingKey     = &Error{http.StatusUnauthorized, "missing_api_key", "Missing API key. Send it as 'Authorization: Bearer sk-gw-...'", "missing"}
	ErrInvalidKey     = &Error{http.StatusUnauthorized, "invalid_api_key", "Invalid API key", "invalid"}
	ErrKeyDisabled    = &Error{http.StatusUnauthorized, "api_key_disabled", "This API key has been disabled", "disabled"}
	ErrKeyExpired     = &Error{http.StatusUnauthorized, "api_key_expired", "This API key has expired", "expired"}
	ErrTenantDisabled = &Error{http.StatusUnauthorized, "tenant_disabled", "The tenant that owns this API key has been disabled", "tenant_disabled"}
	ErrUnavailable    = &Error{http.StatusServiceUnavailable, "auth_unavailable", "Authentication backend is temporarily unavailable, please retry", "unavailable"}
)

type principalKey struct{}

// WithPrincipal stores the authentication result in the context.
func WithPrincipal(ctx context.Context, p *Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

// PrincipalFrom returns the authentication result; nil for unauthenticated requests.
func PrincipalFrom(ctx context.Context) *Principal {
	p, _ := ctx.Value(principalKey{}).(*Principal)
	return p
}
