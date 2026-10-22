package auth

import (
	"context"
	"net/http"
	"slices"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/store"
)

// AllModels 出现在 allowed_models 中表示当前和将来的全部模型别名。
const AllModels = "*"

// Principal 是一个 key 的“授权快照”：认证缓存里存的就是它（JSON 序列化后放进 Redis）。
// 状态字段原样保存，校验在取出快照之后进行，这样禁用、过期、租户停用能返回准确的错误码。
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
	// SemanticCache 是所属租户的语义缓存开关（DESIGN.md §16.9）。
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

// CanUse 判断 key 是否有权使用某个模型别名。
func (p *Principal) CanUse(alias string) bool {
	return slices.Contains(p.AllowedModels, AllModels) || slices.Contains(p.AllowedModels, alias)
}

// check 校验快照中的状态。过期时间在每次请求时用当前时间判断，不受缓存 TTL 影响。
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

// Error 是认证失败的原因。Result 用作指标标签。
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

// 区分禁用、过期、租户停用是安全的：key 是 256 位随机串无法枚举，
// 能看到具体原因的人本来就持有这个 key（DESIGN.md §10.4）。
var (
	ErrMissingKey     = &Error{http.StatusUnauthorized, "missing_api_key", "Missing API key. Send it as 'Authorization: Bearer sk-gw-...'", "missing"}
	ErrInvalidKey     = &Error{http.StatusUnauthorized, "invalid_api_key", "Invalid API key", "invalid"}
	ErrKeyDisabled    = &Error{http.StatusUnauthorized, "api_key_disabled", "This API key has been disabled", "disabled"}
	ErrKeyExpired     = &Error{http.StatusUnauthorized, "api_key_expired", "This API key has expired", "expired"}
	ErrTenantDisabled = &Error{http.StatusUnauthorized, "tenant_disabled", "The tenant that owns this API key has been disabled", "tenant_disabled"}
	ErrUnavailable    = &Error{http.StatusServiceUnavailable, "auth_unavailable", "Authentication backend is temporarily unavailable, please retry", "unavailable"}
)

type principalKey struct{}

// WithPrincipal 把认证结果放进 context。
func WithPrincipal(ctx context.Context, p *Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

// PrincipalFrom 取出认证结果；未经认证的请求返回 nil。
func PrincipalFrom(ctx context.Context) *Principal {
	p, _ := ctx.Value(principalKey{}).(*Principal)
	return p
}
