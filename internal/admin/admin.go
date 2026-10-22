// Package admin 实现独立端口上的 Admin API：租户、API Key、配额的管理，以及用量和审计查询。
//
// 认证是配置注入的静态 token；所有写操作要求 X-Admin-Actor 请求头并在同一个 PG 事务里写审计日志。
// actor 由调用方自报、未经验证，局限与升级路径见 DESIGN.md §10.6。
package admin

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"regexp"
	"strings"

	"github.com/Cloud-Eason/llm-gateway/internal/auth"
	"github.com/Cloud-Eason/llm-gateway/internal/observability"
	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/store"
)

const HeaderActor = "X-Admin-Actor"

var actorPattern = regexp.MustCompile(`^[A-Za-z0-9._@-]{1,64}$`)

type Options struct {
	Store       *store.Store
	Invalidator *auth.Invalidator
	Token       string
	Metrics     *observability.Metrics
}

type handler struct {
	store     *store.Store
	inv       *auth.Invalidator
	tokenHash [sha256.Size]byte
	m         *observability.Metrics
}

// NewHandler 返回 Admin API 的 handler（不含 request_id / 访问日志等通用中间件，由 server 统一加）。
func NewHandler(opts Options) http.Handler {
	if opts.Metrics == nil {
		opts.Metrics = observability.NewMetrics()
	}
	h := &handler{store: opts.Store, inv: opts.Invalidator, tokenHash: sha256.Sum256([]byte(opts.Token)), m: opts.Metrics}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /admin/tenants", h.createTenant)
	mux.HandleFunc("GET /admin/tenants", h.listTenants)
	mux.HandleFunc("PATCH /admin/tenants/{id}", h.updateTenant)
	mux.HandleFunc("POST /admin/keys", h.createKey)
	mux.HandleFunc("GET /admin/keys", h.listKeys)
	mux.HandleFunc("GET /admin/keys/{id}", h.getKey)
	mux.HandleFunc("PATCH /admin/keys/{id}", h.updateKey)
	mux.HandleFunc("PUT /admin/keys/{id}/quota", h.setQuota)
	mux.HandleFunc("GET /admin/usage", h.usage)
	mux.HandleFunc("GET /admin/audit", h.audit)
	return h.requireToken(h.requireActorOnWrites(mux))
}

// requireToken 用常量时间比较校验 admin token。两边先各取 SHA-256：
// subtle.ConstantTimeCompare 在长度不同时会立即返回，直接比较原文会泄露 token 长度。
func (h *handler) requireToken(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		got := sha256.Sum256([]byte(raw))
		if raw == "" || subtle.ConstantTimeCompare(got[:], h.tokenHash[:]) != 1 {
			h.m.AdminAuthFailures.Inc()
			openai.WriteError(w, openai.NewHTTPError(http.StatusUnauthorized, openai.ErrTypeAuthentication, "invalid_admin_token", "Missing or invalid admin token"))
			return
		}
		next.ServeHTTP(w, r)
	})
}

// requireActorOnWrites 要求写操作带 X-Admin-Actor。校验失败时不执行任何修改。
func (h *handler) requireActorOnWrites(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			if !actorPattern.MatchString(r.Header.Get(HeaderActor)) {
				writeErr(w, http.StatusBadRequest, "missing_actor",
					fmt.Sprintf("Write operations require the %s header (pattern %s)", HeaderActor, actorPattern))
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func actorFrom(r *http.Request) store.Actor {
	return store.Actor{
		Name:       r.Header.Get(HeaderActor),
		RequestID:  observability.RequestIDFrom(r.Context()),
		RemoteAddr: r.RemoteAddr,
	}
}

// ---- helpers ----

// errValidation 包装请求参数错误，映射为 400。
type errValidation struct{ msg string }

func (e errValidation) Error() string { return e.msg }

func invalid(format string, args ...any) error { return errValidation{fmt.Sprintf(format, args...)} }

func decode(r *http.Request, v any) error {
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<20))
	dec.DisallowUnknownFields() // 管理接口拼错字段名应当报错，而不是被静默忽略
	if err := dec.Decode(v); err != nil {
		return invalid("invalid JSON body: %v", err)
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, code, msg string) {
	typ := openai.ErrTypeInvalidRequest
	if status >= 500 {
		typ = openai.ErrTypeAPI
	}
	openai.WriteError(w, openai.NewHTTPError(status, typ, code, msg))
}

// fail 把 store / 校验错误映射为 HTTP 错误。
func fail(w http.ResponseWriter, r *http.Request, err error) {
	var ve errValidation
	switch {
	case errors.As(err, &ve):
		writeErr(w, http.StatusBadRequest, "invalid_request", ve.msg)
	case errors.Is(err, store.ErrNotFound):
		writeErr(w, http.StatusNotFound, "not_found", "Resource not found")
	case errors.Is(err, store.ErrConflict):
		writeErr(w, http.StatusConflict, "conflict", err.Error())
	default:
		observability.LoggerFrom(r.Context()).Error("admin request failed", slog.Any("err", err))
		writeErr(w, http.StatusInternalServerError, "internal_error", "Internal error")
	}
}

// invalidationResult 是写操作响应中的 cache_invalidation 字段。
func invalidationResult(changed, ok bool) string {
	switch {
	case !changed:
		return "none"
	case ok:
		return "ok"
	default:
		return "degraded" // Redis 删除或广播失败，已转后台重试；最坏生效延迟为 L2 TTL
	}
}
