// Package admin implements the Admin API on a separate port: management of tenants, API keys and quotas, plus usage and audit queries.
//
// Authentication is a static token from the configuration; every write requires the X-Admin-Actor header and writes the audit log in the same PG transaction.
// The actor is self-reported by the caller and unverified; see DESIGN.md §10.6 for the limitations and upgrade path.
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

// NewHandler returns the Admin API handler (without common middleware such as request_id / access logging, which the server adds).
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
	mux.HandleFunc("GET /admin/usage/upstream", h.upstreamUsage)
	mux.HandleFunc("GET /admin/audit", h.audit)
	mux.HandleFunc("POST /admin/debug/gc", h.debugGC)
	return h.requireToken(h.requireActorOnWrites(mux))
}

// requireToken checks the admin token with a constant-time comparison. Both sides are hashed with SHA-256 first:
// subtle.ConstantTimeCompare returns immediately when lengths differ, so comparing the raw values would leak the token length.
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

// requireActorOnWrites requires X-Admin-Actor on writes. On validation failure no change is made.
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

// errValidation wraps request parameter errors, mapped to 400.
type errValidation struct{ msg string }

func (e errValidation) Error() string { return e.msg }

func invalid(format string, args ...any) error { return errValidation{fmt.Sprintf(format, args...)} }

func decode(r *http.Request, v any) error {
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<20))
	dec.DisallowUnknownFields() // a misspelled field name on the admin API should be an error, not silently ignored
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

// fail maps store / validation errors to HTTP errors.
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

// invalidationResult is the cache_invalidation field in write responses.
func invalidationResult(changed, ok bool) string {
	switch {
	case !changed:
		return "none"
	case ok:
		return "ok"
	default:
		return "degraded" // Redis delete or broadcast failed and was handed to background retries; worst-case propagation delay is the L2 TTL
	}
}
