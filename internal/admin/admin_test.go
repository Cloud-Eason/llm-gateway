package admin_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/Cloud-Eason/llm-gateway/internal/admin"
	"github.com/Cloud-Eason/llm-gateway/internal/observability"
)

const token = "0123456789abcdef0123456789abcdef"

// These cases are all rejected by middleware before touching the database, so Store can be nil.
func TestAdminTokenAndActorChecks(t *testing.T) {
	m := observability.NewMetrics()
	h := admin.NewHandler(admin.Options{Token: token, Metrics: m})
	cases := []struct {
		name, method, auth, actor string
		status                    int
		code                      string
	}{
		{"no token", http.MethodGet, "", "", 401, "invalid_admin_token"},
		{"wrong token", http.MethodGet, "Bearer " + strings.Repeat("x", len(token)), "", 401, "invalid_admin_token"},
		{"token prefix only", http.MethodGet, "Bearer " + token[:10], "", 401, "invalid_admin_token"},
		{"write without actor", http.MethodPost, "Bearer " + token, "", 400, "missing_actor"},
		{"write with bad actor", http.MethodPost, "Bearer " + token, "alice bob", 400, "missing_actor"},
		{"write with log-injection actor", http.MethodPost, "Bearer " + token, "alice\nadmin", 400, "missing_actor"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, "/admin/tenants", strings.NewReader(`{"name":"x"}`))
			if tc.auth != "" {
				req.Header.Set("Authorization", tc.auth)
			}
			if tc.actor != "" {
				req.Header[admin.HeaderActor] = []string{tc.actor}
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.status || !strings.Contains(rec.Body.String(), tc.code) {
				t.Fatalf("got %d %s, want %d %s", rec.Code, rec.Body.String(), tc.status, tc.code)
			}
		})
	}
	if got := testutil.ToFloat64(m.AdminAuthFailures); got != 3 {
		t.Errorf("admin auth failures = %v, want 3", got)
	}
}

// The debug endpoint collects garbage and reports the heap; it touches no database.
func TestDebugGC(t *testing.T) {
	h := admin.NewHandler(admin.Options{Token: token})
	req := httptest.NewRequest(http.MethodPost, "/admin/debug/gc", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set(admin.HeaderActor, "loadtest")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var got struct {
		HeapInuse  uint64 `json:"heap_inuse_bytes"`
		Goroutines int    `json:"goroutines"`
		NumGC      uint32 `json:"num_gc"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); rec.Code != 200 || err != nil || got.HeapInuse == 0 || got.Goroutines == 0 || got.NumGC == 0 {
		t.Fatalf("got %d %s", rec.Code, rec.Body.String())
	}
}
