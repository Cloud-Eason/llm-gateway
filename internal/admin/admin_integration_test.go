//go:build integration

package admin_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/admin"
	"github.com/Cloud-Eason/llm-gateway/internal/auth"
	"github.com/Cloud-Eason/llm-gateway/internal/server"
	"github.com/Cloud-Eason/llm-gateway/internal/testinfra"
)

var env *testinfra.Env

func TestMain(m *testing.M) { os.Exit(testinfra.Main(m, &env)) }

type fixture struct {
	t     *testing.T
	h     http.Handler
	authn *auth.Authenticator
}

func newFixture(t *testing.T) *fixture {
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	st := env.NewStore(t)
	rdb, prefix := env.NewRedis(t)
	l2 := auth.NewRedisCache(rdb, prefix, time.Second, quiet)
	authn := auth.New(st, l2, auth.Options{L1TTL: time.Minute, L2TTL: 5 * time.Minute, NegativeTTL: 10 * time.Second, Logger: quiet})
	inv := auth.NewInvalidator(l2, authn, auth.InvalidatorOptions{DoubleDeleteDelay: 50 * time.Millisecond, Logger: quiet})
	t.Cleanup(func() { inv.Close(context.Background()) })
	// Same middleware chain as production (request_id goes into audit records).
	h := server.Chain(admin.NewHandler(admin.Options{Store: st, Invalidator: inv, Token: token}), server.RequestID(quiet))
	return &fixture{t: t, h: h, authn: authn}
}

func (f *fixture) do(method, path, body string) (*httptest.ResponseRecorder, map[string]any) {
	f.t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set(admin.HeaderActor, "alice")
	req.Header.Set(server.HeaderRequestID, "req-"+strings.ReplaceAll(path, "/", "-"))
	rec := httptest.NewRecorder()
	f.h.ServeHTTP(rec, req)
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec, out
}

func (f *fixture) must(method, path, body string, status int) map[string]any {
	f.t.Helper()
	rec, out := f.do(method, path, body)
	if rec.Code != status {
		f.t.Fatalf("%s %s: got %d %s, want %d", method, path, rec.Code, rec.Body.String(), status)
	}
	return out
}

func TestAdminKeyLifecycle(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	tenantID := f.must("POST", "/admin/tenants", `{"name":"acme"}`, 201)["tenant"].(map[string]any)["id"].(string)
	f.must("POST", "/admin/tenants", `{"name":"acme"}`, 409)
	f.must("POST", "/admin/tenants", `{"name":"x","oops":1}`, 400) // unknown fields are rejected

	rec, out := f.do("POST", "/admin/keys", `{"tenant_id":"`+tenantID+`","name":"ci","allowed_models":["chat","chat"],"rpm_limit":60,"tpm_limit":10000,"daily_token_limit":5000}`)
	if rec.Code != 201 || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("create key: %d %s cache-control=%q", rec.Code, rec.Body.String(), rec.Header().Get("Cache-Control"))
	}
	plaintext := out["api_key"].(string)
	key := out["key"].(map[string]any)
	keyID := key["id"].(string)
	if !strings.HasPrefix(plaintext, key["key_prefix"].(string)) || len(plaintext) != auth.KeyLen {
		t.Fatalf("plaintext %q does not match prefix %v", plaintext, key["key_prefix"])
	}
	if models := key["allowed_models"].([]any); len(models) != 1 {
		t.Errorf("allowed_models must be de-duplicated, got %v", models)
	}

	// plaintext and hash never appear in any read endpoint again
	listRec, _ := f.do("GET", "/admin/keys?tenant_id="+tenantID, "")
	getRec, _ := f.do("GET", "/admin/keys/"+keyID, "")
	for _, body := range []string{listRec.Body.String(), getRec.Body.String()} {
		if strings.Contains(body, plaintext) || strings.Contains(body, "hash") {
			t.Fatalf("read endpoints must not expose the key or its hash: %s", body)
		}
	}

	p, aerr := f.authn.Authenticate(ctx, "Bearer "+plaintext)
	if aerr != nil || p.TenantID != tenantID || *p.DailyTokenLimit != 5000 {
		t.Fatalf("new key must authenticate: %+v %v", p, aerr)
	}

	out = f.must("PATCH", "/admin/keys/"+keyID, `{"status":"disabled"}`, 200)
	if out["cache_invalidation"] != "ok" {
		t.Fatalf("cache_invalidation = %v", out["cache_invalidation"])
	}
	if _, aerr := f.authn.Authenticate(ctx, "Bearer "+plaintext); aerr != auth.ErrKeyDisabled {
		t.Fatalf("after disable: got %v, want api_key_disabled", aerr)
	}
	if out := f.must("PATCH", "/admin/keys/"+keyID, `{"status":"disabled"}`, 200); out["cache_invalidation"] != "none" {
		t.Fatalf("no-op patch must not invalidate: %v", out["cache_invalidation"])
	}

	f.must("PUT", "/admin/keys/"+keyID+"/quota", `{"monthly_token_limit":100000}`, 200)
	got := f.must("GET", "/admin/keys/"+keyID, "", 200)["key"].(map[string]any)
	if got["daily_token_limit"] != nil || got["monthly_token_limit"].(float64) != 100000 {
		t.Fatalf("PUT quota must replace both fields: %v", got)
	}
	if v, ok := got["last_used_at"]; !ok || v != nil {
		t.Fatalf("last_used_at must be present and null before the key is metered: %v", got)
	}

	f.must("PATCH", "/admin/tenants/"+tenantID, `{"status":"disabled"}`, 200)
	f.must("POST", "/admin/keys", `{"tenant_id":"`+tenantID+`","name":"x","allowed_models":["*"],"rpm_limit":1,"tpm_limit":1}`, 409)

	f.must("GET", "/admin/keys/00000000-0000-0000-0000-000000000000", "", 404)
	f.must("GET", "/admin/keys/not-a-uuid", "", 404)
	f.must("PATCH", "/admin/keys/"+keyID, `{"rpm_limit":0}`, 400)

	audit := f.must("GET", "/admin/audit?target_id="+keyID, "", 200)["data"].([]any)
	var actions []string
	for _, e := range audit {
		m := e.(map[string]any)
		actions = append(actions, m["action"].(string))
		if m["actor"] != "alice" || m["actor_verified"] != false || !strings.HasPrefix(m["request_id"].(string), "req-") {
			t.Errorf("audit metadata: %v", m)
		}
	}
	if strings.Join(actions, ",") != "key.quota.update,key.update,key.create" {
		t.Fatalf("audit actions = %v", actions)
	}

	usage := f.must("GET", "/admin/usage?tenant_id="+tenantID, "", 200)
	if data := usage["data"].([]any); len(data) != 0 {
		t.Fatalf("usage must be empty without metered requests, got %v", data)
	}
	f.must("GET", "/admin/usage?from=2026-10-22&to=2026-10-01", "", 400)
	upstream := f.must("GET", "/admin/usage/upstream?provider=deepseek", "", 200)
	if data := upstream["data"].([]any); len(data) != 0 {
		t.Fatalf("upstream usage must be empty without metered requests, got %v", data)
	}
	f.must("GET", "/admin/usage/upstream?from=bad", "", 400)
}

func TestAuditPagination(t *testing.T) {
	f := newFixture(t)
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		f.must("POST", "/admin/tenants", `{"name":"`+name+`"}`, 201)
	}
	page1 := f.must("GET", "/admin/audit?limit=2", "", 200)
	next := page1["next_before_id"].(float64)
	page2 := f.must("GET", "/admin/audit?limit=2&before_id="+strconv.FormatInt(int64(next), 10), "", 200)
	ids := func(p map[string]any) (out []float64) {
		for _, e := range p["data"].([]any) {
			out = append(out, e.(map[string]any)["id"].(float64))
		}
		return
	}
	a, b := ids(page1), ids(page2)
	if len(a) != 2 || len(b) != 2 || !(a[0] > a[1] && a[1] > b[0] && b[0] > b[1]) {
		t.Fatalf("pages must be disjoint and descending: %v %v", a, b)
	}
}
