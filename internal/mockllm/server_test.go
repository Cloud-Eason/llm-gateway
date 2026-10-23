package mockllm_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/mockllm"
)

func newServer(t *testing.T, cfg mockllm.Config) (*mockllm.Server, *httptest.Server) {
	t.Helper()
	if cfg.CompletionTokens == 0 {
		cfg.CompletionTokens = 3
	}
	m, err := mockllm.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(m)
	t.Cleanup(ts.Close)
	return m, ts
}

func post(t *testing.T, url, body string) *http.Response {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, url+"/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer test")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func TestStreamFormat(t *testing.T) {
	_, ts := newServer(t, mockllm.Config{})
	resp := post(t, ts.URL, `{"model":"mock-1","stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"hi"}]}`)
	body, _ := io.ReadAll(resp.Body)
	s := string(body)
	if !strings.HasSuffix(s, "data: [DONE]\n\n") {
		t.Fatalf("stream must end with [DONE], got:\n%s", s)
	}
	if !strings.Contains(s, `"usage":{"prompt_tokens"`) {
		t.Errorf("include_usage requested but no usage chunk:\n%s", s)
	}
}

// Timer overshoot must not accumulate over the chunks of a long stream.
func TestStreamPacingDoesNotDrift(t *testing.T) {
	_, ts := newServer(t, mockllm.Config{TTFT: mockllm.Duration(10 * time.Millisecond), ChunkInterval: mockllm.Duration(2 * time.Millisecond), CompletionTokens: 200})
	start := time.Now()
	resp := post(t, ts.URL, `{"model":"mock-1","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	if _, err := io.ReadAll(resp.Body); err != nil {
		t.Fatal(err)
	}
	want := 10*time.Millisecond + 199*2*time.Millisecond
	if got := time.Since(start); got < want || got > want+30*time.Millisecond {
		t.Fatalf("stream took %v, want %v plus at most 30ms", got, want)
	}
}

func TestInjectedErrorAndRuntimeConfig(t *testing.T) {
	m, ts := newServer(t, mockllm.Config{ErrorRate: 1})
	if resp := post(t, ts.URL, `{"model":"mock-1","messages":[{"role":"user","content":"hi"}]}`); resp.StatusCode != 500 {
		t.Fatalf("status = %d, want 500", resp.StatusCode)
	}

	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/mock/config", strings.NewReader(`{"error_rate":0,"latency":"1ms"}`))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("PUT /mock/config status = %d", resp.StatusCode)
	}
	if got := m.Config(); got.ErrorRate != 0 || got.CompletionTokens != 3 {
		t.Fatalf("partial update failed: %+v", got)
	}
	if resp := post(t, ts.URL, `{"model":"mock-1","messages":[{"role":"user","content":"hi"}]}`); resp.StatusCode != 200 {
		t.Fatalf("status = %d, want 200 after disabling errors", resp.StatusCode)
	}
}
