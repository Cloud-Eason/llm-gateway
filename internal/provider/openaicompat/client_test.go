package openaicompat_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/mockllm"
	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/provider"
	"github.com/Cloud-Eason/llm-gateway/internal/provider/openaicompat"
)

func newMock(t *testing.T, cfg mockllm.Config) (*mockllm.Server, string) {
	t.Helper()
	if cfg.CompletionTokens == 0 {
		cfg.CompletionTokens = 5
	}
	m, err := mockllm.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(m)
	t.Cleanup(ts.Close)
	return m, ts.URL
}

func newClient(t *testing.T, baseURL string) *openaicompat.Client {
	t.Helper()
	c, err := openaicompat.New(openaicompat.Config{Name: "mock", BaseURL: baseURL + "/v1"})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func chatReq() *openai.ChatCompletionRequest {
	return &openai.ChatCompletionRequest{
		Model:    "mock-1",
		Messages: []openai.Message{{Role: "user", Content: json.RawMessage(`"hello"`)}},
	}
}

func asUpstream(t *testing.T, err error) *provider.UpstreamError {
	t.Helper()
	var ue *provider.UpstreamError
	if !errors.As(err, &ue) {
		t.Fatalf("expected *provider.UpstreamError, got %T: %v", err, err)
	}
	return ue
}

func TestChatCompletion(t *testing.T) {
	_, url := newMock(t, mockllm.Config{})
	resp, err := newClient(t, url).ChatCompletion(context.Background(), "test-key", chatReq())
	if err != nil {
		t.Fatal(err)
	}
	if resp.Usage == nil || resp.Usage.CompletionTokens != 5 {
		t.Fatalf("usage = %+v, want 5 completion tokens", resp.Usage)
	}
	if len(resp.Raw) == 0 || resp.Choices[0].Message.Text() == "" {
		t.Fatalf("expected raw body and content, got %+v", resp)
	}
}

func TestStreamAlwaysRequestsUsage(t *testing.T) {
	_, url := newMock(t, mockllm.Config{})
	s, err := newClient(t, url).ChatCompletionStream(context.Background(), "test-key", chatReq())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	var content string
	var usage *openai.Usage
	for {
		c, err := s.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if c.Usage != nil {
			usage = c.Usage
		}
		for _, ch := range c.Choices {
			content += ch.Delta.Content
		}
	}
	if content == "" {
		t.Error("no content received")
	}
	if usage == nil || usage.CompletionTokens != 5 {
		t.Errorf("adapter must force include_usage; usage = %+v", usage)
	}
}

func TestErrorClassification(t *testing.T) {
	cases := []struct {
		name  string
		cfg   mockllm.Config
		kind  provider.ErrorKind
		retry time.Duration
	}{
		{"server error", mockllm.Config{ErrorRate: 1}, provider.KindServer, 0},
		{"rate limited", mockllm.Config{RateLimitRate: 1}, provider.KindRateLimited, time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, url := newMock(t, tc.cfg)
			_, err := newClient(t, url).ChatCompletion(context.Background(), "test-key", chatReq())
			ue := asUpstream(t, err)
			if ue.Kind != tc.kind || ue.RetryAfter != tc.retry {
				t.Fatalf("got kind=%s retryAfter=%s, want kind=%s retryAfter=%s", ue.Kind, ue.RetryAfter, tc.kind, tc.retry)
			}
		})
	}
}

// After the client (here, ctx) cancels, the upstream must actually see the disconnect; otherwise it keeps generating and keeps billing.
func TestStreamCancelPropagatesToUpstream(t *testing.T) {
	m, url := newMock(t, mockllm.Config{CompletionTokens: 200, ChunkInterval: mockllm.Duration(50 * time.Millisecond)})
	ctx, cancel := context.WithCancel(context.Background())
	s, err := newClient(t, url).ChatCompletionStream(ctx, "test-key", chatReq())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Recv(); err != nil {
		t.Fatal(err)
	}
	cancel()

	var recvErr error
	for i := 0; i < 10 && recvErr == nil; i++ { // already-arrived chunks may still be in the buffer
		_, recvErr = s.Recv()
	}
	if ue := asUpstream(t, recvErr); ue.Kind != provider.KindCanceled {
		t.Fatalf("kind = %s, want canceled", ue.Kind)
	}

	deadline := time.Now().Add(2 * time.Second)
	for m.Stats().Canceled == 0 {
		if time.Now().After(deadline) {
			t.Fatal("mock upstream never observed the cancellation")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestSSEParserEdgeCases(t *testing.T) {
	chunk := `{"id":"c1","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"content":"hi","reasoning_content":"think"},"finish_reason":null}]}`
	cases := []struct {
		name     string
		body     string
		wantKind provider.ErrorKind // expected error from the second Recv; KindUnknown means io.EOF is expected
	}{
		{"keepalive comments and CRLF", ": keep-alive\n\ndata: " + chunk + "\r\n\r\ndata: [DONE]\n\n", provider.KindUnknown},
		{"truncated without DONE", "data: " + chunk + "\n\n", provider.KindConnection},
		{"error object mid-stream", "data: " + chunk + "\n\ndata: {\"error\":{\"message\":\"overloaded\",\"type\":\"server_error\"}}\n\n", provider.KindServer},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, tc.body)
			}))
			defer ts.Close()

			s, err := newClient(t, ts.URL).ChatCompletionStream(context.Background(), "test-key", chatReq())
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()

			c, err := s.Recv()
			if err != nil {
				t.Fatalf("first Recv: %v", err)
			}
			if string(c.Raw) != chunk {
				t.Errorf("raw chunk must be passed through unchanged (keeps reasoning_content)\n got: %s", c.Raw)
			}
			_, err = s.Recv()
			if tc.wantKind == provider.KindUnknown {
				if !errors.Is(err, io.EOF) {
					t.Fatalf("want io.EOF, got %v", err)
				}
				return
			}
			if ue := asUpstream(t, err); ue.Kind != tc.wantKind {
				t.Fatalf("kind = %s, want %s", ue.Kind, tc.wantKind)
			}
		})
	}
}
