// Package provider defines the abstraction over upstream LLM providers.
//
// The gateway core (routing, circuit breaking, retries, fallback, caching) depends only on the Provider interface
// and does not care whether it is DeepSeek, OpenAI or the mock.
package provider

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
)

// Provider is an upstream LLM provider. Implementations must be safe for concurrent use.
type Provider interface {
	// Name is the provider name from the configuration, e.g. "deepseek".
	Name() string
	// ChatCompletion makes a non-streaming request. req.Model is already the actual upstream model name; apiKey is picked by the key pool for each call.
	ChatCompletion(ctx context.Context, apiKey string, req *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error)
	// ChatCompletionStream makes a streaming request; when it returns, the upstream has already sent the 200 response headers.
	// When ctx is canceled, implementations must abort the upstream connection.
	ChatCompletionStream(ctx context.Context, apiKey string, req *openai.ChatCompletionRequest) (Stream, error)
}

// Stream is a pull-based chunk iterator.
//
// Why an iterator rather than a channel:
//   - Natural backpressure: a slow client makes the gateway read slowly, the upstream TCP window shrinks accordingly, and chunks never pile up in memory;
//   - No extra goroutine, so there is no "consumer exits early and leaks the producer goroutine" problem;
//   - Errors and data share one return value, which keeps the semantics clear.
type Stream interface {
	// Recv returns the next chunk; it returns io.EOF when the stream ends normally.
	Recv() (*openai.ChatCompletionChunk, error)
	// Close releases the underlying connection; it may be called more than once.
	Close() error
}

// ErrorKind classifies upstream errors. Downstream decisions are all based on it:
//   - Retry: only Server / Timeout / Connection are retried
//   - Key cooldown: Auth / Quota / RateLimited
//   - Circuit-breaker stats: Server / Timeout / Connection count as failures; BadRequest does not (it is the client's fault)
type ErrorKind int

const (
	KindUnknown     ErrorKind = iota
	KindBadRequest            // 400/404/422: the request itself is invalid; not retried, reported to the client as-is
	KindAuth                  // 401/403: invalid upstream key
	KindQuota                 // 402: insufficient balance (DeepSeek uses 402 for Insufficient Balance)
	KindRateLimited           // 429: upstream rate limited
	KindServer                // 5xx, or an error event mid-stream
	KindTimeout               // connect/read timeout, total timeout
	KindConnection            // connection failed, connection reset, stream unexpectedly truncated
	KindProtocol              // response could not be parsed
	KindCanceled              // canceled by the caller (client disconnect, TTFT timeout, etc.)
)

func (k ErrorKind) String() string {
	switch k {
	case KindBadRequest:
		return "bad_request"
	case KindAuth:
		return "auth"
	case KindQuota:
		return "quota"
	case KindRateLimited:
		return "rate_limited"
	case KindServer:
		return "server"
	case KindTimeout:
		return "timeout"
	case KindConnection:
		return "connection"
	case KindProtocol:
		return "protocol"
	case KindCanceled:
		return "canceled"
	default:
		return "unknown"
	}
}

// UpstreamError is the unified error type returned by all Provider implementations.
type UpstreamError struct {
	Provider   string
	Kind       ErrorKind
	StatusCode int // 0 for non-HTTP errors
	Message    string
	RetryAfter time.Duration
	Err        error
}

func (e *UpstreamError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "provider %s: %s", e.Provider, e.Kind)
	if e.StatusCode != 0 {
		fmt.Fprintf(&b, " (status %d)", e.StatusCode)
	}
	if e.Message != "" {
		b.WriteString(": ")
		b.WriteString(e.Message)
	}
	if e.Err != nil {
		b.WriteString(": ")
		b.WriteString(e.Err.Error())
	}
	return b.String()
}

func (e *UpstreamError) Unwrap() error { return e.Err }

// Retryable reports whether another attempt (same or different key/provider) might succeed.
func (e *UpstreamError) Retryable() bool {
	switch e.Kind {
	case KindServer, KindTimeout, KindConnection:
		return true
	default:
		return false
	}
}

// ClassifyStatus maps an upstream HTTP status code to an error kind.
func ClassifyStatus(code int) ErrorKind {
	switch {
	case code == 401 || code == 403:
		return KindAuth
	case code == 402:
		return KindQuota
	case code == 429:
		return KindRateLimited
	case code == 408:
		return KindTimeout
	case code >= 500:
		return KindServer
	case code >= 400:
		return KindBadRequest
	default:
		return KindProtocol
	}
}

// FromContext wraps a context cancellation/timeout as an UpstreamError.
// The specific cause (client disconnect, TTFT timeout or total timeout) is determined by the caller via context.Cause.
func FromContext(providerName string, ctx context.Context, err error) *UpstreamError {
	kind := KindCanceled
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		kind = KindTimeout
	}
	return &UpstreamError{Provider: providerName, Kind: kind, Err: err}
}

// Registry manages Providers by name. It is read-only once built and safe for concurrent access.
type Registry struct {
	providers map[string]Provider
	names     []string
}

func NewRegistry(ps ...Provider) (*Registry, error) {
	r := &Registry{providers: make(map[string]Provider, len(ps))}
	for _, p := range ps {
		if _, dup := r.providers[p.Name()]; dup {
			return nil, fmt.Errorf("duplicate provider %q", p.Name())
		}
		r.providers[p.Name()] = p
		r.names = append(r.names, p.Name())
	}
	return r, nil
}

func (r *Registry) Get(name string) (Provider, bool) {
	p, ok := r.providers[name]
	return p, ok
}

func (r *Registry) Has(name string) bool {
	_, ok := r.providers[name]
	return ok
}

func (r *Registry) Names() []string {
	return append([]string(nil), r.names...)
}
