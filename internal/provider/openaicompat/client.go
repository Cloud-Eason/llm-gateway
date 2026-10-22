// Package openaicompat implements an upstream adapter for the OpenAI Chat Completions protocol.
//
// DeepSeek, OpenAI and this project's mockllm all speak the same protocol and differ only in base_url,
// API key and a few response fields (e.g. DeepSeek's reasoning_content and the ": keep-alive" comments it sends while queuing),
// so one adapter plus different configs covers them all, instead of three near-identical copies.
// Vendors with a different protocol (e.g. Anthropic, Gemini) would get their own adapter implementing provider.Provider.
package openaicompat

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/provider"
)

const (
	maxResponseBytes  = 32 << 20 // cap on non-streaming response bodies
	maxErrorBodyBytes = 64 << 10
)

// Config is the configuration of a single provider instance.
type Config struct {
	Name           string
	BaseURL        string // e.g. https://api.deepseek.com/v1, without /chat/completions
	ConnectTimeout time.Duration
	Headers        map[string]string
	// MaxIdleConnsPerHost defaults to only 2, which causes heavy connection churn/TIME_WAIT under high concurrency; it must be raised.
	MaxIdleConnsPerHost int
}

// Client implements provider.Provider.
type Client struct {
	name     string
	endpoint string
	headers  map[string]string
	http     *http.Client
}

var _ provider.Provider = (*Client)(nil)

func New(cfg Config) (*Client, error) {
	if cfg.Name == "" {
		return nil, errors.New("openaicompat: name is required")
	}
	u, err := url.Parse(cfg.BaseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("openaicompat: invalid base_url %q", cfg.BaseURL)
	}
	if cfg.ConnectTimeout <= 0 {
		cfg.ConnectTimeout = 5 * time.Second
	}
	if cfg.MaxIdleConnsPerHost <= 0 {
		cfg.MaxIdleConnsPerHost = 256
	}
	dialer := &net.Dialer{Timeout: cfg.ConnectTimeout, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          4 * cfg.MaxIdleConnsPerHost,
		MaxIdleConnsPerHost:   cfg.MaxIdleConnsPerHost,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   cfg.ConnectTimeout,
		ExpectContinueTimeout: time.Second,
		// Disable transparent gzip: with compressed SSE, the decompressor may wait for a full block before emitting data, adding first-token latency.
		DisableCompression: true,
	}
	return &Client{
		name:     cfg.Name,
		endpoint: strings.TrimRight(cfg.BaseURL, "/") + "/chat/completions",
		headers:  cfg.Headers,
		// http.Client.Timeout is deliberately unset: it also covers reading the whole response body and would cut long streams.
		// Timeouts are controlled by the caller via ctx (total timeout, TTFT timeout).
		http: &http.Client{Transport: transport},
	}, nil
}

func (c *Client) Name() string { return c.name }

func (c *Client) ChatCompletion(ctx context.Context, apiKey string, req *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
	up := *req
	up.Stream = false
	up.StreamOptions = nil

	httpReq, err := c.newRequest(ctx, apiKey, &up)
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Do(httpReq)
	if err != nil {
		return nil, c.transportError(ctx, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, c.statusError(resp)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return nil, c.transportError(ctx, err)
	}
	var out openai.ChatCompletionResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, &provider.UpstreamError{Provider: c.name, Kind: provider.KindProtocol, Message: "invalid JSON response", Err: err}
	}
	out.Raw = body
	return &out, nil
}

func (c *Client) ChatCompletionStream(ctx context.Context, apiKey string, req *openai.ChatCompletionRequest) (provider.Stream, error) {
	up := *req
	up.Stream = true
	// Always request usage from the upstream: TPM settlement and billing need the real usage.
	// If the client did not ask for it, the handler swallows this trailing chunk, so the protocol the client sees is unchanged.
	up.StreamOptions = &openai.StreamOptions{IncludeUsage: true}

	httpReq, err := c.newRequest(ctx, apiKey, &up)
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Accept", "text/event-stream")

	resp, err := c.http.Do(httpReq)
	if err != nil {
		return nil, c.transportError(ctx, err)
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		return nil, c.statusError(resp)
	}
	return newSSEStream(ctx, c.name, resp.Body), nil
}

func (c *Client) newRequest(ctx context.Context, apiKey string, body *openai.ChatCompletionRequest) (*http.Request, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("marshal upstream request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKey)
	for k, v := range c.headers {
		req.Header.Set(k, v)
	}
	return req, nil
}

func (c *Client) transportError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return provider.FromContext(c.name, ctx, err)
	}
	kind := provider.KindConnection
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		kind = provider.KindTimeout
	}
	return &provider.UpstreamError{Provider: c.name, Kind: kind, Err: err}
}

func (c *Client) statusError(resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
	msg := strings.TrimSpace(string(body))
	var er openai.ErrorResponse
	if json.Unmarshal(body, &er) == nil && er.Error.Message != "" {
		msg = er.Error.Message
	}
	return &provider.UpstreamError{
		Provider:   c.name,
		Kind:       provider.ClassifyStatus(resp.StatusCode),
		StatusCode: resp.StatusCode,
		Message:    msg,
		RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
	}
}

func parseRetryAfter(v string) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	if s, err := strconv.Atoi(v); err == nil && s >= 0 {
		return time.Duration(s) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := time.Until(t); d > 0 {
			return d
		}
	}
	return 0
}
