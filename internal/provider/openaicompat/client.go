// Package openaicompat 实现兼容 OpenAI Chat Completions 协议的上游适配器。
//
// DeepSeek、OpenAI 以及本项目的 mockllm 都使用同一套协议，区别只在 base_url、
// API Key 和少量响应字段（如 DeepSeek 的 reasoning_content、排队时的 ": keep-alive" 注释），
// 因此用一个适配器 + 不同配置覆盖它们，避免复制粘贴三份几乎一样的代码。
// 如果以后接入协议不同的厂商（如 Anthropic、Gemini），再新增独立适配器实现 provider.Provider。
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
	maxResponseBytes  = 32 << 20 // 非流式响应体上限
	maxErrorBodyBytes = 64 << 10
)

// Config 是单个 provider 实例的配置。
type Config struct {
	Name           string
	BaseURL        string // 例如 https://api.deepseek.com/v1，不含 /chat/completions
	APIKey         string // Phase 4 会替换为 Key 池
	ConnectTimeout time.Duration
	Headers        map[string]string
	// MaxIdleConnsPerHost 默认值只有 2，高并发下会导致大量连接反复建立/TIME_WAIT，必须调大。
	MaxIdleConnsPerHost int
}

// Client 实现 provider.Provider。
type Client struct {
	name     string
	endpoint string
	apiKey   string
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
		// 关闭透明 gzip：SSE 被压缩后，解压器可能攒够一个块才吐数据，增加首 token 延迟。
		DisableCompression: true,
	}
	return &Client{
		name:     cfg.Name,
		endpoint: strings.TrimRight(cfg.BaseURL, "/") + "/chat/completions",
		apiKey:   cfg.APIKey,
		headers:  cfg.Headers,
		// 刻意不设置 http.Client.Timeout：它会把整个响应体读取也算进去，直接掐断长流。
		// 超时统一由调用方通过 ctx 控制（总超时、TTFT 超时）。
		http: &http.Client{Transport: transport},
	}, nil
}

func (c *Client) Name() string { return c.name }

func (c *Client) ChatCompletion(ctx context.Context, req *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
	up := *req
	up.Stream = false
	up.StreamOptions = nil

	httpReq, err := c.newRequest(ctx, &up)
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

func (c *Client) ChatCompletionStream(ctx context.Context, req *openai.ChatCompletionRequest) (provider.Stream, error) {
	up := *req
	up.Stream = true
	// 总是向上游要用量：TPM 对账、计费都需要真实 usage。
	// 客户端没要的话，handler 会把这个尾部 chunk 吞掉，不改变客户端看到的协议。
	up.StreamOptions = &openai.StreamOptions{IncludeUsage: true}

	httpReq, err := c.newRequest(ctx, &up)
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

func (c *Client) newRequest(ctx context.Context, body *openai.ChatCompletionRequest) (*http.Request, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("marshal upstream request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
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
