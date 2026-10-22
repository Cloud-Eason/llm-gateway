// Package provider 定义上游 LLM 提供商的抽象。
//
// 网关核心逻辑（路由、熔断、重试、fallback、缓存）只依赖 Provider 接口，
// 不关心具体是 DeepSeek、OpenAI 还是 Mock。
package provider

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
)

// Provider 是一个上游 LLM 提供商。实现必须是并发安全的。
type Provider interface {
	// Name 是配置中的 provider 名称，例如 "deepseek"。
	Name() string
	// ChatCompletion 发起非流式请求。req.Model 已经是上游真实模型名；apiKey 由 Key 池为每次调用选出。
	ChatCompletion(ctx context.Context, apiKey string, req *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error)
	// ChatCompletionStream 发起流式请求，返回时上游已经返回 200 响应头。
	// ctx 取消时，实现必须中断上游连接。
	ChatCompletionStream(ctx context.Context, apiKey string, req *openai.ChatCompletionRequest) (Stream, error)
}

// Stream 是一个拉取式（pull-based）的 chunk 迭代器。
//
// 选择迭代器而不是 channel 的原因：
//   - 天然背压：客户端写得慢，网关就读得慢，上游 TCP 窗口随之收紧，不会在内存里堆积 chunk；
//   - 没有额外 goroutine，不存在"消费者提前退出导致生产者 goroutine 泄漏"的问题；
//   - 错误与数据走同一个返回值，语义清晰。
type Stream interface {
	// Recv 返回下一个 chunk；流正常结束时返回 io.EOF。
	Recv() (*openai.ChatCompletionChunk, error)
	// Close 释放底层连接，可重复调用。
	Close() error
}

// ErrorKind 是上游错误的分类。后续阶段的决策都基于它：
//   - 重试：只重试 Server / Timeout / Connection
//   - Key 冷却：Auth / Quota / RateLimited
//   - 熔断统计：Server / Timeout / Connection 计为失败，BadRequest 不计（是客户端的问题）
type ErrorKind int

const (
	KindUnknown     ErrorKind = iota
	KindBadRequest            // 400/404/422：请求本身有问题，不重试，原样告诉客户端
	KindAuth                  // 401/403：上游 Key 无效
	KindQuota                 // 402：余额不足（DeepSeek 用 402 表示 Insufficient Balance）
	KindRateLimited           // 429：上游限流
	KindServer                // 5xx 或流中途的 error 事件
	KindTimeout               // 连接/读取超时、总超时
	KindConnection            // 连接失败、连接被重置、流被意外截断
	KindProtocol              // 响应无法解析
	KindCanceled              // 调用方取消（客户端断开、TTFT 超时等）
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

// UpstreamError 是所有 Provider 实现返回的统一错误类型。
type UpstreamError struct {
	Provider   string
	Kind       ErrorKind
	StatusCode int // 非 HTTP 错误时为 0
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

// Retryable 表示换一次尝试（同一或其他 Key/provider）有可能成功。
func (e *UpstreamError) Retryable() bool {
	switch e.Kind {
	case KindServer, KindTimeout, KindConnection:
		return true
	default:
		return false
	}
}

// ClassifyStatus 把上游 HTTP 状态码映射为错误分类。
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

// FromContext 把 context 取消/超时包装成 UpstreamError。
// 具体原因（客户端断开、TTFT 超时还是总超时）由调用方通过 context.Cause 判断。
func FromContext(providerName string, ctx context.Context, err error) *UpstreamError {
	kind := KindCanceled
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		kind = KindTimeout
	}
	return &UpstreamError{Provider: providerName, Kind: kind, Err: err}
}

// Registry 按名称管理 Provider。构建后只读，可并发访问。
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
