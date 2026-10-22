// Package api 实现对外的 OpenAI 兼容 HTTP 接口。
package api

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/auth"
	"github.com/Cloud-Eason/llm-gateway/internal/cache"
	"github.com/Cloud-Eason/llm-gateway/internal/observability"
	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/ratelimit"
	"github.com/Cloud-Eason/llm-gateway/internal/router"
	"github.com/Cloud-Eason/llm-gateway/internal/tokenize"
)

// 调试用响应头。Phase 6 增加 X-Gateway-Cache。
const (
	HeaderProvider      = "X-Gateway-Provider"       // 最终服务的 provider
	HeaderUpstreamModel = "X-Gateway-Upstream-Model" // 最终服务的上游模型
	HeaderFallback      = "X-Gateway-Fallback"       // 由别名的非首选目标服务时为 1
	HeaderAttempts      = "X-Gateway-Attempts"       // 每次尝试与跳过的记录（只含 key id）
)

// Options 是 API 层的依赖与参数。
type Options struct {
	// Authenticate 是认证中间件，必须把 *auth.Principal 放进 context。必填：
	// 不存在“关闭认证”的模式，handler 在 context 里拿不到 Principal 时拒绝请求（fail closed）。
	Authenticate func(http.Handler) http.Handler
	// Reserve、Estimator、Executor 同样必填（限流不存在关闭模式）。
	Reserve          ReserveFunc
	Estimator        *tokenize.Estimator
	DefaultMaxTokens int
	Router           *router.Router
	// Executor 编排上游调用：能力匹配、熔断、选 key、上游名额、重试、fallback。
	Executor *router.Executor
	// Cache 为 nil 时不使用响应缓存；非 nil 时 ReserveRequest 必填（命中的请求只扣 RPM）。
	Cache              *cache.Cache
	ReserveRequest     func(ctx context.Context, keyID string, lim ratelimit.Limits) ratelimit.Decision
	MaxBodyBytes       int64
	BodyReadTimeout    time.Duration
	StreamWriteTimeout time.Duration
	// ExposeAttempts 为 true 时在响应中返回 X-Gateway-Attempts；无论如何都会写进访问日志。
	ExposeAttempts bool
	// Metrics 为 nil 时使用一个不对外暴露的实例（方便测试）。
	Metrics *observability.Metrics
}

// NewHandler 返回挂载了所有 /v1 路由的 handler。
// 使用 Go 1.22 标准库 ServeMux 的 "METHOD /path/{param}" 路由，不引入 chi/gin：
// 路由需求很简单，少一个依赖就少一个需要解释和升级的东西；中间件用普通函数组合即可。
func NewHandler(opts Options) http.Handler {
	if opts.MaxBodyBytes <= 0 {
		opts.MaxBodyBytes = 10 << 20
	}
	if opts.Metrics == nil {
		opts.Metrics = observability.NewMetrics()
	}
	if opts.Authenticate == nil || opts.Reserve == nil || opts.Estimator == nil || opts.Executor == nil {
		panic("api: Authenticate, Reserve, Estimator and Executor are required")
	}
	if opts.Cache != nil && opts.ReserveRequest == nil {
		panic("api: ReserveRequest is required when Cache is set")
	}
	if opts.DefaultMaxTokens <= 0 {
		opts.DefaultMaxTokens = 4096
	}
	mux := http.NewServeMux()
	mux.Handle("POST /v1/chat/completions", &ChatHandler{opts: opts})
	mux.Handle("GET /v1/models", modelsHandler(opts.Router))
	return opts.Metrics.TrackInflight(opts.Authenticate(mux))
}

func modelsHandler(rt *router.Router) http.Handler {
	created := time.Now().Unix()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := principalOrFail(w, r)
		if p == nil {
			return
		}
		// 只返回当前 key 有权限、且当前可用的别名。
		list := openai.ModelList{Object: "list", Data: []openai.Model{}}
		for _, name := range rt.Models() {
			if p.CanUse(name) {
				list.Data = append(list.Data, openai.Model{ID: name, Object: "model", Created: created, OwnedBy: "llm-gateway"})
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(list)
	})
}

// principalOrFail 取出认证结果；没有时说明路由没有挂认证中间件，按服务端错误拒绝。
func principalOrFail(w http.ResponseWriter, r *http.Request) *auth.Principal {
	p := auth.PrincipalFrom(r.Context())
	if p == nil {
		openai.WriteError(w, openai.NewHTTPError(http.StatusInternalServerError, openai.ErrTypeAPI, "internal_error", "Request was not authenticated"))
	}
	return p
}
