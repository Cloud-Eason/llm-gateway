// Package api 实现对外的 OpenAI 兼容 HTTP 接口。
package api

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/observability"
	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/provider"
	"github.com/Cloud-Eason/llm-gateway/internal/router"
)

// 调试用响应头。Phase 4 增加 X-Gateway-Fallback，Phase 6 增加 X-Gateway-Cache。
const (
	HeaderProvider      = "X-Gateway-Provider"
	HeaderUpstreamModel = "X-Gateway-Upstream-Model"
)

// Options 是 API 层的依赖与参数。
type Options struct {
	Router             *router.Router
	Providers          *provider.Registry
	MaxBodyBytes       int64
	BodyReadTimeout    time.Duration
	StreamWriteTimeout time.Duration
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
	mux := http.NewServeMux()
	mux.Handle("POST /v1/chat/completions", &ChatHandler{opts: opts})
	mux.Handle("GET /v1/models", modelsHandler(opts.Router))
	return opts.Metrics.TrackInflight(mux)
}

func modelsHandler(rt *router.Router) http.Handler {
	created := time.Now().Unix()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Phase 2 起只返回当前 API Key 有权限的模型。
		list := openai.ModelList{Object: "list", Data: []openai.Model{}}
		for _, name := range rt.Models() {
			list.Data = append(list.Data, openai.Model{ID: name, Object: "model", Created: created, OwnedBy: "llm-gateway"})
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(list)
	})
}
