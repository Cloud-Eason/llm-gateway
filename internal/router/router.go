// Package router 负责把对外的逻辑模型名（别名）解析为有序的上游目标列表。
//
// 例如 "chat-default" -> [deepseek/deepseek-chat, openai/gpt-4o-mini]。
// Phase 1 只使用第一个目标；Phase 4 的 fallback 会按顺序遍历 Targets。
package router

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Timeouts 是某个目标的分层超时。连接超时在 provider 的 Transport 里配置。
type Timeouts struct {
	TTFT  time.Duration // 从收到请求到第一个 chunk 的最长时间（仅流式）
	Idle  time.Duration // 相邻两个 chunk 之间的最长间隔（仅流式）
	Total time.Duration // 整个上游调用的最长时间
}

// Target 是一个具体的上游模型。
type Target struct {
	Provider string
	Model    string
	Timeouts Timeouts
	// Params 是调用该目标时注入的默认参数（只补客户端没有传的字段）。
	Params map[string]json.RawMessage
}

// Route 是一个逻辑模型别名及其 fallback 链。
type Route struct {
	Alias   string
	Targets []Target
	// MaxOutputTokens 是该别名的最大输出，用于 TPM 预扣；0 表示只用默认值。
	MaxOutputTokens int
	// DefaultMaxTokens 覆盖全局的 default_max_tokens；0 表示使用全局值。
	DefaultMaxTokens int
}

// Router 构建后只读，可并发访问。
type Router struct {
	routes map[string]Route
	names  []string
}

// New 校验并构建路由表。providerExists 用于检查目标引用的 provider 是否已注册。
func New(routes []Route, providerExists func(string) bool) (*Router, error) {
	r := &Router{routes: make(map[string]Route, len(routes))}
	var errs []error
	for _, rt := range routes {
		if rt.Alias == "" {
			errs = append(errs, errors.New("route alias must not be empty"))
			continue
		}
		if _, dup := r.routes[rt.Alias]; dup {
			errs = append(errs, fmt.Errorf("duplicate model alias %q", rt.Alias))
			continue
		}
		if len(rt.Targets) == 0 {
			errs = append(errs, fmt.Errorf("model alias %q has no targets", rt.Alias))
			continue
		}
		for _, t := range rt.Targets {
			if !providerExists(t.Provider) {
				errs = append(errs, fmt.Errorf("model alias %q references unknown provider %q", rt.Alias, t.Provider))
			}
		}
		r.routes[rt.Alias] = rt
		r.names = append(r.names, rt.Alias)
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return r, nil
}

// Resolve 返回别名对应的路由。
func (r *Router) Resolve(alias string) (Route, bool) {
	rt, ok := r.routes[alias]
	return rt, ok
}

// Models 按配置顺序返回所有别名。
func (r *Router) Models() []string {
	return append([]string(nil), r.names...)
}
