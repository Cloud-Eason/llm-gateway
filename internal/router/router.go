// Package router resolves public logical model names (aliases) into ordered lists of upstream targets,
// and orchestrates a request's execution: capability matching, circuit breaking, key selection, retries, fallback (executor.go, DESIGN.md §14).
//
// For example "chat-default" -> [deepseek/deepseek-flash, openai/gpt-4o-mini].
package router

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/cache"
	"github.com/Cloud-Eason/llm-gateway/internal/pricing"
)

// Timeouts are a target's layered timeouts. The connect timeout is configured in the provider's Transport.
type Timeouts struct {
	TTFT  time.Duration // max time from receiving the request to the first chunk (streaming only)
	Idle  time.Duration // max gap between two consecutive chunks (streaming only)
	Total time.Duration // max time for the whole upstream call
}

// Target is a concrete upstream model.
type Target struct {
	Provider string
	Model    string
	Timeouts Timeouts
	// Params are default parameters injected when calling this target (only fields the client didn't send are filled in).
	Params map[string]json.RawMessage
	// Capabilities are what the target supports; empty means unrestricted. DropParams are fields removed before the call.
	Capabilities []string
	DropParams   []string
	// Price is the target's unit price (DESIGN.md §16.13).
	Price pricing.Price
}

// ID is the target's unique identifier (provider/model), used for circuit breakers, retry budgets, and metrics.
func (t Target) ID() string { return t.Provider + "/" + t.Model }

// Route is a logical model alias and its fallback chain.
type Route struct {
	Alias   string
	Targets []Target
	// MaxOutputTokens is the alias's maximum output, used for the TPM reservation; 0 means use only the default.
	MaxOutputTokens int
	// DefaultMaxTokens overrides the global default_max_tokens; 0 means use the global value.
	DefaultMaxTokens int
	// Cache is the alias's cache policy (DESIGN.md §16).
	Cache cache.Policy
	// Timeout is the timeout budget shared by the whole request (all attempts, backoff, fallback); 0 means the max of the targets' total timeouts.
	// The primary target's own total timeout should be smaller than this; otherwise if the primary hangs until its timeout there's no time left to fall back.
	Timeout time.Duration
}

// Router is read-only after construction and safe for concurrent access.
type Router struct {
	routes map[string]Route
	names  []string
}

// New validates and builds the routing table. providerExists checks whether a provider referenced by a target is registered.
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

// Resolve returns the route for an alias.
func (r *Router) Resolve(alias string) (Route, bool) {
	rt, ok := r.routes[alias]
	return rt, ok
}

// Models returns all aliases in configuration order.
func (r *Router) Models() []string {
	return append([]string(nil), r.names...)
}
