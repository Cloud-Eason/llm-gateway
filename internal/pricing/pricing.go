// Package pricing computes the cost of a call from the target's configured unit prices (DESIGN.md §16.13).
package pricing

import "github.com/Cloud-Eason/llm-gateway/internal/openai"

// Price is the USD price per million tokens. Reasoning tokens are included in completion_tokens and priced as output.
type Price struct {
	InputCacheHit  float64 // input that hit the upstream prompt cache
	InputCacheMiss float64 // all other input
	Output         float64
}

// Zero means no price is configured.
func (p Price) Zero() bool { return p == Price{} }

// Cost returns the cost of a call (USD). When upstream doesn't report a cache-hit breakdown, all input is priced as a miss (higher, conservative).
func (p Price) Cost(u *openai.Usage) float64 {
	if u == nil {
		return 0
	}
	hit := u.CachedPromptTokens()
	miss := u.PromptTokens - hit
	return (float64(hit)*p.InputCacheHit + float64(miss)*p.InputCacheMiss + float64(u.CompletionTokens)*p.Output) / 1e6
}
