// Package pricing 按目标配置的单价计算一次调用的成本（DESIGN.md §16.13）。
package pricing

import "github.com/Cloud-Eason/llm-gateway/internal/openai"

// Price 是每百万 token 的美元单价。推理 token 包含在 completion_tokens 中，按输出计价。
type Price struct {
	InputCacheHit  float64 // 命中上游 prompt 缓存的输入
	InputCacheMiss float64 // 其余输入
	Output         float64
}

// Zero 表示没有配置单价。
func (p Price) Zero() bool { return p == Price{} }

// Cost 返回一次调用的成本（美元）。上游没有返回缓存命中明细时，全部输入按未命中计价（偏高、保守）。
func (p Price) Cost(u *openai.Usage) float64 {
	if u == nil {
		return 0
	}
	hit := u.CachedPromptTokens()
	miss := u.PromptTokens - hit
	return (float64(hit)*p.InputCacheHit + float64(miss)*p.InputCacheMiss + float64(u.CompletionTokens)*p.Output) / 1e6
}
