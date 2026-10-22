package pricing_test

import (
	"encoding/json"
	"math"
	"testing"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/pricing"
)

func usage(t *testing.T, raw string) *openai.Usage {
	t.Helper()
	var u openai.Usage
	if err := json.Unmarshal([]byte(raw), &u); err != nil {
		t.Fatal(err)
	}
	return &u
}

func TestCost(t *testing.T) {
	p := pricing.Price{InputCacheHit: 0.1, InputCacheMiss: 1, Output: 2}
	cases := []struct {
		name string
		raw  string
		want float64
	}{
		// DeepSeek: 600 hit, 400 miss, 1000 output (700 of it reasoning, priced as output)
		{"deepseek", `{"prompt_tokens":1000,"completion_tokens":1000,"prompt_cache_hit_tokens":600,"prompt_cache_miss_tokens":400,"completion_tokens_details":{"reasoning_tokens":700}}`,
			(600*0.1 + 400*1 + 1000*2) / 1e6},
		{"openai", `{"prompt_tokens":1000,"completion_tokens":10,"prompt_tokens_details":{"cached_tokens":1000}}`, (1000*0.1 + 10*2) / 1e6},
		{"no breakdown: all input at the miss price", `{"prompt_tokens":1000,"completion_tokens":10}`, (1000*1 + 10*2) / 1e6},
	}
	for _, tc := range cases {
		if got := p.Cost(usage(t, tc.raw)); math.Abs(got-tc.want) > 1e-12 {
			t.Errorf("%s: cost = %g, want %g", tc.name, got, tc.want)
		}
	}
}
