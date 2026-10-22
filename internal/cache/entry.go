package cache

import (
	"encoding/json"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
)

// Entry 是一条缓存：完整的 chat.completion 响应及其来源。不单独存储 prompt 原文（key 是哈希）。
type Entry struct {
	Response  json.RawMessage `json:"response"`
	Provider  string          `json:"provider"`
	Model     string          `json:"model"`   // 来源目标的上游模型（配置中的名字）
	Version   string          `json:"version"` // 写入时观测到的模型版本（§16.4）
	CreatedAt time.Time       `json:"created_at"`
}

// Decode 解析缓存的响应。
func (e *Entry) Decode() (*openai.ChatCompletionResponse, error) {
	var r openai.ChatCompletionResponse
	if err := json.Unmarshal(e.Response, &r); err != nil {
		return nil, err
	}
	r.Raw = e.Response
	return &r, nil
}

// VersionOf 是一个响应所代表的模型版本：model + system_fingerprint（没有 fingerprint 的上游只用 model）。
func VersionOf(model, fingerprint string) string {
	if fingerprint == "" {
		return model
	}
	return model + "|" + fingerprint
}

// cacheableFinish 是可以缓存的 finish_reason。content_filter 等其他值不缓存：被过滤的响应不应被重复返回，
// 过滤策略也可能变化。length 可以缓存：max_tokens 在 key 里，同样的请求本来就会被同样截断。
var cacheableFinish = map[string]bool{"stop": true, "length": true, "tool_calls": true}

// Cacheable 判断一个完整的响应能否写入缓存（DESIGN.md §16.6）。错误响应、不完整的流由调用方排除。
func Cacheable(r *openai.ChatCompletionResponse) bool {
	if r == nil || len(r.Choices) == 0 {
		return false
	}
	for _, c := range r.Choices {
		if !cacheableFinish[c.FinishReason] {
			return false
		}
	}
	return true
}
