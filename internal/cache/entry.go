package cache

import (
	"encoding/json"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
)

// Entry is a cache entry: the complete chat.completion response and its origin. The prompt text is not stored separately (the key is a hash).
type Entry struct {
	Response  json.RawMessage `json:"response"`
	Provider  string          `json:"provider"`
	Model     string          `json:"model"`   // upstream model of the source target (name as in config)
	Version   string          `json:"version"` // model version observed at write time (§16.4)
	CreatedAt time.Time       `json:"created_at"`
}

// Decode parses the cached response.
func (e *Entry) Decode() (*openai.ChatCompletionResponse, error) {
	var r openai.ChatCompletionResponse
	if err := json.Unmarshal(e.Response, &r); err != nil {
		return nil, err
	}
	r.Raw = e.Response
	return &r, nil
}

// VersionOf is the model version a response represents: model + system_fingerprint (model only for upstreams without a fingerprint).
func VersionOf(model, fingerprint string) string {
	if fingerprint == "" {
		return model
	}
	return model + "|" + fingerprint
}

// cacheableFinish lists the finish_reason values that may be cached. Others such as content_filter are not cached: a filtered response shouldn't be returned repeatedly,
// and the filtering policy may change. length can be cached: max_tokens is in the key, so the same request would be truncated the same way anyway.
var cacheableFinish = map[string]bool{"stop": true, "length": true, "tool_calls": true}

// Cacheable reports whether a complete response may be written to the cache (DESIGN.md §16.6). Error responses and incomplete streams are excluded by the caller.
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
