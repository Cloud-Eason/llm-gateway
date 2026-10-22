// Package openai defines request/response types compatible with the OpenAI Chat Completions API.
//
// Design notes:
//   - Request side: the gateway only "understands" the fields it needs (model, messages, stream, max_tokens, etc.);
//     all other fields (tools, response_format, logprobs, ...) go into Extra and pass through unchanged,
//     so new upstream parameters require no gateway code changes.
//   - Response side: the raw upstream bytes are kept in Raw and written back to the client as-is; the parsed
//     fields are only for the gateway itself (usage accounting, TTFT, caching), so provider-specific fields
//     (e.g. DeepSeek's reasoning_content) are never lost.
package openai

import (
	"encoding/json"
	"reflect"
	"strings"
)

// Message is a chat message. Content may be a string, an array of content parts, or null, so the raw JSON is kept.
type Message struct {
	Role       string          `json:"role"`
	Content    json.RawMessage `json:"content,omitempty"`
	Name       string          `json:"name,omitempty"`
	ToolCalls  json.RawMessage `json:"tool_calls,omitempty"`
	ToolCallID string          `json:"tool_call_id,omitempty"`

	// Extra holds fields the gateway does not recognize; they are written back unchanged on serialization.
	Extra map[string]json.RawMessage `json:"-"`
}

func (m *Message) UnmarshalJSON(data []byte) error {
	type alias Message
	var a alias
	if err := json.Unmarshal(data, &a); err != nil {
		return err
	}
	extra, err := extractExtra(data, messageKeys)
	if err != nil {
		return err
	}
	*m = Message(a)
	m.Extra = extra
	return nil
}

func (m Message) MarshalJSON() ([]byte, error) {
	type alias Message
	return marshalWithExtra(alias(m), m.Extra)
}

// Text returns the plain-text part of the message (a string content, or the concatenation of type=text parts).
// Used for token estimation, cache key normalization and semantic-cache embeddings.
func (m Message) Text() string {
	if len(m.Content) == 0 || string(m.Content) == "null" {
		return ""
	}
	var s string
	if err := json.Unmarshal(m.Content, &s); err == nil {
		return s
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(m.Content, &parts); err == nil {
		var b strings.Builder
		for _, p := range parts {
			if p.Type == "text" {
				b.WriteString(p.Text)
			}
		}
		return b.String()
	}
	return ""
}

// StreamOptions corresponds to OpenAI's stream_options.
type StreamOptions struct {
	IncludeUsage bool `json:"include_usage"`
}

// ChatCompletionRequest is the request body of POST /v1/chat/completions.
// Pointer types distinguish "unset" from "zero value" (temperature=0 is meaningful; the exact cache depends on it).
type ChatCompletionRequest struct {
	Model               string         `json:"model"`
	Messages            []Message      `json:"messages"`
	Stream              bool           `json:"stream,omitempty"`
	StreamOptions       *StreamOptions `json:"stream_options,omitempty"`
	MaxTokens           *int           `json:"max_tokens,omitempty"`
	MaxCompletionTokens *int           `json:"max_completion_tokens,omitempty"`
	Temperature         *float64       `json:"temperature,omitempty"`
	TopP                *float64       `json:"top_p,omitempty"`
	User                string         `json:"user,omitempty"`

	// Extra holds fields the gateway does not recognize (tools, response_format, etc.), passed through to the upstream unchanged.
	Extra map[string]json.RawMessage `json:"-"`
}

func (r *ChatCompletionRequest) UnmarshalJSON(data []byte) error {
	type alias ChatCompletionRequest
	var a alias
	if err := json.Unmarshal(data, &a); err != nil {
		return err
	}
	extra, err := extractExtra(data, chatRequestKeys)
	if err != nil {
		return err
	}
	*r = ChatCompletionRequest(a)
	r.Extra = extra
	return nil
}

func (r ChatCompletionRequest) MarshalJSON() ([]byte, error) {
	type alias ChatCompletionRequest
	return marshalWithExtra(alias(r), r.Extra)
}

// WithModel returns a shallow copy with only model replaced (logical alias -> actual upstream model name).
// messages and Extra share underlying data; callers must treat them as read-only.
func (r *ChatCompletionRequest) WithModel(model string) *ChatCompletionRequest {
	c := *r
	c.Model = model
	return &c
}

// ReservedParams are fields that cannot be injected via default params: they are determined by the gateway or the client protocol.
var ReservedParams = map[string]bool{"model": true, "messages": true, "stream": true, "stream_options": true}

// WithDefaults returns a copy with default params filled in: only top-level fields absent from the request are added; values the client sent explicitly are never overwritten.
// For fields the gateway does not recognize (e.g. DeepSeek's thinking), an explicit null also counts as "present";
// for known pointer fields (e.g. temperature), sending null is indistinguishable from omitting it and is treated as absent.
func (r *ChatCompletionRequest) WithDefaults(defaults map[string]json.RawMessage) (*ChatCompletionRequest, error) {
	if len(defaults) == 0 {
		return r, nil
	}
	b, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	changed := false
	for k, v := range defaults {
		if _, present := m[k]; !present && !ReservedParams[k] {
			m[k] = v
			changed = true
		}
	}
	if !changed {
		return r, nil
	}
	if b, err = json.Marshal(m); err != nil {
		return nil, err
	}
	var out ChatCompletionRequest
	if err := json.Unmarshal(b, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// WithoutParams returns a copy with the given unknown fields (Extra) removed; used by targets[].drop_params.
// It only affects fields the gateway does not recognize: known fields (temperature, etc.) are part of the OpenAI protocol and supported by every vendor.
func (r *ChatCompletionRequest) WithoutParams(names []string) *ChatCompletionRequest {
	drop := false
	for _, n := range names {
		if _, ok := r.Extra[n]; ok {
			drop = true
			break
		}
	}
	if !drop {
		return r
	}
	c := *r
	c.Extra = make(map[string]json.RawMessage, len(r.Extra))
	for k, v := range r.Extra {
		c.Extra[k] = v
	}
	for _, n := range names {
		delete(c.Extra, n)
	}
	return &c
}

// Usage is the token usage returned by the upstream.
type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`

	// Input tokens that hit the upstream prompt cache: DeepSeek uses prompt_cache_hit_tokens, OpenAI uses prompt_tokens_details.cached_tokens.
	PromptCacheHitTokens  int `json:"prompt_cache_hit_tokens,omitempty"`
	PromptCacheMissTokens int `json:"prompt_cache_miss_tokens,omitempty"`
	PromptTokensDetails   *struct {
		CachedTokens int `json:"cached_tokens"`
	} `json:"prompt_tokens_details,omitempty"`
	// Reasoning tokens are part of completion_tokens (a breakdown) and are billed as output.
	CompletionTokensDetails *struct {
		ReasoningTokens int `json:"reasoning_tokens"`
	} `json:"completion_tokens_details,omitempty"`
}

// CachedPromptTokens returns the number of input tokens that hit the upstream prompt cache; 0 when the upstream returns no breakdown.
func (u *Usage) CachedPromptTokens() int {
	switch {
	case u == nil:
		return 0
	case u.PromptCacheHitTokens > 0:
		return min(u.PromptCacheHitTokens, u.PromptTokens)
	case u.PromptTokensDetails != nil:
		return min(u.PromptTokensDetails.CachedTokens, u.PromptTokens)
	}
	return 0
}

// Choice is one choice in a non-streaming response.
type Choice struct {
	Index        int     `json:"index"`
	Message      Message `json:"message"`
	FinishReason string  `json:"finish_reason"`
}

// ChatCompletionResponse is a non-streaming response.
type ChatCompletionResponse struct {
	ID                string   `json:"id"`
	Object            string   `json:"object"`
	Created           int64    `json:"created"`
	Model             string   `json:"model"`
	Choices           []Choice `json:"choices"`
	Usage             *Usage   `json:"usage,omitempty"`
	SystemFingerprint string   `json:"system_fingerprint,omitempty"`

	// Raw is the raw JSON returned by the upstream; the gateway writes it back to the client.
	Raw json.RawMessage `json:"-"`
}

// EnsureRaw builds Raw from the structured fields when it is empty (e.g. responses constructed by the mock).
func (c *ChatCompletionResponse) EnsureRaw() error {
	if len(c.Raw) > 0 {
		return nil
	}
	b, err := json.Marshal(c)
	if err != nil {
		return err
	}
	c.Raw = b
	return nil
}

// Delta is the incremental content in a streaming chunk.
type Delta struct {
	Role             string          `json:"role,omitempty"`
	Content          string          `json:"content,omitempty"`
	ReasoningContent string          `json:"reasoning_content,omitempty"`
	ToolCalls        json.RawMessage `json:"tool_calls,omitempty"`
}

// ChunkChoice is one choice in a streaming chunk.
type ChunkChoice struct {
	Index        int     `json:"index"`
	Delta        Delta   `json:"delta"`
	FinishReason *string `json:"finish_reason"`
}

// ChatCompletionChunk is one event in the SSE stream.
// With include_usage enabled, the last chunk has an empty choices array and a non-null usage.
type ChatCompletionChunk struct {
	ID                string        `json:"id"`
	Object            string        `json:"object"`
	Created           int64         `json:"created"`
	Model             string        `json:"model"`
	SystemFingerprint string        `json:"system_fingerprint,omitempty"`
	Choices           []ChunkChoice `json:"choices"`
	Usage             *Usage        `json:"usage,omitempty"`

	// Raw is the raw JSON of the event's data field.
	Raw json.RawMessage `json:"-"`
}

// EnsureRaw builds Raw from the structured fields when it is empty.
func (c *ChatCompletionChunk) EnsureRaw() error {
	if len(c.Raw) > 0 {
		return nil
	}
	b, err := json.Marshal(c)
	if err != nil {
		return err
	}
	c.Raw = b
	return nil
}

// IsUsageOnly reports whether this is the trailing usage-only chunk produced by include_usage.
func (c *ChatCompletionChunk) IsUsageOnly() bool {
	return len(c.Choices) == 0 && c.Usage != nil
}

// Model / ModelList correspond to GET /v1/models.
type Model struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	Created int64  `json:"created"`
	OwnedBy string `json:"owned_by"`
}

type ModelList struct {
	Object string  `json:"object"`
	Data   []Model `json:"data"`
}

// ---- helpers for passing unknown fields through ----

var (
	messageKeys     = jsonFieldNames(reflect.TypeOf(Message{}))
	chatRequestKeys = jsonFieldNames(reflect.TypeOf(ChatCompletionRequest{}))
)

func jsonFieldNames(t reflect.Type) map[string]struct{} {
	out := make(map[string]struct{}, t.NumField())
	for i := 0; i < t.NumField(); i++ {
		name, _, _ := strings.Cut(t.Field(i).Tag.Get("json"), ",")
		if name == "" || name == "-" {
			continue
		}
		out[name] = struct{}{}
	}
	return out
}

func extractExtra(data []byte, known map[string]struct{}) (map[string]json.RawMessage, error) {
	var all map[string]json.RawMessage
	if err := json.Unmarshal(data, &all); err != nil {
		return nil, err
	}
	for k := range all {
		if _, ok := known[k]; ok {
			delete(all, k)
		}
	}
	if len(all) == 0 {
		return nil, nil
	}
	return all, nil
}

// marshalWithExtra serializes the known fields first, then merges Extra. Known fields take precedence (e.g. a rewritten model).
func marshalWithExtra(v any, extra map[string]json.RawMessage) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil || len(extra) == 0 {
		return b, err
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	for k, val := range extra {
		if _, exists := m[k]; !exists {
			m[k] = val
		}
	}
	return json.Marshal(m)
}
