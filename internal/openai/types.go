// Package openai 定义与 OpenAI Chat Completions API 兼容的请求/响应类型。
//
// 设计要点：
//   - 请求侧：网关只"理解"自己需要的字段（model、messages、stream、max_tokens 等），
//     其余字段（tools、response_format、logprobs……）放进 Extra 原样透传，
//     这样上游新增参数时网关不需要改代码。
//   - 响应侧：保留上游原始字节 Raw，写回客户端时直接使用；解析出的结构化字段
//     只用于网关自身（用量统计、TTFT、缓存），不会丢失 provider 特有字段
//     （例如 DeepSeek 的 reasoning_content）。
package openai

import (
	"encoding/json"
	"reflect"
	"strings"
)

// Message 是一条对话消息。Content 可能是字符串、内容分片数组或 null，因此保留原始 JSON。
type Message struct {
	Role       string          `json:"role"`
	Content    json.RawMessage `json:"content,omitempty"`
	Name       string          `json:"name,omitempty"`
	ToolCalls  json.RawMessage `json:"tool_calls,omitempty"`
	ToolCallID string          `json:"tool_call_id,omitempty"`

	// Extra 保存网关不认识的字段，序列化时原样写回。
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

// Text 返回消息中的纯文本部分（字符串 content 或 type=text 的分片拼接）。
// 后续阶段用于 token 估算、缓存 key 规范化和语义缓存 embedding。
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

// StreamOptions 对应 OpenAI 的 stream_options。
type StreamOptions struct {
	IncludeUsage bool `json:"include_usage"`
}

// ChatCompletionRequest 是 POST /v1/chat/completions 的请求体。
// 指针类型用于区分"未设置"和"零值"（temperature=0 是有意义的，后续精确缓存依赖它）。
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

	// Extra 保存网关不认识的字段（tools、response_format 等），原样透传给上游。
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

// WithModel 返回一个浅拷贝，只替换 model（逻辑别名 -> 上游真实模型名）。
// messages 与 Extra 共享底层数据，调用方必须把它们当作只读。
func (r *ChatCompletionRequest) WithModel(model string) *ChatCompletionRequest {
	c := *r
	c.Model = model
	return &c
}

// ReservedParams 是不允许通过默认参数注入的字段：它们由网关或客户端协议决定。
var ReservedParams = map[string]bool{"model": true, "messages": true, "stream": true, "stream_options": true}

// WithDefaults 返回补上默认参数的副本：只补请求中没有出现的顶层字段，客户端显式传入的值不被覆盖。
// 对网关不认识的字段（如 DeepSeek 的 thinking），显式传入的 null 也算“出现过”；
// 已知的指针字段（如 temperature）传 null 与不传无法区分，按未传处理。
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

// WithoutParams 返回删掉指定未知字段（Extra）后的副本，用于 targets[].drop_params。
// 只作用于网关不认识的字段：已知字段（temperature 等）是 OpenAI 协议的一部分，各家都支持。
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

// Usage 是上游返回的 token 用量。
type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`

	// 上游 prompt 缓存命中的输入 token：DeepSeek 用 prompt_cache_hit_tokens，OpenAI 用 prompt_tokens_details.cached_tokens。
	PromptCacheHitTokens  int `json:"prompt_cache_hit_tokens,omitempty"`
	PromptCacheMissTokens int `json:"prompt_cache_miss_tokens,omitempty"`
	PromptTokensDetails   *struct {
		CachedTokens int `json:"cached_tokens"`
	} `json:"prompt_tokens_details,omitempty"`
	// 推理 token 是 completion_tokens 的一部分（明细），按输出计价。
	CompletionTokensDetails *struct {
		ReasoningTokens int `json:"reasoning_tokens"`
	} `json:"completion_tokens_details,omitempty"`
}

// CachedPromptTokens 返回命中上游 prompt 缓存的输入 token 数；上游没有返回明细时为 0。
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

// Choice 是非流式响应中的一个候选。
type Choice struct {
	Index        int     `json:"index"`
	Message      Message `json:"message"`
	FinishReason string  `json:"finish_reason"`
}

// ChatCompletionResponse 是非流式响应。
type ChatCompletionResponse struct {
	ID                string   `json:"id"`
	Object            string   `json:"object"`
	Created           int64    `json:"created"`
	Model             string   `json:"model"`
	Choices           []Choice `json:"choices"`
	Usage             *Usage   `json:"usage,omitempty"`
	SystemFingerprint string   `json:"system_fingerprint,omitempty"`

	// Raw 是上游返回的原始 JSON，网关写回客户端时使用它。
	Raw json.RawMessage `json:"-"`
}

// EnsureRaw 在 Raw 为空时（例如 mock 构造的响应）用结构化字段生成它。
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

// Delta 是流式 chunk 中的增量内容。
type Delta struct {
	Role             string          `json:"role,omitempty"`
	Content          string          `json:"content,omitempty"`
	ReasoningContent string          `json:"reasoning_content,omitempty"`
	ToolCalls        json.RawMessage `json:"tool_calls,omitempty"`
}

// ChunkChoice 是流式 chunk 中的一个候选。
type ChunkChoice struct {
	Index        int     `json:"index"`
	Delta        Delta   `json:"delta"`
	FinishReason *string `json:"finish_reason"`
}

// ChatCompletionChunk 是 SSE 流中的一个事件。
// 开启 include_usage 后，最后一个 chunk 的 choices 为空数组、usage 有值。
type ChatCompletionChunk struct {
	ID                string        `json:"id"`
	Object            string        `json:"object"`
	Created           int64         `json:"created"`
	Model             string        `json:"model"`
	SystemFingerprint string        `json:"system_fingerprint,omitempty"`
	Choices           []ChunkChoice `json:"choices"`
	Usage             *Usage        `json:"usage,omitempty"`

	// Raw 是该事件 data 字段的原始 JSON。
	Raw json.RawMessage `json:"-"`
}

// EnsureRaw 在 Raw 为空时用结构化字段生成它。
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

// IsUsageOnly 表示这是 include_usage 产生的、只携带用量的尾部 chunk。
func (c *ChatCompletionChunk) IsUsageOnly() bool {
	return len(c.Choices) == 0 && c.Usage != nil
}

// Model / ModelList 对应 GET /v1/models。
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

// ---- 未知字段透传的辅助函数 ----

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

// marshalWithExtra 先序列化已知字段，再合并 Extra。已知字段优先（例如被改写过的 model）。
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
