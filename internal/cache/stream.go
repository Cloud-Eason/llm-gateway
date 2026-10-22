package cache

import (
	"encoding/json"
	"slices"
	"strings"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
)

// Assembler assembles streaming chunks into a complete chat.completion response, used for writing the cache and handing results to singleflight waiters.
type Assembler struct {
	id, model, fingerprint string
	created                int64
	choices                map[int]*asmChoice
	usage                  *openai.Usage
}

type asmChoice struct {
	role, finish       string
	content, reasoning strings.Builder
	tools              map[int]*asmTool
}

type asmTool struct {
	ID, Type, Name string
	Args           strings.Builder
}

type toolDelta struct {
	Index    int    `json:"index"`
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

func NewAssembler() *Assembler { return &Assembler{choices: map[int]*asmChoice{}} }

// Add merges one chunk. Tool calls are merged by index: the first fragment carries id/type/name; later fragments only append arguments.
func (a *Assembler) Add(c *openai.ChatCompletionChunk) {
	if a.id == "" {
		a.id, a.model, a.created = c.ID, c.Model, c.Created
	}
	if c.SystemFingerprint != "" {
		a.fingerprint = c.SystemFingerprint
	}
	if c.Usage != nil {
		a.usage = c.Usage
	}
	for _, ch := range c.Choices {
		ac, ok := a.choices[ch.Index]
		if !ok {
			ac = &asmChoice{tools: map[int]*asmTool{}}
			a.choices[ch.Index] = ac
		}
		if ch.Delta.Role != "" {
			ac.role = ch.Delta.Role
		}
		ac.content.WriteString(ch.Delta.Content)
		ac.reasoning.WriteString(ch.Delta.ReasoningContent)
		if ch.FinishReason != nil && *ch.FinishReason != "" {
			ac.finish = *ch.FinishReason
		}
		var tds []toolDelta
		if len(ch.Delta.ToolCalls) > 0 && json.Unmarshal(ch.Delta.ToolCalls, &tds) == nil {
			for _, td := range tds {
				t, ok := ac.tools[td.Index]
				if !ok {
					t = &asmTool{}
					ac.tools[td.Index] = t
				}
				if td.ID != "" {
					t.ID = td.ID
				}
				if td.Type != "" {
					t.Type = td.Type
				}
				if td.Function.Name != "" {
					t.Name = td.Function.Name
				}
				t.Args.WriteString(td.Function.Arguments)
			}
		}
	}
}

// Response returns the assembled response (including Raw).
func (a *Assembler) Response() (*openai.ChatCompletionResponse, error) {
	resp := &openai.ChatCompletionResponse{ID: a.id, Object: "chat.completion", Created: a.created, Model: a.model,
		SystemFingerprint: a.fingerprint, Usage: a.usage}
	idx := make([]int, 0, len(a.choices))
	for i := range a.choices {
		idx = append(idx, i)
	}
	slices.Sort(idx)
	for _, i := range idx {
		ac := a.choices[i]
		msg := openai.Message{Role: cmpOr(ac.role, "assistant")}
		if s := ac.content.String(); s != "" || len(ac.tools) == 0 {
			msg.Content, _ = json.Marshal(s)
		}
		if r := ac.reasoning.String(); r != "" {
			b, _ := json.Marshal(r)
			msg.Extra = map[string]json.RawMessage{"reasoning_content": b}
		}
		if len(ac.tools) > 0 {
			var calls []map[string]any
			tidx := make([]int, 0, len(ac.tools))
			for ti := range ac.tools {
				tidx = append(tidx, ti)
			}
			slices.Sort(tidx)
			for _, ti := range tidx {
				t := ac.tools[ti]
				calls = append(calls, map[string]any{"id": t.ID, "type": cmpOr(t.Type, "function"),
					"function": map[string]string{"name": t.Name, "arguments": t.Args.String()}})
			}
			msg.ToolCalls, _ = json.Marshal(calls)
		}
		resp.Choices = append(resp.Choices, openai.Choice{Index: i, Message: msg, FinishReason: ac.finish})
	}
	raw, err := json.Marshal(resp)
	if err != nil {
		return nil, err
	}
	resp.Raw = raw
	return resp, nil
}

func cmpOr(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

// replayPiece is the length (in characters) of each content chunk during replay.
const replayPiece = 32

// Replay replays a cached complete response as SSE chunks (DESIGN.md §16.7): role → reasoning → content segments → tool calls → finish_reason,
// followed by a usage chunk if the client requested include_usage. Returns the content of each data field (excluding [DONE]).
func Replay(resp *openai.ChatCompletionResponse, id string, created int64, includeUsage bool) ([][]byte, error) {
	var out [][]byte
	emit := func(choices []map[string]any, usage *openai.Usage) error {
		c := map[string]any{"id": id, "object": "chat.completion.chunk", "created": created, "model": resp.Model, "choices": choices}
		if resp.SystemFingerprint != "" {
			c["system_fingerprint"] = resp.SystemFingerprint
		}
		if usage != nil {
			c["usage"] = usage
		}
		b, err := json.Marshal(c)
		out = append(out, b)
		return err
	}
	delta := func(index int, d map[string]any) []map[string]any {
		return []map[string]any{{"index": index, "delta": d, "finish_reason": nil}}
	}
	for _, ch := range resp.Choices {
		if err := emit(delta(ch.Index, map[string]any{"role": cmpOr(ch.Message.Role, "assistant"), "content": ""}), nil); err != nil {
			return nil, err
		}
		if raw, ok := ch.Message.Extra["reasoning_content"]; ok {
			var r string
			if json.Unmarshal(raw, &r) == nil {
				for _, piece := range split(r) {
					if err := emit(delta(ch.Index, map[string]any{"reasoning_content": piece}), nil); err != nil {
						return nil, err
					}
				}
			}
		}
		for _, piece := range split(ch.Message.Text()) {
			if err := emit(delta(ch.Index, map[string]any{"content": piece}), nil); err != nil {
				return nil, err
			}
		}
		if len(ch.Message.ToolCalls) > 0 {
			var calls []map[string]any
			if err := json.Unmarshal(ch.Message.ToolCalls, &calls); err != nil {
				return nil, err
			}
			for i := range calls {
				calls[i]["index"] = i // streaming tool-call fragments need an index
			}
			if err := emit(delta(ch.Index, map[string]any{"tool_calls": calls}), nil); err != nil {
				return nil, err
			}
		}
		if err := emit([]map[string]any{{"index": ch.Index, "delta": map[string]any{}, "finish_reason": ch.FinishReason}}, nil); err != nil {
			return nil, err
		}
	}
	if includeUsage && resp.Usage != nil {
		if err := emit([]map[string]any{}, resp.Usage); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func split(s string) []string {
	r := []rune(s)
	var out []string
	for len(r) > 0 {
		n := min(replayPiece, len(r))
		out = append(out, string(r[:n]))
		r = r[n:]
	}
	return out
}

// Rewrite replaces id and created for a non-streaming hit, so clients that dedupe by id don't treat two requests as one.
func Rewrite(raw json.RawMessage, id string, created int64) (json.RawMessage, error) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	m["id"], _ = json.Marshal(id)
	m["created"], _ = json.Marshal(created)
	return json.Marshal(m)
}
