// Package providertest provides a scriptable Provider for unit tests.
package providertest

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/provider"
)

// Fake's behavior is entirely defined by functions injected by the test. The upstream key used for each call is recorded in Keys().
type Fake struct {
	ProviderName string
	ChatFunc     func(ctx context.Context, req *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error)
	StreamFunc   func(ctx context.Context, req *openai.ChatCompletionRequest) (provider.Stream, error)

	mu   sync.Mutex
	keys []string
}

// Keys returns the upstream keys in call order.
func (f *Fake) Keys() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.keys...)
}

func (f *Fake) record(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.keys = append(f.keys, key)
}

var _ provider.Provider = (*Fake)(nil)

func (f *Fake) Name() string { return f.ProviderName }

func (f *Fake) ChatCompletion(ctx context.Context, apiKey string, req *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
	f.record(apiKey)
	if f.ChatFunc == nil {
		return nil, errors.New("providertest: ChatFunc not set")
	}
	return f.ChatFunc(ctx, req)
}

func (f *Fake) ChatCompletionStream(ctx context.Context, apiKey string, req *openai.ChatCompletionRequest) (provider.Stream, error) {
	f.record(apiKey)
	if f.StreamFunc == nil {
		return nil, errors.New("providertest: StreamFunc not set")
	}
	return f.StreamFunc(ctx, req)
}

// Step is one step of a scripted stream: after waiting Delay, return Chunk or Err.
type Step struct {
	Delay time.Duration
	Chunk *openai.ChatCompletionChunk
	Err   error
}

// ScriptedStream executes Steps in order, honoring ctx cancellation while waiting.
type ScriptedStream struct {
	ctx    context.Context
	steps  []Step
	next   int
	closed atomic.Bool
}

func NewScriptedStream(ctx context.Context, steps ...Step) *ScriptedStream {
	return &ScriptedStream{ctx: ctx, steps: steps}
}

func (s *ScriptedStream) Recv() (*openai.ChatCompletionChunk, error) {
	if s.next >= len(s.steps) {
		return nil, io.EOF
	}
	st := s.steps[s.next]
	s.next++
	if st.Delay > 0 {
		t := time.NewTimer(st.Delay)
		defer t.Stop()
		select {
		case <-s.ctx.Done():
			return nil, provider.FromContext("fake", s.ctx, s.ctx.Err())
		case <-t.C:
		}
	} else if err := s.ctx.Err(); err != nil {
		return nil, provider.FromContext("fake", s.ctx, err)
	}
	if st.Err != nil {
		return nil, st.Err
	}
	c := *st.Chunk
	if err := c.EnsureRaw(); err != nil {
		return nil, err
	}
	return &c, nil
}

func (s *ScriptedStream) Close() error {
	s.closed.Store(true)
	return nil
}

func (s *ScriptedStream) Closed() bool { return s.closed.Load() }

// ContentChunk builds a chunk carrying a text delta.
func ContentChunk(text string) *openai.ChatCompletionChunk {
	return &openai.ChatCompletionChunk{
		ID:      "chatcmpl-fake",
		Object:  "chat.completion.chunk",
		Model:   "up-model",
		Choices: []openai.ChunkChoice{{Delta: openai.Delta{Content: text}}},
	}
}

// UsageChunk builds the trailing usage chunk produced by include_usage.
func UsageChunk(prompt, completion int) *openai.ChatCompletionChunk {
	return &openai.ChatCompletionChunk{
		ID:      "chatcmpl-fake",
		Object:  "chat.completion.chunk",
		Model:   "up-model",
		Choices: []openai.ChunkChoice{},
		Usage:   &openai.Usage{PromptTokens: prompt, CompletionTokens: completion, TotalTokens: prompt + completion},
	}
}
