// Package providertest 提供用于单元测试的可编排 Provider。
package providertest

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/provider"
)

// Fake 的行为完全由测试注入的函数决定。
type Fake struct {
	ProviderName string
	ChatFunc     func(ctx context.Context, req *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error)
	StreamFunc   func(ctx context.Context, req *openai.ChatCompletionRequest) (provider.Stream, error)
}

var _ provider.Provider = (*Fake)(nil)

func (f *Fake) Name() string { return f.ProviderName }

func (f *Fake) ChatCompletion(ctx context.Context, req *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
	if f.ChatFunc == nil {
		return nil, errors.New("providertest: ChatFunc not set")
	}
	return f.ChatFunc(ctx, req)
}

func (f *Fake) ChatCompletionStream(ctx context.Context, req *openai.ChatCompletionRequest) (provider.Stream, error) {
	if f.StreamFunc == nil {
		return nil, errors.New("providertest: StreamFunc not set")
	}
	return f.StreamFunc(ctx, req)
}

// Step 是脚本化流中的一步：等待 Delay 后返回 Chunk 或 Err。
type Step struct {
	Delay time.Duration
	Chunk *openai.ChatCompletionChunk
	Err   error
}

// ScriptedStream 按顺序执行 Step，等待期间响应 ctx 取消。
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

// ContentChunk 构造一个带文本增量的 chunk。
func ContentChunk(text string) *openai.ChatCompletionChunk {
	return &openai.ChatCompletionChunk{
		ID:      "chatcmpl-fake",
		Object:  "chat.completion.chunk",
		Model:   "up-model",
		Choices: []openai.ChunkChoice{{Delta: openai.Delta{Content: text}}},
	}
}

// UsageChunk 构造 include_usage 产生的尾部用量 chunk。
func UsageChunk(prompt, completion int) *openai.ChatCompletionChunk {
	return &openai.ChatCompletionChunk{
		ID:      "chatcmpl-fake",
		Object:  "chat.completion.chunk",
		Model:   "up-model",
		Choices: []openai.ChunkChoice{},
		Usage:   &openai.Usage{PromptTokens: prompt, CompletionTokens: completion, TotalTokens: prompt + completion},
	}
}
