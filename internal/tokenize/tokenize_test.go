package tokenize_test

import (
	"testing"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/tokenize"
)

func TestPromptEstimate(t *testing.T) {
	e, err := tokenize.New()
	if err != nil {
		t.Fatal(err)
	}
	if n := e.Count("hello world"); n != 2 {
		t.Errorf("Count(hello world) = %d, want 2", n)
	}
	if n := e.Count("你好，世界"); n < 2 {
		t.Errorf("Chinese text should produce tokens, got %d", n)
	}
	msgs := []openai.Message{
		{Role: "system", Content: []byte(`"You are helpful."`)},
		{Role: "user", Content: []byte(`[{"type":"text","text":"hello world"},{"type":"image_url","image_url":{"url":"x"}}]`)},
	}
	// 3 (reply priming) + 2×3 (per message) + system(1) + "You are helpful."(4) + user(1) + "hello world"(2)
	if got := e.Prompt(msgs); got != 3+6+1+4+1+2 {
		t.Errorf("Prompt = %d, want %d", got, 3+6+1+4+1+2)
	}
}
