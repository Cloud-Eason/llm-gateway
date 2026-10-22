// Command thinkprobe compares streaming latency and usage for DeepSeek with thinking mode enabled vs. disabled (DESIGN.md §13.1):
// time to first chunk, time to first content (non-reasoning) chunk, completion_tokens and the reasoning tokens within them.
//
//	set -a; source .env; set +a; go run ./tools/thinkprobe
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"
)

var prompts = []string{
	"用一句话解释什么是令牌桶限流。",
	"A bat and a ball cost $1.10 in total. The bat costs $1.00 more than the ball. How much does the ball cost?",
	"一个水池有进水管和出水管，单开进水管 6 小时注满，单开出水管 8 小时放空。两管同时打开，几小时注满？",
}

type result struct {
	firstChunk, firstContent, total time.Duration
	completion, reasoning           int
	model                           string
}

func main() {
	baseURL := flag.String("base-url", "https://api.deepseek.com", "OpenAI-compatible base URL")
	model := flag.String("model", "deepseek-flash", "upstream model")
	maxTokens := flag.Int("max-tokens", 2048, "max_tokens per request")
	flag.Parse()
	key := os.Getenv("DEEPSEEK_API_KEY")
	if key == "" {
		fmt.Fprintln(os.Stderr, "thinkprobe: DEEPSEEK_API_KEY is not set")
		os.Exit(1)
	}
	fmt.Printf("# DeepSeek thinking-mode probe (%s, max_tokens=%d, %s)\n\n", *model, *maxTokens, time.Now().UTC().Format(time.RFC3339))
	fmt.Println("| # | thinking | first chunk | first content chunk | total time | completion_tokens | of which reasoning | model |")
	fmt.Println("|---|---|---:|---:|---:|---:|---:|---|")
	for i, p := range prompts {
		for _, mode := range []string{"disabled", "enabled"} {
			r, err := probe(strings.TrimRight(*baseURL, "/"), key, *model, mode, p, *maxTokens)
			if err != nil {
				fmt.Fprintln(os.Stderr, "thinkprobe:", strings.ReplaceAll(err.Error(), key, "[REDACTED]"))
				os.Exit(1)
			}
			fmt.Printf("| %d | %s | %s | %s | %s | %d | %d | %s |\n", i+1, mode, ms(r.firstChunk), ms(r.firstContent), ms(r.total), r.completion, r.reasoning, r.model)
		}
	}
}

func ms(d time.Duration) string { return fmt.Sprintf("%dms", d.Milliseconds()) }

func probe(baseURL, key, model, thinking, prompt string, maxTokens int) (result, error) {
	body, _ := json.Marshal(map[string]any{
		"model": model, "stream": true, "max_tokens": maxTokens,
		"stream_options": map[string]bool{"include_usage": true},
		"thinking":       map[string]string{"type": thinking},
		"messages":       []map[string]string{{"role": "user", "content": prompt}},
	})
	req, _ := http.NewRequest(http.MethodPost, baseURL+"/chat/completions", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	start := time.Now()
	resp, err := (&http.Client{Timeout: 5 * time.Minute}).Do(req)
	if err != nil {
		return result{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var b bytes.Buffer
		_, _ = b.ReadFrom(resp.Body)
		return result{}, fmt.Errorf("status %d: %s", resp.StatusCode, b.String())
	}
	var r result
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		data, ok := strings.CutPrefix(sc.Text(), "data: ")
		if !ok || data == "[DONE]" {
			continue
		}
		var chunk struct {
			Model   string `json:"model"`
			Choices []struct {
				Delta struct {
					Content          string `json:"content"`
					ReasoningContent string `json:"reasoning_content"`
				} `json:"delta"`
			} `json:"choices"`
			Usage *struct {
				CompletionTokens        int `json:"completion_tokens"`
				CompletionTokensDetails *struct {
					ReasoningTokens int `json:"reasoning_tokens"`
				} `json:"completion_tokens_details"`
			} `json:"usage"`
		}
		if err := json.Unmarshal([]byte(data), &chunk); err != nil {
			return result{}, err
		}
		if r.firstChunk == 0 {
			r.firstChunk = time.Since(start)
		}
		r.model = chunk.Model
		for _, c := range chunk.Choices {
			if c.Delta.Content != "" && r.firstContent == 0 {
				r.firstContent = time.Since(start)
			}
		}
		if chunk.Usage != nil {
			r.completion = chunk.Usage.CompletionTokens
			if d := chunk.Usage.CompletionTokensDetails; d != nil {
				r.reasoning = d.ReasoningTokens
			}
		}
	}
	r.total = time.Since(start)
	return r, sc.Err()
}
