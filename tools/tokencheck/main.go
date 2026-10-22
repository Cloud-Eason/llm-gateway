// Command tokencheck 对比 tiktoken（o200k_base）的 prompt 估算与上游返回的真实 prompt_tokens，
// 用于量化 TPM 预扣的误差（DESIGN.md §11.3）。直接调用上游（不经过网关），每个样本 max_tokens=1，花费可以忽略。
//
//	DEEPSEEK_API_KEY=... go run ./tools/tokencheck -samples tools/tokencheck/samples.json > report.md
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/tokenize"
)

type sample struct {
	ID   string `json:"id"`
	Lang string `json:"lang"`
	Text string `json:"text"`
}

func main() {
	samplesPath := flag.String("samples", "tools/tokencheck/samples.json", "JSON array of {id, lang, text}")
	baseURL := flag.String("base-url", "https://api.deepseek.com/v1", "OpenAI-compatible base URL")
	model := flag.String("model", "deepseek-chat", "upstream model name")
	keyEnv := flag.String("key-env", "DEEPSEEK_API_KEY", "environment variable holding the API key")
	flag.Parse()
	if err := run(*samplesPath, strings.TrimRight(*baseURL, "/"), *model, os.Getenv(*keyEnv)); err != nil {
		fmt.Fprintln(os.Stderr, "tokencheck:", err)
		os.Exit(1)
	}
}

func run(samplesPath, baseURL, model, key string) error {
	if key == "" {
		return fmt.Errorf("API key is not set")
	}
	raw, err := os.ReadFile(samplesPath)
	if err != nil {
		return err
	}
	var samples []sample
	if err := json.Unmarshal(raw, &samples); err != nil {
		return err
	}
	est, err := tokenize.New()
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 60 * time.Second}

	models, err := listModels(client, baseURL, key)
	if err != nil {
		return fmt.Errorf("list models: %w", err)
	}
	fmt.Printf("# tiktoken (o200k_base) vs %s prompt_tokens\n\n", model)
	fmt.Printf("- 时间：%s\n- 上游可用模型：%s\n- 样本：%s（%d 条）\n\n", time.Now().UTC().Format(time.RFC3339), strings.Join(models, ", "), samplesPath, len(samples))
	fmt.Println("| id | 语言 | 字符数 | 估算 | 实际 | 估算/实际 |")
	fmt.Println("|---|---|---:|---:|---:|---:|")

	ratios := map[string][]float64{}
	for _, s := range samples {
		msgs := []openai.Message{{Role: "user", Content: mustJSON(s.Text)}}
		e := est.Prompt(msgs)
		actual, err := promptTokens(client, baseURL, key, model, msgs)
		if err != nil {
			return fmt.Errorf("sample %s: %w", s.ID, err)
		}
		r := float64(e) / float64(actual)
		ratios[s.Lang] = append(ratios[s.Lang], r)
		ratios["all"] = append(ratios["all"], r)
		fmt.Printf("| %s | %s | %d | %d | %d | %.3f |\n", s.ID, s.Lang, len([]rune(s.Text)), e, actual, r)
	}

	fmt.Println("\n| 语言 | 样本数 | 估算/实际 均值 | 最小 | 最大 |")
	fmt.Println("|---|---:|---:|---:|---:|")
	langs := make([]string, 0, len(ratios))
	for l := range ratios {
		langs = append(langs, l)
	}
	sort.Strings(langs)
	for _, l := range langs {
		rs := ratios[l]
		sum, lo, hi := 0.0, math.Inf(1), math.Inf(-1)
		for _, r := range rs {
			sum += r
			lo, hi = math.Min(lo, r), math.Max(hi, r)
		}
		fmt.Printf("| %s | %d | %.3f | %.3f | %.3f |\n", l, len(rs), sum/float64(len(rs)), lo, hi)
	}
	return nil
}

func mustJSON(s string) json.RawMessage {
	b, _ := json.Marshal(s)
	return b
}

func listModels(c *http.Client, baseURL, key string) ([]string, error) {
	req, _ := http.NewRequest(http.MethodGet, baseURL+"/models", nil)
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return nil, fmt.Errorf("status %d: %s", resp.StatusCode, b)
	}
	var list openai.ModelList
	if err := json.NewDecoder(resp.Body).Decode(&list); err != nil {
		return nil, err
	}
	ids := make([]string, len(list.Data))
	for i, m := range list.Data {
		ids[i] = m.ID
	}
	return ids, nil
}

func promptTokens(c *http.Client, baseURL, key, model string, msgs []openai.Message) (int, error) {
	one := 1
	zero := 0.0
	body, _ := json.Marshal(&openai.ChatCompletionRequest{Model: model, Messages: msgs, MaxTokens: &one, Temperature: &zero})
	req, _ := http.NewRequest(http.MethodPost, baseURL+"/chat/completions", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("status %d: %s", resp.StatusCode, b)
	}
	var out openai.ChatCompletionResponse
	if err := json.Unmarshal(b, &out); err != nil || out.Usage == nil {
		return 0, fmt.Errorf("no usage in response: %s", b)
	}
	return out.Usage.PromptTokens, nil
}
