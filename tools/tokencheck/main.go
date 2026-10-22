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
	model := flag.String("model", "deepseek-flash", "upstream model name")
	thinking := flag.String("thinking", "disabled", `DeepSeek thinking mode: "enabled", "disabled", or "" to omit the parameter`)
	keyEnv := flag.String("key-env", "DEEPSEEK_API_KEY", "environment variable holding the API key")
	flag.Parse()
	key := os.Getenv(*keyEnv)
	if err := run(*samplesPath, strings.TrimRight(*baseURL, "/"), *model, *thinking, key); err != nil {
		// 上游的错误响应（例如 401）可能回显 key 的片段：任何输出都不能包含 key。
		msg := err.Error()
		if key != "" {
			msg = strings.ReplaceAll(msg, key, "[REDACTED]")
		}
		fmt.Fprintln(os.Stderr, "tokencheck:", msg)
		os.Exit(1)
	}
}

func run(samplesPath, baseURL, model, thinking, key string) error {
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
	var extra map[string]json.RawMessage
	if thinking != "" {
		extra = map[string]json.RawMessage{"thinking": json.RawMessage(`{"type":"` + thinking + `"}`)}
	}
	fmt.Printf("# tiktoken (o200k_base) vs %s prompt_tokens（thinking=%q）\n\n", model, thinking)
	fmt.Printf("- 时间：%s\n- 上游可用模型：%s\n- 样本：%s（%d 条）\n", time.Now().UTC().Format(time.RFC3339), strings.Join(models, ", "), samplesPath, len(samples))
	versions := map[string]int{}
	defer func() {
		var vs []string
		for v, n := range versions {
			vs = append(vs, fmt.Sprintf("%s ×%d", v, n))
		}
		sort.Strings(vs)
		fmt.Printf("\n响应中返回的模型版本：%s\n", strings.Join(vs, ", "))
	}()
	fmt.Println()
	fmt.Println("| id | 语言 | 字符数 | 估算 | 实际 | 估算/实际 |")
	fmt.Println("|---|---|---:|---:|---:|---:|")

	ratios := map[string][]float64{}
	points := map[string][][2]float64{} // (估算, 实际)
	for _, s := range samples {
		msgs := []openai.Message{{Role: "user", Content: mustJSON(s.Text)}}
		e := est.Prompt(msgs)
		actual, version, err := promptTokens(client, baseURL, key, model, msgs, extra)
		if err != nil {
			return fmt.Errorf("sample %s: %w", s.ID, err)
		}
		versions[version]++
		r := float64(e) / float64(actual)
		ratios[s.Lang] = append(ratios[s.Lang], r)
		ratios["all"] = append(ratios["all"], r)
		pt := [2]float64{float64(e), float64(actual)}
		points[s.Lang] = append(points[s.Lang], pt)
		points["all"] = append(points["all"], pt)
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

	// 线性拟合 实际 ≈ a × 估算 + b：a 反映分词器差异，b 反映估算公式没有覆盖的每请求固定开销（模板）。
	fmt.Println("\n线性拟合：实际 ≈ a × 估算 + b（最小二乘）")
	fmt.Println()
	fmt.Println("| 语言 | 样本数 | a | b | R² |")
	fmt.Println("|---|---:|---:|---:|---:|")
	for _, l := range langs {
		a, b, r2 := fit(points[l])
		fmt.Printf("| %s | %d | %.3f | %.1f | %.4f |\n", l, len(points[l]), a, b, r2)
	}
	return nil
}

func fit(pts [][2]float64) (a, b, r2 float64) {
	n := float64(len(pts))
	var sx, sy, sxx, sxy float64
	for _, p := range pts {
		sx, sy, sxx, sxy = sx+p[0], sy+p[1], sxx+p[0]*p[0], sxy+p[0]*p[1]
	}
	den := n*sxx - sx*sx
	if n < 2 || den == 0 {
		return math.NaN(), math.NaN(), math.NaN()
	}
	a = (n*sxy - sx*sy) / den
	b = (sy - a*sx) / n
	mean := sy / n
	var ssRes, ssTot float64
	for _, p := range pts {
		d := p[1] - (a*p[0] + b)
		ssRes += d * d
		ssTot += (p[1] - mean) * (p[1] - mean)
	}
	return a, b, 1 - ssRes/ssTot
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

// promptTokens 返回上游计的 prompt_tokens，以及响应里的 model 字段（滚动名称背后的具体版本）。
func promptTokens(c *http.Client, baseURL, key, model string, msgs []openai.Message, extra map[string]json.RawMessage) (int, string, error) {
	one := 1
	zero := 0.0
	body, _ := json.Marshal(&openai.ChatCompletionRequest{Model: model, Messages: msgs, MaxTokens: &one, Temperature: &zero, Extra: extra})
	req, _ := http.NewRequest(http.MethodPost, baseURL+"/chat/completions", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return 0, "", fmt.Errorf("status %d: %s", resp.StatusCode, b)
	}
	var out openai.ChatCompletionResponse
	if err := json.Unmarshal(b, &out); err != nil || out.Usage == nil {
		return 0, "", fmt.Errorf("no usage in response: %s", b)
	}
	version := out.Model
	if out.SystemFingerprint != "" {
		version += " (system_fingerprint " + out.SystemFingerprint + ")"
	}
	return out.Usage.PromptTokens, version, nil
}
