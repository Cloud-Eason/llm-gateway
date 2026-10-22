// Command tokencheck compares tiktoken's (o200k_base) prompt estimate with the actual prompt_tokens returned by the upstream,
// to quantify the error of the TPM reservation (DESIGN.md §11.3). It calls the upstream directly (not through the gateway) with max_tokens=1 per sample, so the cost is negligible.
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
		// Upstream error responses (e.g. 401) may echo fragments of the key: no output may ever contain the key.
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
	fmt.Printf("# tiktoken (o200k_base) vs %s prompt_tokens (thinking=%q)\n\n", model, thinking)
	fmt.Printf("- Time: %s\n- Models available upstream: %s\n- Samples: %s (%d)\n", time.Now().UTC().Format(time.RFC3339), strings.Join(models, ", "), samplesPath, len(samples))
	versions := map[string]int{}
	defer func() {
		var vs []string
		for v, n := range versions {
			vs = append(vs, fmt.Sprintf("%s ×%d", v, n))
		}
		sort.Strings(vs)
		fmt.Printf("\nModel versions returned in responses: %s\n", strings.Join(vs, ", "))
	}()
	fmt.Println()
	fmt.Println("| id | lang | chars | estimate | actual | estimate/actual |")
	fmt.Println("|---|---|---:|---:|---:|---:|")

	ratios := map[string][]float64{}
	points := map[string][][2]float64{} // (estimate, actual)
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

	fmt.Println("\n| lang | samples | mean estimate/actual | min | max |")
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

	// Linear fit actual ≈ a × estimate + b: a reflects tokenizer differences, b reflects the fixed per-request overhead (template) not covered by the estimation formula.
	fmt.Println("\nLinear fit: actual ≈ a × estimate + b (least squares)")
	fmt.Println()
	fmt.Println("| lang | samples | a | b | R² |")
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

// promptTokens returns the prompt_tokens counted by the upstream and the model field from the response (the concrete version behind a rolling name).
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
