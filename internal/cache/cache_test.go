package cache_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/cache"
	"github.com/Cloud-Eason/llm-gateway/internal/openai"
)

func req(t *testing.T, body string) *openai.ChatCompletionRequest {
	t.Helper()
	var r openai.ChatCompletionRequest
	if err := json.Unmarshal([]byte(body), &r); err != nil {
		t.Fatal(err)
	}
	return &r
}

func key(t *testing.T, body string) cache.Material {
	t.Helper()
	m, err := cache.Compute("t1", "chat", "deepseek/deepseek-flash", req(t, body))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestKeyNormalization(t *testing.T) {
	base := `{"model":"chat","messages":[{"role":"user","content":"hi"}],"temperature":0,"tools":[{"type":"function","function":{"name":"f","parameters":{"a":1,"b":2}}}]}`
	same := map[string]string{
		"object keys reordered and whitespace": `{ "tools":[{"function":{"parameters":{"b":2,"a":1},"name":"f"},"type":"function"}], "temperature":0, "messages":[{"content":"hi","role":"user"}], "model":"chat"}`,
		"stream, stream_options, user ignored": `{"model":"chat","stream":true,"stream_options":{"include_usage":true},"user":"u1","messages":[{"role":"user","content":"hi"}],"temperature":0,"tools":[{"type":"function","function":{"name":"f","parameters":{"a":1,"b":2}}}]}`,
		// numeric fields known to the gateway are parsed and re-serialized: upstream sees the same value
		"known numeric field re-serialized": `{"model":"chat","messages":[{"role":"user","content":"hi"}],"temperature":0.0,"tools":[{"type":"function","function":{"name":"f","parameters":{"a":1,"b":2}}}]}`,
	}
	different := map[string]string{
		// unknown fields pass through verbatim: different number text means upstream sees something different
		"unknown numeric field text":  strings.Replace(base, `"a":1`, `"a":1.0`, 1),
		"NFC not applied":             strings.Replace(base, `"hi"`, `"hé"`, 1),
		"NFC not applied 2":           strings.Replace(base, `"hi"`, `"hé"`, 1),
		"single text part not folded": strings.Replace(base, `"content":"hi"`, `"content":[{"type":"text","text":"hi"}]`, 1),
		"trailing whitespace kept":    strings.Replace(base, `"hi"`, `"hi "`, 1),
		"case kept":                   strings.Replace(base, `"hi"`, `"Hi"`, 1),
		"different param":             strings.Replace(base, `"temperature":0`, `"temperature":0,"seed":1`, 1),
	}
	k := key(t, base).Key
	for name, body := range same {
		if got := key(t, body).Key; got != k {
			t.Errorf("%s: key differs", name)
		}
	}
	seen := map[string]string{}
	for name, body := range different {
		got := key(t, body).Key
		if got == k {
			t.Errorf("%s: key must differ", name)
		}
		if prev, ok := seen[got]; ok {
			t.Errorf("%s and %s collide", name, prev)
		}
		seen[got] = name
	}
	if a, b := cache.Compute("t1", "chat", "x/y", req(t, base)); b != nil {
		t.Fatal(b)
	} else if c, _ := cache.Compute("t2", "chat", "x/y", req(t, base)); a.Key == c.Key {
		t.Error("tenants must never share cache keys")
	}
}

func TestTargetDefaultParamsParticipate(t *testing.T) {
	params := map[string]json.RawMessage{"thinking": json.RawMessage(`{"type":"disabled"}`)}
	effective := func(body string) cache.Material {
		r, _ := req(t, body).WithDefaults(params)
		m, err := cache.Compute("t1", "chat", "deepseek/deepseek-flash", r)
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	implicit := effective(`{"model":"chat","messages":[{"role":"user","content":"hi"}]}`)
	explicit := effective(`{"model":"chat","messages":[{"role":"user","content":"hi"}],"thinking":{"type":"disabled"}}`)
	enabled := effective(`{"model":"chat","messages":[{"role":"user","content":"hi"}],"thinking":{"type":"enabled"}}`)
	if implicit.Key != explicit.Key {
		t.Error("the injected default and the same explicit value send the same request upstream: keys must match")
	}
	if implicit.Key == enabled.Key {
		t.Error("thinking enabled must not share the cache with thinking disabled")
	}
}

func TestSemanticMaterial(t *testing.T) {
	a := key(t, `{"model":"chat","messages":[{"role":"system","content":"be brief"},{"role":"user","content":"北京到上海多远"}]}`)
	b := key(t, `{"model":"chat","messages":[{"role":"system","content":"be brief"},{"role":"user","content":"上海离北京有多远"}]}`)
	c := key(t, `{"model":"chat","messages":[{"role":"system","content":"be verbose"},{"role":"user","content":"北京到上海多远"}]}`)
	if a.Query != "北京到上海多远" || a.Key == b.Key || a.CtxHash != b.CtxHash {
		t.Fatalf("same context, different question: want same CtxHash and different Key: %+v %+v", a, b)
	}
	if a.CtxHash == c.CtxHash {
		t.Fatal("different system prompts must not share a semantic context")
	}
	if m := key(t, `{"model":"chat","messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"hello"}]}`); m.Query != "" {
		t.Fatal("semantic cache only applies when the last message is a user text message")
	}
}

func TestDecide(t *testing.T) {
	p := cache.Policy{Enabled: true, ImplicitTemperatureZero: true, Semantic: cache.SemanticOptIn}
	zero := req(t, `{"model":"m","messages":[],"temperature":0}`)
	warm := req(t, `{"model":"m","messages":[],"temperature":0.7}`)
	unset := req(t, `{"model":"m","messages":[]}`)
	cases := []struct {
		name   string
		p      cache.Policy
		mode   string
		r      *openai.ChatCompletionRequest
		tenant bool
		want   cache.Decision
	}{
		{"temperature 0", p, "", zero, false, cache.Decision{Read: true, Write: true}},
		{"temperature unset: provider default is not 0", p, "", unset, false, cache.Decision{}},
		{"temperature 0.7", p, "", warm, false, cache.Decision{}},
		{"explicit allow", p, "allow", warm, false, cache.Decision{Read: true, Write: true}},
		{"bypass", p, "bypass", zero, false, cache.Decision{}},
		{"refresh writes but does not read", p, "refresh", warm, false, cache.Decision{Write: true}},
		{"opt-in tenant gets semantic", p, "", zero, true, cache.Decision{Read: true, Write: true, Semantic: true}},
		{"implicit rule disabled", cache.Policy{Enabled: true}, "", zero, false, cache.Decision{}},
		{"cache disabled", cache.Policy{}, "allow", zero, false, cache.Decision{}},
	}
	for _, tc := range cases {
		if got := cache.Decide(tc.p, cache.ParseMode(tc.mode), tc.r, tc.tenant); got != tc.want {
			t.Errorf("%s: got %+v, want %+v", tc.name, got, tc.want)
		}
	}
}

func chunk(t *testing.T, raw string) *openai.ChatCompletionChunk {
	t.Helper()
	var c openai.ChatCompletionChunk
	if err := json.Unmarshal([]byte(raw), &c); err != nil {
		t.Fatal(err)
	}
	return &c
}

func TestAssembleAndReplay(t *testing.T) {
	a := cache.NewAssembler()
	for _, raw := range []string{
		`{"id":"c1","model":"deepseek-flash","system_fingerprint":"fp1","created":1,"choices":[{"index":0,"delta":{"role":"assistant"}}]}`,
		`{"id":"c1","model":"deepseek-flash","choices":[{"index":0,"delta":{"reasoning_content":"think "}}]}`,
		`{"id":"c1","model":"deepseek-flash","choices":[{"index":0,"delta":{"content":"Hello, "}}]}`,
		`{"id":"c1","model":"deepseek-flash","choices":[{"index":0,"delta":{"content":"world"}}]}`,
		`{"id":"c1","model":"deepseek-flash","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"lookup","arguments":"{\"q\":"}}]}}]}`,
		`{"id":"c1","model":"deepseek-flash","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"x\"}"}}]}}]}`,
		`{"id":"c1","model":"deepseek-flash","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`,
		`{"id":"c1","model":"deepseek-flash","choices":[],"usage":{"prompt_tokens":5,"completion_tokens":7,"total_tokens":12}}`,
	} {
		a.Add(chunk(t, raw))
	}
	resp, err := a.Response()
	if err != nil {
		t.Fatal(err)
	}
	if !cache.Cacheable(resp) || resp.Usage.CompletionTokens != 7 || resp.SystemFingerprint != "fp1" {
		t.Fatalf("assembled: %s", resp.Raw)
	}
	if !strings.Contains(string(resp.Raw), `"arguments":"{\"q\":\"x\"}"`) || !strings.Contains(string(resp.Raw), `"reasoning_content":"think "`) {
		t.Fatalf("tool call fragments or reasoning not merged: %s", resp.Raw)
	}

	for _, includeUsage := range []bool{false, true} {
		pieces, err := cache.Replay(resp, "chatcmpl-new", 99, includeUsage)
		if err != nil {
			t.Fatal(err)
		}
		b := cache.NewAssembler()
		usageChunks := 0
		for _, p := range pieces {
			c := chunk(t, string(p))
			if c.ID != "chatcmpl-new" || c.Created != 99 {
				t.Fatalf("replayed chunk keeps the old id: %s", p)
			}
			if c.IsUsageOnly() {
				usageChunks++
			}
			b.Add(c)
		}
		if (usageChunks == 1) != includeUsage {
			t.Fatalf("include_usage=%v: %d usage chunks", includeUsage, usageChunks)
		}
		again, _ := b.Response()
		if again.Choices[0].Message.Text() != "Hello, world" || string(again.Choices[0].Message.ToolCalls) != string(resp.Choices[0].Message.ToolCalls) ||
			again.Choices[0].FinishReason != "tool_calls" {
			t.Fatalf("replay does not round-trip: %s", again.Raw)
		}
	}
}

func TestCacheable(t *testing.T) {
	for finish, want := range map[string]bool{"stop": true, "length": true, "tool_calls": true, "content_filter": false, "": false} {
		r := &openai.ChatCompletionResponse{Choices: []openai.Choice{{FinishReason: finish}}}
		if cache.Cacheable(r) != want {
			t.Errorf("finish_reason %q: cacheable = %v", finish, !want)
		}
	}
}

func TestSingleflight(t *testing.T) {
	g := cache.NewGroup()
	f, leader := g.Join("k")
	f2, leader2 := g.Join("k")
	if !leader || leader2 || f != f2 {
		t.Fatal("second join must wait on the first flight")
	}
	ctx, cancel := context.WithCancel(context.Background())
	upstreamCanceled := make(chan struct{})
	g.Detach(f, func() { close(upstreamCanceled) })

	// the leader's client disconnects: one waiter remains, so the upstream call must not be cancelled
	cancel()
	if _, err := g.Wait(ctx, f, 0); err == nil {
		t.Fatal("expected ctx error")
	}
	select {
	case <-upstreamCanceled:
		t.Fatal("upstream canceled while a waiter remains")
	default:
	}
	// the last waiter leaves too: cancel upstream
	if _, err := g.Wait(context.Background(), f2, 10*time.Millisecond); err != cache.ErrWaitTimeout {
		t.Fatalf("got %v, want ErrWaitTimeout", err)
	}
	select {
	case <-upstreamCanceled:
	case <-time.After(time.Second):
		t.Fatal("upstream must be canceled when all waiters are gone")
	}

	f3, leader3 := g.Join("k2")
	f4, _ := g.Join("k2")
	go g.Publish(f3, cache.Outcome{Reusable: true, Resp: &openai.ChatCompletionResponse{ID: "x"}})
	out, err := g.Wait(context.Background(), f4, time.Second)
	if !leader3 || err != nil || !out.Reusable || out.Resp.ID != "x" {
		t.Fatalf("waiter must receive the published outcome: %+v %v", out, err)
	}
	if _, leader := g.Join("k2"); !leader {
		t.Fatal("a published flight must be removed")
	}
}

func TestLanguage(t *testing.T) {
	for text, want := range map[string]string{
		"北京到上海多远":                                              cache.LangZH,
		"如何用 Python 读取 CSV 文件":                                 cache.LangZH, // 7 Han characters, 2 words
		"How far is Beijing from Shanghai?":                    cache.LangEN,
		"How do I add a 4 GB swap file on a Debian 12 server?": cache.LangEN, // one strong word, five weak ones
		"What’s the best way to learn Go?":                     cache.LangEN, // curly apostrophe
		"What does 你好 mean?":                                   "",           // Han characters are not ASCII letters: not recognized as English, the safe side
		"¿Cuál es la distancia entre Madrid y Barcelona?":      "",           // non-ASCII letter
		"Como funciona o Python?":                              "",           // Portuguese, ASCII only, no English word
		"Was ist der beste Weg, um Go zu lernen?":              "",           // German "was", "um": weak or unknown
		"東京から大阪までの距離は？":                                        cache.LangZH, // kanji outnumber Latin words: errs towards Chinese
		"서울에서 부산까지 얼마나 걸리나요?":                                  "",
		"Convert 45 miles per hour to kilometers per hour.":    "", // no strong word: loses the semantic cache, the safe side
		"": "",
	} {
		if got := cache.Language(text); got != want {
			t.Errorf("Language(%q) = %q, want %q", text, got, want)
		}
	}
}
