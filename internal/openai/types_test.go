package openai_test

import (
	"encoding/json"
	"testing"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
)

func TestChatRequestPreservesUnknownFields(t *testing.T) {
	in := `{"model":"chat-default","messages":[{"role":"user","content":"hi","x_msg":1}],` +
		`"temperature":0,"tools":[{"type":"function","function":{"name":"f"}}],` +
		`"response_format":{"type":"json_object"}}`

	var req openai.ChatCompletionRequest
	if err := json.Unmarshal([]byte(in), &req); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if req.Temperature == nil || *req.Temperature != 0 {
		t.Fatalf("temperature=0 must be preserved as a non-nil pointer")
	}
	if _, ok := req.Extra["tools"]; !ok {
		t.Fatalf("tools should be kept in Extra, got %v", req.Extra)
	}

	out, err := json.Marshal(req.WithModel("deepseek-chat"))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(out, &m); err != nil {
		t.Fatal(err)
	}
	if string(m["model"]) != `"deepseek-chat"` {
		t.Errorf("model = %s, want rewritten upstream model", m["model"])
	}
	for _, k := range []string{"tools", "response_format", "temperature"} {
		if _, ok := m[k]; !ok {
			t.Errorf("field %q lost after round trip: %s", k, out)
		}
	}
	var msgs []map[string]json.RawMessage
	if err := json.Unmarshal(m["messages"], &msgs); err != nil {
		t.Fatal(err)
	}
	if string(msgs[0]["x_msg"]) != "1" {
		t.Errorf("unknown message field lost: %s", m["messages"])
	}
	if req.Model != "chat-default" {
		t.Errorf("WithModel mutated the original request")
	}
}

func TestMessageText(t *testing.T) {
	cases := map[string]string{
		`{"role":"user","content":"hello"}`: "hello",
		`{"role":"user","content":[{"type":"text","text":"a"},{"type":"image_url","image_url":{"url":"x"}},{"type":"text","text":"b"}]}`: "ab",
		`{"role":"assistant","content":null}`: "",
	}
	for in, want := range cases {
		var m openai.Message
		if err := json.Unmarshal([]byte(in), &m); err != nil {
			t.Fatalf("%s: %v", in, err)
		}
		if got := m.Text(); got != want {
			t.Errorf("Text(%s) = %q, want %q", in, got, want)
		}
	}
}

func TestWithDefaultsNeverOverridesClientValues(t *testing.T) {
	var req openai.ChatCompletionRequest
	body := `{"model":"m","messages":[{"role":"user","content":"hi"}],"temperature":0.2,"thinking":{"type":"enabled"}}`
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		t.Fatal(err)
	}
	out, err := req.WithDefaults(map[string]json.RawMessage{
		"thinking":    json.RawMessage(`{"type":"disabled"}`),
		"temperature": json.RawMessage(`1`),
		"top_p":       json.RawMessage(`0.9`),
		"stream":      json.RawMessage(`true`), // reserved field; injection not allowed
	})
	if err != nil {
		t.Fatal(err)
	}
	if string(out.Extra["thinking"]) != `{"type":"enabled"}` || *out.Temperature != 0.2 {
		t.Fatalf("client values were overridden: thinking=%s temperature=%v", out.Extra["thinking"], *out.Temperature)
	}
	if out.TopP == nil || *out.TopP != 0.9 || out.Stream {
		t.Fatalf("defaults applied incorrectly: top_p=%v stream=%v", out.TopP, out.Stream)
	}

	var bare openai.ChatCompletionRequest
	_ = json.Unmarshal([]byte(`{"model":"m","messages":[],"thinking":null}`), &bare)
	out, _ = bare.WithDefaults(map[string]json.RawMessage{"thinking": json.RawMessage(`{"type":"disabled"}`)})
	if string(out.Extra["thinking"]) != "null" {
		t.Fatalf("explicit null for an unknown field must be kept, got %s", out.Extra["thinking"])
	}
}
