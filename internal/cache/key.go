// Package cache implements response caching: exact cache, in-process singleflight, semantic cache (DESIGN.md §16).
package cache

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
)

// schemaVersion is part of every cache key: bump it when the cache format or normalization rules change, invalidating all old entries.
const schemaVersion = "v1"

// excludedFields don't affect output and are left out of the cache key. All other fields (including ones the gateway doesn't recognize) are included: better to miss than to hit wrongly.
var excludedFields = []string{"stream", "stream_options", "user"}

// Material is a request's identity at the cache layer.
type Material struct {
	Key string // exact-cache key (hex)
	// CtxHash hashes everything except the last user message (system prompt, history, params): the semantic cache only matches
	// between requests that are "identical except for the last question".
	CtxHash string
	// Query is the text of the last user message, which the semantic cache embeds; empty when the last user message isn't plain text.
	Query string
}

// Compute computes a request's cache identity. effective is the request actually sent to the primary target (target default params injected, drop_params removed).
//
// Normalization principle: if upstream would see different content after parsing, don't share a cache entry (DESIGN.md §16.5). So we only apply
// semantics-free normalization at the JSON level — sort object keys, drop insignificant whitespace; numbers keep their original text, no Unicode normalization,
// no collapsing of single text parts, no trimming of leading/trailing whitespace.
func Compute(tenantID, alias, targetID string, effective *openai.ChatCompletionRequest) (Material, error) {
	raw, err := json.Marshal(effective)
	if err != nil {
		return Material{}, err
	}
	var body map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber() // numbers keep their original text: 0.7 and 0.70 send different text upstream
	if err := dec.Decode(&body); err != nil {
		return Material{}, err
	}
	for _, f := range excludedFields {
		delete(body, f)
	}
	body["model"] = targetID

	prefix := schemaVersion + "\x00" + tenantID + "\x00" + alias + "\x00" + targetID + "\x00"
	full, err := canonical(body)
	if err != nil {
		return Material{}, err
	}
	m := Material{Key: digest(prefix, full)}

	msgs, _ := body["messages"].([]any)
	if len(msgs) == 0 {
		return m, nil
	}
	last, _ := msgs[len(msgs)-1].(map[string]any)
	text, isText := last["content"].(string)
	if last["role"] != "user" || !isText || text == "" {
		return m, nil
	}
	body["messages"] = msgs[:len(msgs)-1]
	rest, err := canonical(body)
	if err != nil {
		return Material{}, err
	}
	m.CtxHash, m.Query = digest(prefix, rest), text
	return m, nil
}

// canonical serializes to canonical form: encoding/json emits map keys in sorted order, and json.Number keeps its original text.
func canonical(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

func digest(prefix string, body []byte) string {
	h := sha256.New()
	h.Write([]byte(prefix))
	h.Write(body)
	return hex.EncodeToString(h.Sum(nil))
}
