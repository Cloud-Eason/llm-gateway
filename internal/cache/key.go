// Package cache 实现响应缓存：精确缓存、进程内 singleflight、语义缓存（DESIGN.md §16）。
package cache

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
)

// schemaVersion 进入每个 cache key：缓存格式或规范化规则变化时改它，旧条目全部失效。
const schemaVersion = "v1"

// excludedFields 不影响输出，不参与 cache key。其余字段（包括网关不认识的）全部参与：宁可少命中，不能错命中。
var excludedFields = []string{"stream", "stream_options", "user"}

// Material 是一个请求在缓存层面的身份。
type Material struct {
	Key string // 精确缓存的 key（hex）
	// CtxHash 是除最后一条用户消息之外全部内容（system prompt、历史、参数）的哈希：语义缓存只在
	// “除了最后一个问题，其他都完全相同”的请求之间匹配。
	CtxHash string
	// Query 是最后一条用户消息的文本，语义缓存对它做 embedding；最后一条不是纯文本的用户消息时为空。
	Query string
}

// Compute 计算请求的缓存身份。effective 是真正发给首选目标的请求（已注入目标默认参数、删除 drop_params）。
//
// 规范化的原则：上游解析后看到的内容不同，就不共用缓存（DESIGN.md §16.5）。因此只做 JSON 层面
// 没有语义的规范化——对象键排序、去掉无意义的空白；数字保留原文，不做 Unicode 规范化，
// 不折叠单文本片段，不去首尾空白。
func Compute(tenantID, alias, targetID string, effective *openai.ChatCompletionRequest) (Material, error) {
	raw, err := json.Marshal(effective)
	if err != nil {
		return Material{}, err
	}
	var body map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber() // 数字保留原文：0.7 与 0.70 发给上游的文本不同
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

// canonical 序列化为规范形式：encoding/json 对 map 的键按字典序输出，json.Number 保持原文。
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
