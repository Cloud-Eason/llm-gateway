// Package tokenize 估算请求的 prompt token 数，用于 TPM 预扣。
//
// 估算只用于预扣，以上游返回的真实 usage 为准（DESIGN.md §11.3）。tiktoken 的编码表对 OpenAI 模型准确，
// 对 DeepSeek 等使用自有分词器的模型存在系统误差，对账会修正它。
package tokenize

import (
	"fmt"

	"github.com/pkoukk/tiktoken-go"
	tiktokenloader "github.com/pkoukk/tiktoken-go-loader"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
)

// 消息格式的固定开销，与 OpenAI cookbook 中 num_tokens_from_messages 的计算方式一致。
const (
	tokensPerMessage = 3 // 每条消息的 <|start|>{role}\n ... <|end|>\n
	tokensPerName    = 1
	replyPriming     = 3 // 回复以 <|start|>assistant<|message|> 开头
)

// Estimator 并发安全。
type Estimator struct {
	enc *tiktoken.Tiktoken
}

// New 用 embed 进二进制的编码表初始化（离线加载器）：
// tiktoken-go 默认会在运行时下载编码表，distroless 容器不能、也不应该这样做。
func New() (*Estimator, error) {
	tiktoken.SetBpeLoader(tiktokenloader.NewOfflineLoader())
	enc, err := tiktoken.GetEncoding(tiktoken.MODEL_O200K_BASE)
	if err != nil {
		return nil, fmt.Errorf("load o200k_base encoding: %w", err)
	}
	return &Estimator{enc: enc}, nil
}

// Count 返回一段文本的 token 数。
func (e *Estimator) Count(text string) int {
	if text == "" {
		return 0
	}
	return len(e.enc.EncodeOrdinary(text))
}

// Prompt 估算 messages 的 prompt token 数。只统计文本部分；图片等多模态内容不在估算范围内，
// 由对账修正。
func (e *Estimator) Prompt(msgs []openai.Message) int {
	n := replyPriming
	for _, m := range msgs {
		n += tokensPerMessage + e.Count(m.Role) + e.Count(m.Text())
		if m.Name != "" {
			n += tokensPerName + e.Count(m.Name)
		}
	}
	return n
}
