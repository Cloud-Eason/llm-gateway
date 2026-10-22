// Package tokenize estimates a request's prompt token count for the TPM reservation.
//
// The estimate is used only for the reservation; the real usage returned by upstream is authoritative (DESIGN.md §11.3). tiktoken's encodings are accurate for OpenAI models,
// but have systematic error for models with their own tokenizers such as DeepSeek; settlement corrects for it.
package tokenize

import (
	"fmt"

	"github.com/pkoukk/tiktoken-go"
	tiktokenloader "github.com/pkoukk/tiktoken-go-loader"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
)

// Fixed overhead of the message format, matching num_tokens_from_messages in the OpenAI cookbook.
const (
	tokensPerMessage = 3 // <|start|>{role}\n ... <|end|>\n per message
	tokensPerName    = 1
	replyPriming     = 3 // the reply is primed with <|start|>assistant<|message|>
)

// Estimator is safe for concurrent use.
type Estimator struct {
	enc *tiktoken.Tiktoken
}

// New initializes with encodings embedded in the binary (offline loader):
// tiktoken-go downloads encodings at runtime by default, which a distroless container can't (and shouldn't) do.
func New() (*Estimator, error) {
	tiktoken.SetBpeLoader(tiktokenloader.NewOfflineLoader())
	enc, err := tiktoken.GetEncoding(tiktoken.MODEL_O200K_BASE)
	if err != nil {
		return nil, fmt.Errorf("load o200k_base encoding: %w", err)
	}
	return &Estimator{enc: enc}, nil
}

// Count returns the token count of a piece of text.
func (e *Estimator) Count(text string) int {
	if text == "" {
		return 0
	}
	return len(e.enc.EncodeOrdinary(text))
}

// Prompt estimates the prompt token count of messages. Only text parts are counted; images and other multimodal content are out of scope for the estimate
// and are corrected by settlement.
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
