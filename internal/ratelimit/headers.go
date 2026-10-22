package ratelimit

import (
	"net/http"
	"strconv"
	"time"
)

// WriteHeaders 写出 OpenAI 格式的 x-ratelimit-* 响应头（DESIGN.md §11.8）。
// Retry-After 由错误响应统一写出（openai.WriteError）。open 降级模式下没有桶状态，不写。
func (d Decision) WriteHeaders(h http.Header) {
	if d.Requests.Limit == 0 && d.Tokens.Limit == 0 {
		return
	}
	set := func(kind string, b BucketState) {
		if b.Limit == 0 {
			return // 这一组不适用（例如缓存命中只扣 RPM）
		}
		h.Set("x-ratelimit-limit-"+kind, strconv.FormatInt(b.Limit, 10))
		h.Set("x-ratelimit-remaining-"+kind, strconv.FormatInt(b.Remaining, 10))
		h.Set("x-ratelimit-reset-"+kind, FormatReset(b.Reset))
	}
	set("requests", d.Requests)
	set("tokens", d.Tokens)
}

// FormatReset 按 OpenAI 的格式输出时长：1s、6m0s、20ms。
func FormatReset(d time.Duration) string {
	if d <= 0 {
		return "0s"
	}
	return d.Round(time.Millisecond).String()
}
