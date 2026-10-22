package ratelimit

import (
	"net/http"
	"strconv"
	"time"
)

// WriteHeaders writes OpenAI-style x-ratelimit-* response headers (DESIGN.md §11.8).
// Retry-After is written uniformly by the error response (openai.WriteError). In open degraded mode there is no bucket state, so nothing is written.
func (d Decision) WriteHeaders(h http.Header) {
	if d.Requests.Limit == 0 && d.Tokens.Limit == 0 {
		return
	}
	set := func(kind string, b BucketState) {
		if b.Limit == 0 {
			return // this group does not apply (e.g. a cache hit only consumes RPM)
		}
		h.Set("x-ratelimit-limit-"+kind, strconv.FormatInt(b.Limit, 10))
		h.Set("x-ratelimit-remaining-"+kind, strconv.FormatInt(b.Remaining, 10))
		h.Set("x-ratelimit-reset-"+kind, FormatReset(b.Reset))
	}
	set("requests", d.Requests)
	set("tokens", d.Tokens)
}

// FormatReset formats a duration the way OpenAI does: 1s, 6m0s, 20ms.
func FormatReset(d time.Duration) string {
	if d <= 0 {
		return "0s"
	}
	return d.Round(time.Millisecond).String()
}
