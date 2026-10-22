package api

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/auth"
	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/ratelimit"
	"github.com/Cloud-Eason/llm-gateway/internal/router"
)

// Settler settles against actual usage (implemented by *ratelimit.Reservation).
type Settler interface{ Settle(actual int64) }

// ReserveFunc is the user-side rate limiter. In production LimiterReserve adapts *ratelimit.Limiter; tests inject a fake to observe settlement amounts.
type ReserveFunc func(ctx context.Context, keyID string, lim ratelimit.Limits, cost int64) (ratelimit.Decision, Settler)

func LimiterReserve(l *ratelimit.Limiter) ReserveFunc {
	return func(ctx context.Context, keyID string, lim ratelimit.Limits, cost int64) (ratelimit.Decision, Settler) {
		d, r := l.Reserve(ctx, keyID, lim, cost)
		return d, r
	}
}

func limitsOf(p *auth.Principal) ratelimit.Limits {
	lim := ratelimit.Limits{RPM: p.RPMLimit, TPM: p.TPMLimit}
	if p.DailyTokenLimit != nil {
		lim.DailyQuota = *p.DailyTokenLimit
	}
	if p.MonthlyTokenLimit != nil {
		lim.MonthlyQuota = *p.MonthlyTokenLimit
	}
	return lim
}

// outputCap is the output cap used for the TPM reservation (DESIGN.md §11.3): max_tokens if the request sets it (capped at the model limit),
// otherwise min(model max_output_tokens, default_max_tokens).
func outputCap(req *openai.ChatCompletionRequest, modelMax, defaultMax int) int {
	want := req.MaxCompletionTokens
	if want == nil {
		want = req.MaxTokens
	}
	if want != nil {
		if modelMax > 0 && *want > modelMax {
			return modelMax
		}
		return *want
	}
	if modelMax > 0 && modelMax < defaultMax {
		return modelMax
	}
	return defaultMax
}

// actualUsage returns the actual usage for user-side settlement (DESIGN.md §11.4). Failed attempts during retries and fallback are not billed to the user;
// only the last attempt counts: usage if it succeeded, otherwise by the stage it reached.
func actualUsage(res result, promptEst, reserved int64) int64 {
	if res.coalesced {
		return 0 // served by an identical in-flight request; no upstream tokens consumed (§16.8)
	}
	if res.usage != nil {
		return int64(res.usage.PromptTokens + res.usage.CompletionTokens)
	}
	switch res.stage {
	case router.StageAwaitingOutput:
		return promptEst // refund only the output-cap portion
	case router.StagePartial:
		return promptEst + int64(res.chunks) // for mainstream upstreams one content chunk ≈ one token
	case router.StageComplete:
		return reserved // upstream gave no usage: conservatively keep the reserved amount
	default:
		return 0
	}
}

// rateLimitError maps a rejected rate-limit decision to an HTTP error.
func rateLimitError(d ratelimit.Decision, promptEst, maxOut int64) *openai.HTTPError {
	switch d.Dimension {
	case ratelimit.DimRequestTooLarge:
		e := openai.NewHTTPError(http.StatusTooManyRequests, openai.ErrTypeRateLimit, "request_too_large",
			fmt.Sprintf("Request needs %d tokens (prompt ~%d + max_tokens %d) but the TPM bucket holds at most %d. Reduce max_tokens.",
				d.Cost, promptEst, maxOut, d.TPMCapacity))
		e.Param = "max_tokens"
		return e
	case ratelimit.DimQuotaDaily:
		return openai.NewHTTPError(http.StatusTooManyRequests, openai.ErrTypeInsufficientQuota, "insufficient_quota",
			"Daily token quota for this API key is exhausted; it resets at 00:00 UTC")
	case ratelimit.DimQuotaMonthly:
		return openai.NewHTTPError(http.StatusTooManyRequests, openai.ErrTypeInsufficientQuota, "insufficient_quota",
			"Monthly token quota for this API key is exhausted; it resets on the 1st at 00:00 UTC")
	case ratelimit.DimUnavailable:
		e := openai.NewHTTPError(http.StatusServiceUnavailable, openai.ErrTypeAPI, "rate_limiter_unavailable",
			"Rate limiting backend is unavailable, please retry")
		e.RetryAfter = time.Second
		return e
	default:
		what := "requests per minute (RPM)"
		if d.Dimension == ratelimit.DimTPM {
			what = "tokens per minute (TPM)"
		}
		e := openai.NewHTTPError(http.StatusTooManyRequests, openai.ErrTypeRateLimit, "rate_limit_exceeded",
			"Rate limit reached for "+what+". Please retry after the time given in Retry-After.")
		e.RetryAfter = max(d.RetryAfter, time.Millisecond)
		return e
	}
}
