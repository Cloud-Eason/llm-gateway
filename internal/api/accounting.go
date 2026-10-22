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

// Settler 按实际用量对账（*ratelimit.Reservation 实现它）。
type Settler interface{ Settle(actual int64) }

// ReserveFunc 是用户侧限流。生产环境由 LimiterReserve 适配 *ratelimit.Limiter，测试注入 fake 以观察对账金额。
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

// outputCap 是 TPM 预扣的输出上限（DESIGN.md §11.3）：请求带了 max_tokens 时取它（不超过模型上限），
// 否则取 min(模型 max_output_tokens, default_max_tokens)。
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

// actualUsage 返回用户侧对账的实际用量（DESIGN.md §11.4）。重试与 fallback 中失败的尝试不向用户计费，
// 只看最后一次尝试：成功用 usage，失败按它进行到的阶段。
func actualUsage(res result, promptEst, reserved int64) int64 {
	if res.coalesced {
		return 0 // 由另一个进行中的相同请求服务，没有消耗上游 token（§16.8）
	}
	if res.usage != nil {
		return int64(res.usage.PromptTokens + res.usage.CompletionTokens)
	}
	switch res.stage {
	case router.StageAwaitingOutput:
		return promptEst // 只退还输出上限部分
	case router.StagePartial:
		return promptEst + int64(res.chunks) // 主流上游一个内容 chunk 约等于一个 token
	case router.StageComplete:
		return reserved // 上游没给 usage：保守地保持预扣量
	default:
		return 0
	}
}

// rateLimitError 把被拒绝的限流决定映射为 HTTP 错误。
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
