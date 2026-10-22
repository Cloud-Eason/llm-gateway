package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/auth"
	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/provider"
	"github.com/Cloud-Eason/llm-gateway/internal/ratelimit"
)

// Settler 按实际用量对账（*ratelimit.Reservation 实现它）。
type Settler interface{ Settle(actual int64) }

// ReserveFunc 是用户侧限流。生产环境由 LimiterReserve 适配 *ratelimit.Limiter，测试注入 fake 以观察对账金额。
type ReserveFunc func(ctx context.Context, keyID string, lim ratelimit.Limits, cost int64) (ratelimit.Decision, Settler)

// AcquireFunc 为一次上游调用取得速率令牌和并发许可；返回的 Settler 在调用结束时按实际用量释放。
type AcquireFunc func(ctx context.Context, provider, keyID string, cost int64) (Settler, error)

func LimiterReserve(l *ratelimit.Limiter) ReserveFunc {
	return func(ctx context.Context, keyID string, lim ratelimit.Limits, cost int64) (ratelimit.Decision, Settler) {
		d, r := l.Reserve(ctx, keyID, lim, cost)
		return d, r
	}
}

func GuardAcquire(g *ratelimit.UpstreamGuard) AcquireFunc {
	return func(ctx context.Context, provider, keyID string, cost int64) (Settler, error) {
		lease, err := g.Acquire(ctx, provider, keyID, cost)
		if err != nil {
			return nil, err
		}
		return releaser{lease}, nil
	}
}

type releaser struct{ l *ratelimit.Lease }

func (r releaser) Settle(actual int64) { r.l.Release(actual) }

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

// stage 记录请求进行到了哪一步，决定对账时的实际用量（DESIGN.md §11.4）。
type stage int

const (
	// stageNotGenerated：上游生成前出错（非 2xx、连接失败、上游容量不足）。零值，默认全额退还。
	stageNotGenerated stage = iota
	// stageAwaitingOutput：请求已发出，在拿到任何输出之前客户端断开或超时。上游可能已处理 prompt。
	stageAwaitingOutput
	// stagePartial：流已开始，中途断开或出错。
	stagePartial
	// stageComplete：正常完成。
	stageComplete
)

// actualUsage 返回用于对账的实际用量。
func actualUsage(res result, promptEst, reserved int64) int64 {
	if res.usage != nil {
		return int64(res.usage.PromptTokens + res.usage.CompletionTokens)
	}
	switch res.stage {
	case stageAwaitingOutput:
		return promptEst // 只退还输出上限部分
	case stagePartial:
		return promptEst + int64(res.chunks) // 主流上游一个内容 chunk 约等于一个 token
	case stageComplete:
		return reserved // 上游没给 usage：保守地保持预扣量
	default:
		return 0
	}
}

// failedStage 判断“拿到输出之前”的失败属于哪一类：客户端断开或超时意味着请求已经发到上游；
// 其余（上游返回错误、连接失败）视为没有生成。
func failedStage(r *http.Request, ctx context.Context, err error) stage {
	if r.Context().Err() != nil || errors.Is(context.Cause(ctx), errTTFTTimeout) || errors.Is(context.Cause(ctx), errTotalTimeout) {
		return stageAwaitingOutput
	}
	var ue *provider.UpstreamError
	if errors.As(err, &ue) && ue.Kind == provider.KindTimeout {
		return stageAwaitingOutput
	}
	return stageNotGenerated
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

func upstreamBusyError() *openai.HTTPError {
	e := openai.NewHTTPError(http.StatusServiceUnavailable, openai.ErrTypeAPI, "upstream_capacity_exhausted",
		"Upstream capacity is temporarily exhausted, please retry")
	e.RetryAfter = time.Second
	return e
}
