package api

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/provider"
)

var (
	errTTFTTimeout  = errors.New("time to first token exceeded")
	errIdleTimeout  = errors.New("upstream stream idle timeout exceeded")
	errTotalTimeout = errors.New("upstream total timeout exceeded")
)

func newErr(status int, typ, code, msg string, cause error) *openai.HTTPError {
	e := openai.NewHTTPError(status, typ, code, msg)
	e.Err = cause
	return e
}

// toHTTPError 把上游错误映射为对客户端的响应。原则：
//   - 客户端自己的问题（上游 400/422）→ 原样透传 4xx，让调用方修请求；
//   - 网关/上游的问题 → 5xx，且不泄露上游细节（尤其是上游 Key 相关信息）；
//   - 上游 429 不直接转成 429：客户端并没有超出"它自己的"配额，429 留给 Phase 3 的用户侧限流，
//     这里返回 503 + Retry-After，语义是"服务暂时不可用"。
//
// ctx 是本次上游调用的 context，用 context.Cause 区分 TTFT、空闲和总超时。
func toHTTPError(ctx context.Context, err error) *openai.HTTPError {
	switch cause := context.Cause(ctx); {
	case errors.Is(cause, errTTFTTimeout):
		return newErr(http.StatusGatewayTimeout, openai.ErrTypeAPI, "upstream_ttft_timeout", "Upstream did not produce the first token in time", err)
	case errors.Is(cause, errIdleTimeout):
		return newErr(http.StatusGatewayTimeout, openai.ErrTypeAPI, "upstream_idle_timeout", "Upstream stopped sending data", err)
	case errors.Is(cause, errTotalTimeout):
		return newErr(http.StatusGatewayTimeout, openai.ErrTypeAPI, "upstream_timeout", "Upstream request timed out", err)
	}

	var ue *provider.UpstreamError
	if !errors.As(err, &ue) {
		return newErr(http.StatusInternalServerError, openai.ErrTypeAPI, "internal_error", "Internal gateway error", err)
	}
	switch ue.Kind {
	case provider.KindBadRequest:
		status := ue.StatusCode
		if status < 400 || status > 499 {
			status = http.StatusBadRequest
		}
		return newErr(status, openai.ErrTypeInvalidRequest, "upstream_rejected_request", ue.Message, err)
	case provider.KindRateLimited, provider.KindQuota:
		e := newErr(http.StatusServiceUnavailable, openai.ErrTypeAPI, "upstream_unavailable", "Upstream provider is rate limited or out of quota, please retry later", err)
		e.RetryAfter = ue.RetryAfter
		if e.RetryAfter <= 0 {
			e.RetryAfter = time.Second
		}
		return e
	case provider.KindAuth:
		return newErr(http.StatusBadGateway, openai.ErrTypeAPI, "upstream_auth_failed", "Gateway failed to authenticate with the upstream provider", err)
	case provider.KindTimeout:
		return newErr(http.StatusGatewayTimeout, openai.ErrTypeAPI, "upstream_timeout", "Upstream request timed out", err)
	default:
		return newErr(http.StatusBadGateway, openai.ErrTypeAPI, "upstream_error", "Upstream provider returned an error", err)
	}
}

func withTimeoutCause(parent context.Context, d time.Duration, cause error) (context.Context, context.CancelFunc) {
	if d <= 0 {
		return context.WithCancel(parent)
	}
	return context.WithTimeoutCause(parent, d, cause)
}
