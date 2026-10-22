package api

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/provider"
	"github.com/Cloud-Eason/llm-gateway/internal/router"
)

// errIdleTimeout is the cancel cause for the idle timeout between chunks (fired by the handler's timer); TTFT and total timeouts are owned by the executor (router.Err*).
var errIdleTimeout = errors.New("upstream stream idle timeout exceeded")

func newErr(status int, typ, code, msg string, cause error) *openai.HTTPError {
	e := openai.NewHTTPError(status, typ, code, msg)
	e.Err = cause
	return e
}

// toHTTPError maps an upstream error to the response sent to the client. Principles:
//   - client's own problem (upstream 400/422) → pass the 4xx through unchanged so the caller fixes the request;
//   - gateway/upstream problem → 5xx, without leaking upstream details (especially anything about upstream keys);
//   - upstream 429 is not passed through as 429: the client has not exceeded "its own" quota; 429 is reserved for Phase 3 user-side rate limiting,
//     so this returns 503 + Retry-After, meaning "service temporarily unavailable".
//
// ctx is the streaming session's upstream context (for mid-stream errors), used with context.Cause to tell idle timeout from total timeout; nil otherwise.
func toHTTPError(ctx context.Context, err error) *openai.HTTPError {
	var cause error
	if ctx != nil {
		cause = context.Cause(ctx)
	}
	var capErr *router.CapabilityError
	var unavailable *router.UnavailableError
	switch {
	case errors.As(err, &capErr):
		e := newErr(http.StatusBadRequest, openai.ErrTypeInvalidRequest, "model_capability_unsupported",
			"This model does not support the requested feature(s): "+strings.Join(capErr.Need, ", "), err)
		return e
	case errors.As(err, &unavailable):
		e := newErr(http.StatusServiceUnavailable, openai.ErrTypeAPI, "upstream_unavailable",
			"All upstream providers for this model are temporarily unavailable, please retry", err)
		e.RetryAfter = unavailable.RetryAfter
		return e
	case errors.Is(cause, errIdleTimeout):
		return newErr(http.StatusGatewayTimeout, openai.ErrTypeAPI, "upstream_idle_timeout", "Upstream stopped sending data", err)
	case errors.Is(err, router.ErrTTFTTimeout) || errors.Is(cause, router.ErrTTFTTimeout):
		return newErr(http.StatusGatewayTimeout, openai.ErrTypeAPI, "upstream_ttft_timeout", "Upstream did not produce the first token in time", err)
	case errors.Is(err, router.ErrAttemptTimeout) || errors.Is(cause, router.ErrAttemptTimeout):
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
