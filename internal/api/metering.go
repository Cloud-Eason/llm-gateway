package api

import (
	"net/http"
	"strconv"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/auth"
	"github.com/Cloud-Eason/llm-gateway/internal/cache"
	"github.com/Cloud-Eason/llm-gateway/internal/metering"
	"github.com/Cloud-Eason/llm-gateway/internal/observability"
	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/pricing"
	"github.com/Cloud-Eason/llm-gateway/internal/router"
)

// meterRequest publishes the usage event of a request that went through routing (DESIGN.md §17.1). It runs in the
// finalization defer, after settlement; Publish never blocks.
func (h *ChatHandler) meterRequest(r *http.Request, p *auth.Principal, alias string, stream bool, start time.Time,
	res result, promptEst, reserved int64, cc *cacheCtx) {

	e := h.newEvent(r, p, alias, stream, start, res.status, res.ttft)
	e.ErrorType = res.errCode
	rep := res.report
	if rep == nil {
		rep = &router.Report{}
	}
	if rep.Served != nil {
		e.Provider, e.UpstreamModel, e.Price = rep.Served.Provider, rep.Served.Model, priceOf(rep.Served.Price)
	}
	e.Fallback = rep.Fallback
	e.Usage = eventUsage(res, promptEst, reserved)
	if res.coalesced {
		e.Cache = metering.CacheCoalesced
		if cc != nil && res.sharedResp != nil {
			e.CostSavedUSD = cc.primary.Price.Cost(res.sharedResp.Usage)
		}
	}
	// The user is billed for the final attempt only (§14.4); every attempt goes to the upstream-side ledger, estimated on
	// its own: the attempt that served the request carries the request's usage, a failed one what the upstream may
	// have billed for it — independent of what the user is charged.
	var last *router.Attempt
	for i := range rep.Attempts {
		a := &rep.Attempts[i]
		if a.Skipped() {
			continue
		}
		last = a
		outcome, u := a.Outcome, failedAttemptUsage(a.Outcome, promptEst)
		if a.Outcome == router.OutcomeOK {
			// The attempt that served the request carries its usage. A stream cut off after its first chunk (upstream
			// failure, idle timeout, client gone) is recorded as partial: the prompt estimate plus the forwarded
			// chunks, the same estimate as user-side settlement (§11.4).
			u = e.Usage
			if res.stage == router.StagePartial {
				outcome = outcomePartial
			}
		}
		price := priceOf(a.Price)
		e.Attempts = append(e.Attempts, metering.Attempt{Provider: a.Provider, UpstreamModel: a.Model, KeyID: a.KeyID,
			Outcome: outcome, Usage: u, Price: price, EstCostUSD: metering.Cost(u, price)})
	}
	if rep.Served == nil && last != nil {
		e.Price = priceOf(last.Price) // a failed request's estimated usage is priced at the target that was tried last
	}
	h.publish(alias, p, e)
}

// meterHit publishes the usage event of a cache hit: no upstream tokens, and the cost the hit saved (§16.7).
func (h *ChatHandler) meterHit(r *http.Request, p *auth.Principal, alias string, stream bool, start time.Time,
	status int, ttft time.Duration, cc *cacheCtx) {

	e := h.newEvent(r, p, alias, stream, start, status, ttft)
	e.Cache = map[string]string{cache.LayerExact: metering.CacheExact, cache.LayerSemantic: metering.CacheSemantic}[cc.hit.Layer]
	e.Provider, e.UpstreamModel = cc.hit.Entry.Provider, cc.hit.Entry.Model
	e.Usage = metering.Usage{Source: metering.UsageNone}
	e.Price = priceOf(cc.primary.Price)
	e.CostSavedUSD = cc.primary.Price.Cost(cc.hit.Resp.Usage)
	h.publish(alias, p, e)
}

func (h *ChatHandler) newEvent(r *http.Request, p *auth.Principal, alias string, stream bool, start time.Time,
	status int, ttft time.Duration) metering.Event {

	return metering.Event{
		SchemaVersion: metering.SchemaVersion, EventID: metering.NewEventID(),
		RequestID: observability.RequestIDFrom(r.Context()), TS: time.Now().UTC(),
		TenantID: p.TenantID, APIKeyID: p.KeyID, Model: alias,
		Status: status, Stream: stream, LatencyMs: time.Since(start).Milliseconds(), TTFTMs: ttft.Milliseconds(),
	}
}

func (h *ChatHandler) publish(alias string, p *auth.Principal, e metering.Event) {
	e.CostUSD = metering.Cost(e.Usage, e.Price)
	if e.CostUSD > 0 {
		h.opts.Metrics.CostUSD.WithLabelValues(alias, p.TenantName).Add(e.CostUSD)
	}
	h.opts.Metering.Publish(e)
}

// outcomePartial marks, in the upstream ledger, the attempt of a stream that ended before completion.
const outcomePartial = "partial"

// eventUsage is the usage billed to the user, by the same rules as user-side settlement (actualUsage, §11.4), so the
// ledger and the quota charge agree: the upstream's usage when it came back, otherwise an estimate by how far the request got.
func eventUsage(res result, promptEst, reserved int64) metering.Usage {
	if res.coalesced {
		return metering.Usage{Source: metering.UsageNone}
	}
	if u := res.usage; u != nil {
		return usageOf(u)
	}
	prompt := int(promptEst)
	switch res.stage {
	case router.StageAwaitingOutput:
		return metering.Usage{Prompt: prompt, Source: metering.UsageEstimated}
	case router.StagePartial:
		return metering.Usage{Prompt: prompt, Completion: res.chunks, Source: metering.UsageEstimated}
	case router.StageComplete:
		return metering.Usage{Prompt: prompt, Completion: int(reserved - promptEst), Source: metering.UsageEstimated}
	default:
		return metering.Usage{Source: metering.UsageNone}
	}
}

// failedAttemptUsage estimates what an attempt that was not the last may have been billed: an upstream that answered
// with a 4xx rejected the request before processing it; any other failure (timeout, 5xx, dropped connection) may have
// processed — and billed — the prompt even though no response arrived (§14.4).
func failedAttemptUsage(outcome string, promptEst int64) metering.Usage {
	if code, err := strconv.Atoi(outcome); err == nil && code >= 400 && code < 500 {
		return metering.Usage{Source: metering.UsageNone}
	}
	return metering.Usage{Prompt: int(promptEst), Source: metering.UsageEstimated}
}

func usageOf(u *openai.Usage) metering.Usage {
	return metering.Usage{Prompt: u.PromptTokens, CachedPrompt: u.CachedPromptTokens(), Completion: u.CompletionTokens,
		Source: metering.UsageReported}
}

func priceOf(p pricing.Price) metering.Price {
	return metering.Price{InputCacheHit: p.InputCacheHit, InputCacheMiss: p.InputCacheMiss, Output: p.Output}
}
