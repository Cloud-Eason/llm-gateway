package main

// Panel definitions (DESIGN.md §15.6). After changing them, run make dashboards to regenerate the JSON.

const (
	sel      = `model=~"$model",provider=~"$provider"`
	selModel = `model=~"$model"`
	rate     = `[$__rate_interval]`
)

// Reasons for exemption from the "must return data" check (shared by the check and the panel descriptions).
const (
	exemptSemantic = "No data when the semantic cache is not enabled (embedding profile and EMBEDDING_URL)."
	exemptPhase7   = "No data until Phase 7 (usage metering writes llm_cost_usd_total)."
	exemptBalance  = "No data when no provider has a balance endpoint configured (e.g. mock upstreams)."
)

func dashboardSpec() []row {
	return []row{
		{Title: "Overview", Panels: []panel{
			ts("Requests per second by status", "reqps", 8,
				q(`sum by (status) (rate(llm_requests_total{`+sel+`}`+rate+`))`, "{{status}}")),
			stat("Availability (SLI, 1h)", "percentunit", 4,
				"5xx / (all - 429 - 499). Counts only failures the gateway could not recover (after key switch, retry and fallback).",
				q(`1 - (sum(rate(llm_requests_total{`+sel+`,status=~"5.."}[1h])) / sum(rate(llm_requests_total{`+sel+`,status!~"429|499"}[1h])))`, "")),
			stat("Error budget remaining (30d, SLO 99.5%)", "percentunit", 4, "",
				q(`1 - (sum(increase(llm_requests_total{`+sel+`,status=~"5.."}[30d])) / sum(increase(llm_requests_total{`+sel+`,status!~"429|499"}[30d]))) / 0.005`, "")),
			stat("In-flight requests", "short", 4, "",
				q(`sum(gateway_inflight_requests)`, "")),
			ts("End-to-end latency", "s", 8,
				quantile(0.5, "llm_request_duration_seconds", sel, ""),
				quantile(0.95, "llm_request_duration_seconds", sel, ""),
				quantile(0.99, "llm_request_duration_seconds", sel, "")),
			ts("Time to first token / first content token (P95)", "s", 8,
				quantileAs(0.95, "llm_time_to_first_token_seconds", sel, "", "TTFT p95"),
				quantileAs(0.95, "llm_time_to_first_content_token_seconds", sel, "", "first content p95")),
			ts("Gateway processing time (excludes upstream and resilience waits)", "s", 8,
				quantile(0.5, "gateway_processing_seconds", selModel, ""),
				quantile(0.99, "gateway_processing_seconds", selModel, "")),
			ts("Goroutines", "short", 6,
				q(`sum(go_goroutines{job="gateway"})`, "goroutines")),
		}},
		{Title: "Cost", Panels: []panel{
			ts("Tokens per second by model", "short", 8,
				q(`sum by (model, type) (rate(llm_tokens_total{`+sel+`}`+rate+`))`, "{{model}} {{type}}")),
			exempt(ts("Cost by model (USD/hour)", "currencyUSD", 8,
				q(`sum by (model) (rate(llm_cost_usd_total{`+selModel+`,tenant=~"$tenant"}`+rate+`)) * 3600`, "{{model}}")), exemptPhase7),
			exempt(ts("Cost by tenant (USD/hour)", "currencyUSD", 8,
				q(`sum by (tenant) (rate(llm_cost_usd_total{`+selModel+`,tenant=~"$tenant"}`+rate+`)) * 3600`, "{{tenant}}")), exemptPhase7),
		}},
		{Title: "Cache", Panels: []panel{
			ts("Cache hit ratio by layer", "percentunit", 8,
				q(`sum by (layer) (rate(llm_cache_hits_total`+rate+`)) / ignoring (layer) group_left sum(rate(llm_requests_total{`+sel+`}`+rate+`))`, "{{layer}}")),
			ts("Cache lookups by result", "reqps", 8,
				q(`sum by (layer, result) (rate(llm_cache_lookups_total`+rate+`))`, "{{layer}} {{result}}")),
			ts("Saved upstream cost (USD/hour)", "currencyUSD", 8,
				q(`sum by (model) (rate(llm_cache_saved_cost_usd_total{`+selModel+`}`+rate+`)) * 3600`, "{{model}}")),
			ts("Coalesced requests (singleflight)", "reqps", 8,
				q(`sum by (model) (rate(llm_cache_coalesced_total{`+selModel+`}`+rate+`))`, "{{model}}")),
			exempt(ts("Embedding latency P95 (semantic cache)", "s", 8,
				quantile(0.95, "llm_cache_embedding_seconds", "", "result")), exemptSemantic),
			exempt(ts("Semantic similarity of the nearest neighbour (P10 / P50)", "percentunit", 8,
				quantileAs(0.1, "llm_cache_semantic_similarity", "", "outcome", "{{outcome}} p10"),
				quantileAs(0.5, "llm_cache_semantic_similarity", "", "outcome", "{{outcome}} p50")), exemptSemantic),
		}},
		{Title: "Resilience", Panels: []panel{
			breakerTimeline("Circuit breaker state", 12,
				q(`max by (provider, model) (llm_circuit_breaker_state{`+sel+`})`, "{{provider}}/{{model}}")),
			ts("Fallbacks per second (from → to)", "reqps", 6,
				q(`sum by (from, to) (rate(llm_fallback_total`+rate+`))`, "{{from}} → {{to}}")),
			ts("Recovered requests by mechanism", "reqps", 6,
				q(`sum by (mechanism) (rate(llm_requests_recovered_total{`+selModel+`}`+rate+`))`, "{{mechanism}}")),
			ts("Resilience wait P95 (upstream queue, retry backoff)", "s", 8,
				quantile(0.95, "gateway_resilience_wait_seconds", selModel, "kind")),
			ts("Upstream attempts by outcome", "reqps", 8,
				q(`sum by (provider, outcome) (rate(llm_upstream_attempts_total{provider=~"$provider"}`+rate+`))`, "{{provider}} {{outcome}}")),
			ts("Upstream keys available / cooldowns", "short", 8,
				q(`min by (provider) (llm_upstream_keys_available{provider=~"$provider"})`, "{{provider}} available"),
				q(`sum by (provider, reason) (increase(llm_upstream_key_cooldowns_total{provider=~"$provider"}`+rate+`))`, "{{provider}} cooldown {{reason}}")),
			ts("Rate limit rejections by dimension", "reqps", 8,
				q(`sum by (dimension) (rate(llm_ratelimit_rejections_total`+rate+`))`, "{{dimension}}")),
			ts("Rate limiter Redis: degraded / short-circuited", "short", 8,
				q(`max(llm_ratelimit_degraded)`, "degraded"),
				q(`max(gateway_redis_breaker_state)`, "short-circuited")),
			ts("Rate limiter Redis latency P99", "s", 8,
				quantile(0.99, "gateway_redis_op_duration_seconds", "", "op")),
			exempt(ts("Upstream balance", "short", 12,
				q(`llm_upstream_balance{provider=~"$provider"}`, "{{provider}} {{key_id}} {{currency}}"),
				q(`llm_upstream_balance_alert_threshold{provider=~"$provider"}`, "{{provider}} alert threshold")), exemptBalance),
		}},
	}
}

var variables = []variable{
	{Name: "model", Query: "label_values(llm_requests_total, model)"},
	{Name: "provider", Query: "label_values(llm_requests_total, provider)"},
	// tenant appears only on cost metrics (other metrics carry no tenant label, DESIGN.md §5.8), so it applies only to the cost panels.
	{Name: "tenant", Query: "label_values(llm_cost_usd_total, tenant)"},
}
