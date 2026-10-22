package cache

import (
	"strings"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
)

// HeaderCache is both a request header (the client's caching intent) and a response header (HIT-EXACT / HIT-SEMANTIC / MISS / BYPASS / COALESCED).
const HeaderCache = "X-Gateway-Cache"

// Mode is the caching intent the client declares via the X-Gateway-Cache request header (DESIGN.md §16.5).
type Mode int

const (
	ModeDefault Mode = iota // not declared: use the cache only when temperature is explicitly 0
	ModeAllow               // explicitly allowed: regardless of temperature
	ModeBypass              // neither read nor write
	ModeRefresh             // don't read, but write (force refresh)
)

func ParseMode(v string) Mode {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "allow":
		return ModeAllow
	case "bypass":
		return ModeBypass
	case "refresh":
		return ModeRefresh
	default:
		return ModeDefault
	}
}

// SemanticMode is the alias's semantic cache switch (DESIGN.md §16.9).
type SemanticMode int

const (
	SemanticOff   SemanticMode = iota
	SemanticOptIn              // only applies to tenants that have opted into the semantic cache
	SemanticOn
)

func ParseSemanticMode(v string) SemanticMode {
	switch v {
	case "opt_in":
		return SemanticOptIn
	case "on":
		return SemanticOn
	default:
		return SemanticOff
	}
}

// Policy is an alias's cache configuration.
type Policy struct {
	Enabled                 bool
	TTL                     time.Duration
	ImplicitTemperatureZero bool // when no intent is declared, requests with temperature explicitly 0 use the cache
	Semantic                SemanticMode
	SemanticThreshold       float64
}

// Decision is a request's read/write eligibility for the cache.
type Decision struct {
	Read, Write bool
	Semantic    bool // may query and write the semantic cache (on top of Read/Write)
}

// Decide determines eligibility. Output at temperature = 0 isn't fully deterministic either, and caching would make it deterministic:
// so the cache is used only when the client explicitly allows it, or temperature is explicitly 0 (and the alias hasn't disabled that rule).
func Decide(p Policy, mode Mode, req *openai.ChatCompletionRequest, tenantSemantic bool) Decision {
	if !p.Enabled || mode == ModeBypass {
		return Decision{}
	}
	zero := req.Temperature != nil && *req.Temperature == 0
	if mode == ModeDefault && !(p.ImplicitTemperatureZero && zero) {
		return Decision{}
	}
	d := Decision{Read: mode != ModeRefresh, Write: true}
	d.Semantic = p.Semantic == SemanticOn || (p.Semantic == SemanticOptIn && tenantSemantic)
	return d
}
