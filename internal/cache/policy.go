package cache

import (
	"strings"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
)

// HeaderCache 既是请求头（客户端声明缓存意愿），也是响应头（HIT-EXACT / HIT-SEMANTIC / MISS / BYPASS / COALESCED）。
const HeaderCache = "X-Gateway-Cache"

// Mode 是客户端通过 X-Gateway-Cache 请求头声明的缓存意愿（DESIGN.md §16.5）。
type Mode int

const (
	ModeDefault Mode = iota // 未声明：只有 temperature 显式为 0 才使用缓存
	ModeAllow               // 显式允许：不论 temperature
	ModeBypass              // 不读也不写
	ModeRefresh             // 不读但写入（强制刷新）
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

// SemanticMode 是别名的语义缓存开关（DESIGN.md §16.9）。
type SemanticMode int

const (
	SemanticOff   SemanticMode = iota
	SemanticOptIn              // 只对开启了语义缓存的租户生效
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

// Policy 是一个别名的缓存配置。
type Policy struct {
	Enabled                 bool
	TTL                     time.Duration
	ImplicitTemperatureZero bool // 未声明意愿时，temperature 显式为 0 的请求使用缓存
	Semantic                SemanticMode
	SemanticThreshold       float64
}

// Decision 是一个请求对缓存的读写资格。
type Decision struct {
	Read, Write bool
	Semantic    bool // 允许查询和写入语义缓存（在 Read/Write 的基础上）
}

// Decide 判断资格。temperature = 0 的输出也不完全确定，缓存会让它变成确定的：
// 因此只有客户端显式允许，或者 temperature 显式为 0（并且别名没有关闭这条规则）时才使用缓存。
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
