package router

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/observability"
	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/provider"
	"github.com/Cloud-Eason/llm-gateway/internal/ratelimit"
	"github.com/Cloud-Eason/llm-gateway/internal/resilience"
)

// 上游调用 context 的取消原因。
var (
	ErrTTFTTimeout    = errors.New("time to first token exceeded")
	ErrAttemptTimeout = errors.New("upstream total timeout exceeded")
)

// CapabilityError：别名下没有任何目标支持请求所需的能力（400）。
type CapabilityError struct{ Need []string }

func (e *CapabilityError) Error() string {
	return "no target of this model supports: " + strings.Join(e.Need, ", ")
}

// UnavailableError：有能处理请求的目标，但全部暂时不可用（熔断、key 全部冷却、上游容量打满），503 + Retry-After。
type UnavailableError struct{ RetryAfter time.Duration }

func (e *UnavailableError) Error() string { return "all upstream targets are temporarily unavailable" }

// Stage 记录最后一次尝试进行到了哪一步，决定用户侧对账的实际用量（DESIGN.md §11.4）。
type Stage int

const (
	StageNotGenerated   Stage = iota // 上游生成前出错：全额退还
	StageAwaitingOutput              // 请求已发出，拿到输出前超时或客户端断开：保留 prompt 估算
	StagePartial                     // 流已开始后中途结束
	StageComplete                    // 正常完成
)

// Lease 是一次上游调用持有的速率令牌与并发名额（ratelimit.UpstreamGuard）。
type Lease interface{ Settle(actual int64) }

// AcquireFunc 为一次上游尝试取得 Lease，并返回其中真正排队等待的时间；名额打满时返回 ratelimit.ErrUpstreamBusy。
type AcquireFunc func(ctx context.Context, provider, keyID string, cost int64) (Lease, time.Duration, error)

// GuardAcquire 把 *ratelimit.UpstreamGuard 适配为 AcquireFunc。
func GuardAcquire(g *ratelimit.UpstreamGuard) AcquireFunc {
	return func(ctx context.Context, provider, keyID string, cost int64) (Lease, time.Duration, error) {
		l, err := g.Acquire(ctx, provider, keyID, cost)
		if err != nil {
			return nil, 0, err
		}
		return leaseFunc(l.Release), l.Waited(), nil
	}
}

type leaseFunc func(int64)

func (f leaseFunc) Settle(actual int64) { f(actual) }

// ExecConfig 见 DESIGN.md §14。
type ExecConfig struct {
	MaxAttempts      int // 每个目标最多尝试次数（含首次），换 key 不计入
	MaxKeySwitches   int // 每个请求最多换 key 的次数
	BackoffBase      time.Duration
	BackoffCap       time.Duration
	BudgetRatio      float64
	MinRetriesPerSec float64
	Breaker          resilience.BreakerConfig
	SlowCallTTFT     time.Duration
	SlowCallUnary    time.Duration
}

// Executor 编排一次请求在上游上的执行：能力匹配 → 熔断 → 选 key → 上游名额 → 调用 → 换 key / 重试 / fallback。
// 并发安全；熔断器与重试预算按目标在首次使用时创建，状态只在本实例内。
type Executor struct {
	providers *provider.Registry
	pools     map[string]*provider.KeyPool
	acquire   AcquireFunc
	cfg       ExecConfig
	m         *observability.Metrics
	log       *slog.Logger
	now       func() time.Time // 熔断器与重试预算的时钟（测试注入）

	mu       sync.Mutex
	breakers map[string]*resilience.Breaker
	budgets  map[string]*resilience.RetryBudget
	rnd      *rand.Rand
}

type ExecutorOptions struct {
	Config  ExecConfig
	Metrics *observability.Metrics
	Logger  *slog.Logger
	Now     func() time.Time
}

func NewExecutor(reg *provider.Registry, pools map[string]*provider.KeyPool, acquire AcquireFunc, opts ExecutorOptions) *Executor {
	if opts.Metrics == nil {
		opts.Metrics = observability.NewMetrics()
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Config.MaxAttempts < 1 {
		opts.Config.MaxAttempts = 1
	}
	return &Executor{
		providers: reg, pools: pools, acquire: acquire, cfg: opts.Config, m: opts.Metrics, log: opts.Logger, now: opts.Now,
		breakers: map[string]*resilience.Breaker{}, budgets: map[string]*resilience.RetryBudget{},
		rnd: rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 0x9e3779b97f4a7c15)),
	}
}

func (e *Executor) breaker(t Target) *resilience.Breaker {
	e.mu.Lock()
	defer e.mu.Unlock()
	b, ok := e.breakers[t.ID()]
	if !ok {
		gauge := e.m.CircuitBreakerState.WithLabelValues(t.Provider, t.Model)
		gauge.Set(float64(resilience.Closed))
		b = resilience.NewBreaker(e.cfg.Breaker, e.now, func(from, to resilience.State) {
			gauge.Set(float64(to))
			e.log.Warn("circuit breaker state changed", slog.String("target", t.ID()), slog.String("from", from.String()), slog.String("to", to.String()))
		})
		e.breakers[t.ID()] = b
	}
	return b
}

func (e *Executor) budget(t Target) *resilience.RetryBudget {
	e.mu.Lock()
	defer e.mu.Unlock()
	b, ok := e.budgets[t.ID()]
	if !ok {
		b = resilience.NewRetryBudget(e.cfg.BudgetRatio, e.cfg.MinRetriesPerSec, 10*time.Second, e.now)
		e.budgets[t.ID()] = b
	}
	return b
}

func (e *Executor) jitter(attempt int) time.Duration {
	e.mu.Lock()
	defer e.mu.Unlock()
	return resilience.FullJitter(attempt, e.cfg.BackoffBase, e.cfg.BackoffCap, e.rnd)
}

// Call 是一次执行的输入。
type Call struct {
	Route   Route
	Request *openai.ChatCompletionRequest // model 仍是别名，各目标的 model/params/drop_params 在执行时应用
	// PromptEstimate 与 Reserved 用于上游侧令牌桶的预扣与每次尝试的对账。
	PromptEstimate int64
	Reserved       int64
}

// Attempt 是一次尝试或跳过的记录（X-Gateway-Attempts）。
type Attempt struct {
	Target  string
	KeyID   string
	Outcome string
}

// Report 描述一次执行的过程。
type Report struct {
	Attempts []Attempt
	Served   *Target // 最终服务的目标；失败时为 nil
	Fallback bool    // 由别名的非首选目标服务
	Stage    Stage   // 失败时最后一次尝试的阶段（用户侧对账用）
	Provider string  // 最后一个尝试或跳过的 provider（指标用）

	// 耗时拆分（DESIGN.md §15.2）：上游耗时是已结束的尝试的墙钟时间之和（成功的流在 Close 之前未计入，
	// 由调用方在流结束时补上）；QueueWait 是上游名额的排队等待，BackoffWait 是重试前的退避。
	UpstreamTime time.Duration
	QueueWait    time.Duration
	BackoffWait  time.Duration
	// Recovered 是成功请求被救回的机制（key_switch | retry | fallback）；没有失败过时为空。
	Recovered string
}

// AttemptsHeader 格式化为 X-Gateway-Attempts：deepseek/deepseek-flash#k0:502,openai/gpt-4o-mini:skip(capability)
func (r *Report) AttemptsHeader() string {
	parts := make([]string, len(r.Attempts))
	for i, a := range r.Attempts {
		if a.KeyID != "" {
			parts[i] = a.Target + "#" + a.KeyID + ":" + a.Outcome
		} else {
			parts[i] = a.Target + ":" + a.Outcome
		}
	}
	return strings.Join(parts, ",")
}

func (r *Report) add(m *observability.Metrics, t Target, keyID, outcome string) {
	r.Attempts = append(r.Attempts, Attempt{Target: t.ID(), KeyID: keyID, Outcome: outcome})
	r.Provider = t.Provider
	m.UpstreamAttempts.WithLabelValues(t.Provider, t.Model, metricOutcome(outcome)).Inc()
}

// Unary 执行一次非流式请求。
func (e *Executor) Unary(ctx context.Context, c Call) (*openai.ChatCompletionResponse, *Report, error) {
	res, rep, err := e.run(ctx, c, false)
	return res.resp, rep, err
}

// Stream 执行一次流式请求，在拿到首个 chunk（提交点）时返回。调用方负责继续读取并在结束时 Close。
func (e *Executor) Stream(ctx context.Context, c Call) (*StreamSession, *Report, error) {
	res, rep, err := e.run(ctx, c, true)
	return res.sess, rep, err
}

type attemptResult struct {
	resp  *openai.ChatCompletionResponse
	sess  *StreamSession
	err   error
	stage Stage
	ttft  time.Duration
	dur   time.Duration
}

func (e *Executor) run(ctx context.Context, c Call, stream bool) (attemptResult, *Report, error) {
	rep := &Report{}
	targets := c.Route.Targets
	need := RequiredCapabilities(c.Request)
	capable := false
	for _, t := range targets {
		capable = capable || t.supports(need)
	}
	if !capable {
		return attemptResult{}, rep, &CapabilityError{Need: need}
	}

	// 整个请求（所有尝试、退避、fallback）共享一个截止时间（DESIGN.md §14.4）。
	budget := c.Route.Timeout
	if budget <= 0 {
		for _, t := range targets {
			budget = max(budget, t.Timeouts.Total)
		}
	}
	var deadline time.Time
	if budget > 0 {
		deadline = time.Now().Add(budget)
	}
	var (
		lastErr         error
		lastStage       Stage
		retryAfter      time.Duration // 不可用目标中最早的恢复时间
		switchesLeft    = e.cfg.MaxKeySwitches
		reachedUpstream bool
	)
	noteUnavailable := func(d time.Duration) {
		if d > 0 && (retryAfter == 0 || d < retryAfter) {
			retryAfter = d
		}
	}

targets:
	for ti, t := range targets {
		if !t.supports(need) {
			rep.add(e.m, t, "", "skip(capability)")
			continue
		}
		p, ok := e.providers.Get(t.Provider)
		pool := e.pools[t.Provider]
		if !ok || pool == nil {
			rep.add(e.m, t, "", "skip(no_key)")
			continue
		}
		upReq, err := c.Request.WithModel(t.Model).WithDefaults(t.Params)
		if err != nil {
			return attemptResult{}, rep, err
		}
		upReq = upReq.WithoutParams(t.DropParams)
		br, bud := e.breaker(t), e.budget(t)
		bud.Deposit()
		failedKeys := map[string]bool{}
		retries := 0

		for {
			if err := ctx.Err(); err != nil {
				rep.Stage = lastStage
				return attemptResult{}, rep, err
			}
			if !deadline.IsZero() && !time.Now().Before(deadline) {
				lastErr = &provider.UpstreamError{Provider: t.Provider, Kind: provider.KindTimeout, Err: ErrAttemptTimeout}
				break targets
			}
			ticket, err := br.Allow()
			if err != nil {
				rep.add(e.m, t, "", "skip(circuit_open)")
				noteUnavailable(br.RetryAfter())
				continue targets
			}
			key, err := pickPreferring(ctx, pool, failedKeys)
			if err != nil {
				ticket.Done(resilience.Ignored, false)
				rep.add(e.m, t, "", "skip(no_key)")
				var nk *provider.NoKeyError
				if errors.As(err, &nk) {
					noteUnavailable(nk.RetryAfter)
				}
				continue targets
			}
			lease, waited, err := e.acquire(ctx, t.Provider, key.ID, c.Reserved)
			rep.QueueWait += waited
			if err != nil {
				ticket.Done(resilience.Ignored, false)
				if ctx.Err() != nil {
					rep.Stage = lastStage
					return attemptResult{}, rep, ctx.Err()
				}
				rep.add(e.m, t, key.ID, "skip(capacity)")
				noteUnavailable(time.Second)
				continue targets // 上游容量打满：直接 fallback，不在本目标等待剩余预算
			}

			reachedUpstream = true
			res := e.attempt(ctx, t, p, key, upReq, deadline, stream)
			rep.UpstreamTime += res.dur
			pool.Report(ctx, key, res.err)
			ticket.Done(e.outcome(res, stream))
			rep.add(e.m, t, key.ID, outcomeLabel(res.err))

			if res.err == nil {
				rep.Served = &targets[ti]
				rep.Fallback = ti > 0
				switch {
				case rep.Fallback:
					rep.Recovered = "fallback"
				case retries > 0:
					rep.Recovered = "retry"
				case len(failedKeys) > 0:
					rep.Recovered = "key_switch"
				}
				if rep.Fallback {
					e.m.Fallbacks.WithLabelValues(targets[0].Provider, t.Provider).Inc()
				}
				if stream {
					res.sess.lease, res.sess.breaker = lease, br
				} else {
					lease.Settle(unaryUsage(res.resp, c.Reserved))
				}
				return res, rep, nil
			}

			// 失败的尝试：立即归还上游名额并按本次阶段对账，然后才退避或切换（DESIGN.md §14.5）。
			lease.Settle(attemptUsage(res.stage, c.PromptEstimate))
			lastErr, lastStage = res.err, res.stage
			if ctx.Err() != nil {
				rep.Stage = lastStage
				return attemptResult{}, rep, ctx.Err()
			}
			failedKeys[key.ID] = true
			switch kind := kindOf(res.err); {
			case kind == provider.KindBadRequest:
				// 请求本身的问题：换哪个上游都一样，不重试也不 fallback。
				rep.Stage = lastStage
				return attemptResult{}, rep, res.err
			case isKeyLevel(kind) && switchesLeft > 0:
				// 换 key 不是重试：不退避、不计入重试次数和重试预算；但每个请求最多换 MaxKeySwitches 次。
				switchesLeft--
				continue
			case kind == provider.KindServer || kind == provider.KindConnection:
				if retries+1 >= e.cfg.MaxAttempts || !bud.TryWithdraw() {
					continue targets
				}
				retries++
				wait := e.jitter(retries)
				if !deadline.IsZero() && time.Until(deadline) < wait+t.Timeouts.TTFT {
					continue targets // 剩余预算不够一次退避加一次尝试：直接 fallback
				}
				if !sleep(ctx, wait) {
					rep.Stage = lastStage
					return attemptResult{}, rep, ctx.Err()
				}
				rep.BackoffWait += wait
			default:
				// 超时（不在同一目标上重试）、key 级错误换 key 次数用尽、协议错误：fallback。
				continue targets
			}
		}
	}

	rep.Stage = lastStage
	if !reachedUpstream || lastErr == nil {
		return attemptResult{}, rep, &UnavailableError{RetryAfter: max(retryAfter, time.Second)}
	}
	return attemptResult{}, rep, lastErr
}

// pickPreferring 优先选本请求还没有失败过的 key；只剩失败过的 key 时（例如只有一个 key 且是 5xx），仍然可以用它重试。
func pickPreferring(ctx context.Context, pool *provider.KeyPool, failed map[string]bool) (provider.Key, error) {
	k, err := pool.Pick(ctx, failed)
	if err != nil && len(failed) > 0 {
		var nk *provider.NoKeyError
		if errors.As(err, &nk) {
			return pool.Pick(ctx, nil)
		}
	}
	return k, err
}

// attempt 对一个目标的一个 key 发起一次调用。流式调用在拿到首个 chunk 时返回会话。
func (e *Executor) attempt(reqCtx context.Context, t Target, p provider.Provider, key provider.Key,
	req *openai.ChatCompletionRequest, deadline time.Time, stream bool) attemptResult {

	start := time.Now()
	attemptDeadline := deadline
	if t.Timeouts.Total > 0 && (attemptDeadline.IsZero() || start.Add(t.Timeouts.Total).Before(attemptDeadline)) {
		attemptDeadline = start.Add(t.Timeouts.Total)
	}
	ctx, cancel := context.WithCancelCause(reqCtx)
	cancelDeadline := func() {}
	if !attemptDeadline.IsZero() {
		ctx, cancelDeadline = context.WithDeadlineCause(ctx, attemptDeadline, ErrAttemptTimeout)
	}
	cleanup := func() { cancelDeadline(); cancel(nil) }

	fail := func(err error) attemptResult {
		cleanup()
		err = normalize(reqCtx, ctx, t.Provider, err)
		return attemptResult{err: err, stage: stageOf(reqCtx, err), dur: time.Since(start)}
	}

	if !stream {
		resp, err := p.ChatCompletion(ctx, key.Secret, req)
		if err != nil {
			return fail(err)
		}
		cleanup()
		return attemptResult{resp: resp, stage: StageComplete, dur: time.Since(start)}
	}

	var ttftTimer *time.Timer
	if t.Timeouts.TTFT > 0 {
		ttftTimer = time.AfterFunc(t.Timeouts.TTFT, func() { cancel(ErrTTFTTimeout) })
	}
	stopTTFT := func() bool { return ttftTimer == nil || ttftTimer.Stop() }
	s, err := p.ChatCompletionStream(ctx, key.Secret, req)
	if err != nil {
		stopTTFT()
		return fail(err)
	}
	first, err := s.Recv()
	if err == nil && !stopTTFT() {
		// 计时器已经触发（首个 chunk 恰好卡在超时边界到达）：统一按 TTFT 超时处理，保证语义确定。
		err = context.Cause(ctx)
	}
	stopTTFT()
	if errors.Is(err, io.EOF) {
		err = &provider.UpstreamError{Provider: t.Provider, Kind: provider.KindProtocol, Message: "upstream stream ended without any chunk"}
	}
	if err != nil {
		_ = s.Close()
		return fail(err)
	}
	ttft := time.Since(start)
	return attemptResult{
		sess:  &StreamSession{First: first, Started: start, stream: s, ctx: ctx, cancel: cancel, cancelDeadline: cancelDeadline},
		stage: StagePartial, ttft: ttft,
	}
}

// normalize 把 context 取消转换为带原因的上游错误：TTFT 超时与尝试总超时都是 KindTimeout。
func normalize(reqCtx, ctx context.Context, providerName string, err error) error {
	if reqCtx.Err() != nil {
		return err // 客户端断开：保持 Canceled
	}
	if cause := context.Cause(ctx); errors.Is(cause, ErrTTFTTimeout) || errors.Is(cause, ErrAttemptTimeout) {
		return &provider.UpstreamError{Provider: providerName, Kind: provider.KindTimeout, Err: cause}
	}
	return err
}

func stageOf(reqCtx context.Context, err error) Stage {
	if reqCtx.Err() != nil || kindOf(err) == provider.KindTimeout {
		return StageAwaitingOutput
	}
	return StageNotGenerated
}

func kindOf(err error) provider.ErrorKind {
	var ue *provider.UpstreamError
	if errors.As(err, &ue) {
		return ue.Kind
	}
	return provider.KindUnknown
}

func isKeyLevel(k provider.ErrorKind) bool {
	return k == provider.KindRateLimited || k == provider.KindQuota || k == provider.KindAuth
}

// outcome 把一次尝试的结果映射为熔断器的输入（DESIGN.md §14.3）。流式在首个 chunk 时上报成功并按 TTFT 判断慢调用。
func (e *Executor) outcome(res attemptResult, stream bool) (resilience.Outcome, bool) {
	if res.err == nil {
		if stream {
			return resilience.Success, e.cfg.SlowCallTTFT > 0 && res.ttft > e.cfg.SlowCallTTFT
		}
		return resilience.Success, e.cfg.SlowCallUnary > 0 && res.dur > e.cfg.SlowCallUnary
	}
	switch kindOf(res.err) {
	case provider.KindServer, provider.KindTimeout, provider.KindConnection, provider.KindProtocol:
		return resilience.Failure, false
	default:
		return resilience.Ignored, false // key 级错误、400、客户端取消
	}
}

// outcomeLabel 是 X-Gateway-Attempts 中的结果：有状态码用状态码，否则用错误种类。
func outcomeLabel(err error) string {
	if err == nil {
		return "ok"
	}
	var ue *provider.UpstreamError
	if errors.As(err, &ue) {
		if ue.StatusCode != 0 {
			return strconv.Itoa(ue.StatusCode)
		}
		return ue.Kind.String()
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	return "error"
}

// metricOutcome 把结果归一为有限的指标标签值（状态码按类别）。
func metricOutcome(label string) string {
	if n, err := strconv.Atoi(label); err == nil {
		switch {
		case n == 429:
			return "rate_limited"
		case n == 401 || n == 403:
			return "auth"
		case n == 402:
			return "quota"
		case n >= 500:
			return "server"
		default:
			return "bad_request"
		}
	}
	return strings.NewReplacer("(", "_", ")", "").Replace(label)
}

func unaryUsage(resp *openai.ChatCompletionResponse, reserved int64) int64 {
	if resp != nil && resp.Usage != nil {
		return int64(resp.Usage.PromptTokens + resp.Usage.CompletionTokens)
	}
	return reserved
}

// attemptUsage 是失败尝试在上游令牌桶上的对账金额（规则同 §11.4）。
func attemptUsage(s Stage, promptEstimate int64) int64 {
	if s == StageAwaitingOutput {
		return promptEstimate
	}
	return 0
}

func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// StreamSession 是已经越过提交点的流：首个 chunk 已经取出，调用方继续 Recv 并负责 Close。
type StreamSession struct {
	First *openai.ChatCompletionChunk
	// Started 是这次上游尝试开始的时间；流结束时用它补上成功那次尝试的上游耗时。
	Started        time.Time
	stream         provider.Stream
	ctx            context.Context
	cancel         context.CancelCauseFunc
	cancelDeadline context.CancelFunc
	lease          Lease
	breaker        *resilience.Breaker
	once           sync.Once
}

func (s *StreamSession) Recv() (*openai.ChatCompletionChunk, error) { return s.stream.Recv() }

// Context 是这次上游调用的 context，用 context.Cause 区分空闲超时、总超时与客户端断开。
func (s *StreamSession) Context() context.Context { return s.ctx }

// Cancel 以给定原因中断上游（例如 chunk 间空闲超时）。
func (s *StreamSession) Cancel(cause error) { s.cancel(cause) }

// MidStreamFailure 在首个 chunk 之后上游失败时调用：向熔断器的滑动窗口追加一次失败（DESIGN.md §14.3）。
func (s *StreamSession) MidStreamFailure() { s.breaker.RecordFailure() }

// Close 结束流并按实际用量释放上游名额；只生效一次。
func (s *StreamSession) Close(actual int64) {
	s.once.Do(func() {
		_ = s.stream.Close()
		s.cancelDeadline()
		s.cancel(nil)
		if s.lease != nil {
			s.lease.Settle(actual)
		}
	})
}
