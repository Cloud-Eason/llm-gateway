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
	"github.com/Cloud-Eason/llm-gateway/internal/pricing"
	"github.com/Cloud-Eason/llm-gateway/internal/provider"
	"github.com/Cloud-Eason/llm-gateway/internal/ratelimit"
	"github.com/Cloud-Eason/llm-gateway/internal/resilience"
)

// Cancel causes for the upstream call context.
var (
	ErrTTFTTimeout    = errors.New("time to first token exceeded")
	ErrAttemptTimeout = errors.New("upstream total timeout exceeded")
)

// CapabilityError: no target under the alias supports the capabilities the request needs (400).
type CapabilityError struct{ Need []string }

func (e *CapabilityError) Error() string {
	return "no target of this model supports: " + strings.Join(e.Need, ", ")
}

// UnavailableError: there are targets able to handle the request, but all are temporarily unavailable (circuit open, all keys cooling down, upstream capacity full); 503 + Retry-After.
type UnavailableError struct{ RetryAfter time.Duration }

func (e *UnavailableError) Error() string { return "all upstream targets are temporarily unavailable" }

// Stage records how far the last attempt got, which determines the actual usage for user-side settlement (DESIGN.md §11.4).
type Stage int

const (
	StageNotGenerated   Stage = iota // error before upstream generated anything: full refund
	StageAwaitingOutput              // request sent; timed out or client disconnected before output: keep the prompt estimate
	StagePartial                     // stream had started, then ended midway
	StageComplete                    // completed normally
)

// Lease is the rate tokens and concurrency slot held by one upstream call (ratelimit.UpstreamGuard).
type Lease interface{ Settle(actual int64) }

// AcquireFunc obtains a Lease for one upstream attempt and returns the time actually spent queueing; returns ratelimit.ErrUpstreamBusy when slots are full.
type AcquireFunc func(ctx context.Context, provider, keyID string, cost int64) (Lease, time.Duration, error)

// GuardAcquire adapts *ratelimit.UpstreamGuard to an AcquireFunc.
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

// ExecConfig: see DESIGN.md §14.
type ExecConfig struct {
	MaxAttempts      int // max attempts per target (including the first); key switches don't count
	MaxKeySwitches   int // max key switches per request
	BackoffBase      time.Duration
	BackoffCap       time.Duration
	BudgetRatio      float64
	MinRetriesPerSec float64
	Breaker          resilience.BreakerConfig
	SlowCallTTFT     time.Duration
	SlowCallUnary    time.Duration
}

// Executor orchestrates a request's execution against upstreams: capability matching → circuit breaker → key selection → upstream slot → call → key switch / retry / fallback.
// Safe for concurrent use; circuit breakers and retry budgets are created per target on first use, with state local to this instance.
type Executor struct {
	providers *provider.Registry
	pools     map[string]*provider.KeyPool
	acquire   AcquireFunc
	cfg       ExecConfig
	m         *observability.Metrics
	log       *slog.Logger
	now       func() time.Time // clock for circuit breakers and retry budgets (injected in tests)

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

// Call is the input to one execution.
type Call struct {
	Route   Route
	Request *openai.ChatCompletionRequest // model is still the alias; each target's model/params/drop_params are applied at execution time
	// PromptEstimate and Reserved are used for the upstream token-bucket reservation and per-attempt settlement.
	PromptEstimate int64
	Reserved       int64
}

// Attempt is the record of one attempt or skip (X-Gateway-Attempts). Provider, Model and Price are kept for metering (DESIGN.md §17.2).
type Attempt struct {
	Target   string
	KeyID    string
	Outcome  string
	Provider string
	Model    string
	Price    pricing.Price
}

// Skipped reports whether the target was skipped (capability, circuit open, no key, no capacity) rather than called.
func (a Attempt) Skipped() bool { return strings.HasPrefix(a.Outcome, "skip(") }

// Report describes how one execution went.
type Report struct {
	Attempts []Attempt
	Served   *Target // target that ultimately served the request; nil on failure
	Fallback bool    // served by a non-primary target of the alias
	Stage    Stage   // on failure, the stage of the last attempt (for user-side settlement)
	Provider string  // provider of the last attempt or skip (for metrics)

	// Latency breakdown (DESIGN.md §15.2): upstream time is the sum of wall-clock time of finished attempts (a successful stream isn't counted before Close;
	// the caller adds it when the stream ends); QueueWait is time queued for an upstream slot, BackoffWait is backoff before retries.
	UpstreamTime time.Duration
	QueueWait    time.Duration
	BackoffWait  time.Duration
	// Recovered is the mechanism that recovered a successful request (key_switch | retry | fallback); empty if nothing failed.
	Recovered string
}

// AttemptsHeader formats the X-Gateway-Attempts value: deepseek/deepseek-flash#k0:502,openai/gpt-4o-mini:skip(capability)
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
	r.Attempts = append(r.Attempts, Attempt{Target: t.ID(), KeyID: keyID, Outcome: outcome, Provider: t.Provider, Model: t.Model, Price: t.Price})
	r.Provider = t.Provider
	m.UpstreamAttempts.WithLabelValues(t.Provider, t.Model, metricOutcome(outcome)).Inc()
}

// Unary executes a non-streaming request.
func (e *Executor) Unary(ctx context.Context, c Call) (*openai.ChatCompletionResponse, *Report, error) {
	res, rep, err := e.run(ctx, c, false)
	return res.resp, rep, err
}

// Stream executes a streaming request, returning once it has the first chunk (commit point). The caller keeps reading and must Close it when done.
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

	// The whole request (all attempts, backoff, fallback) shares a single deadline (DESIGN.md §14.4).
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
		retryAfter      time.Duration // earliest recovery time among unavailable targets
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
				continue targets // upstream capacity full: fall back directly rather than spending the remaining budget waiting on this target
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

			// Failed attempt: release the upstream slot immediately and settle by this attempt's stage, only then back off or switch (DESIGN.md §14.5).
			lease.Settle(attemptUsage(res.stage, c.PromptEstimate))
			lastErr, lastStage = res.err, res.stage
			if ctx.Err() != nil {
				rep.Stage = lastStage
				return attemptResult{}, rep, ctx.Err()
			}
			failedKeys[key.ID] = true
			switch kind := kindOf(res.err); {
			case kind == provider.KindBadRequest:
				// A problem with the request itself: every upstream would behave the same, so no retry and no fallback.
				rep.Stage = lastStage
				return attemptResult{}, rep, res.err
			case isKeyLevel(kind) && switchesLeft > 0:
				// A key switch is not a retry: no backoff, not counted against retries or the retry budget; but at most MaxKeySwitches per request.
				switchesLeft--
				continue
			case kind == provider.KindServer || kind == provider.KindConnection:
				if retries+1 >= e.cfg.MaxAttempts || !bud.TryWithdraw() {
					continue targets
				}
				retries++
				wait := e.jitter(retries)
				if !deadline.IsZero() && time.Until(deadline) < wait+t.Timeouts.TTFT {
					continue targets // remaining budget can't cover a backoff plus another attempt: fall back directly
				}
				if !sleep(ctx, wait) {
					rep.Stage = lastStage
					return attemptResult{}, rep, ctx.Err()
				}
				rep.BackoffWait += wait
			default:
				// Timeout (no retry on the same target), key switches exhausted for a key-level error, protocol error: fall back.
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

// pickPreferring prefers keys that haven't failed for this request yet; if only failed keys remain (e.g. a single key that returned 5xx), it can still retry with one.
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

// attempt makes one call to one key of one target. A streaming call returns the session once it has the first chunk.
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
		// The timer has already fired (the first chunk arrived right at the timeout boundary): treat it uniformly as a TTFT timeout so the semantics are deterministic.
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

// normalize converts a context cancellation into an upstream error carrying the cause: both TTFT timeout and attempt total timeout are KindTimeout.
func normalize(reqCtx, ctx context.Context, providerName string, err error) error {
	if reqCtx.Err() != nil {
		return err // client disconnected: keep Canceled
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

// outcome maps an attempt's result to circuit breaker input (DESIGN.md §14.3). Streams report success at the first chunk and judge slow calls by TTFT.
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
		return resilience.Ignored, false // key-level errors, 400, client cancellation
	}
}

// OutcomeOK is the outcome of the attempt that served the request.
const OutcomeOK = "ok"

// outcomeLabel is the result shown in X-Gateway-Attempts: the status code if there is one, otherwise the error kind.
func outcomeLabel(err error) string {
	if err == nil {
		return OutcomeOK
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

// metricOutcome normalizes a result to a bounded set of metric label values (status codes by class).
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

// attemptUsage is the settlement amount for a failed attempt on the upstream token bucket (same rules as §11.4).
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

// StreamSession is a stream that has passed the commit point: the first chunk has been taken; the caller keeps calling Recv and is responsible for Close.
type StreamSession struct {
	First *openai.ChatCompletionChunk
	// Started is when this upstream attempt began; used at stream end to fill in the successful attempt's upstream time.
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

// Context is this upstream call's context; use context.Cause to tell idle timeout, total timeout, and client disconnect apart.
func (s *StreamSession) Context() context.Context { return s.ctx }

// Cancel aborts the upstream with the given cause (e.g. the idle timeout between chunks).
func (s *StreamSession) Cancel(cause error) { s.cancel(cause) }

// MidStreamFailure is called when upstream fails after the first chunk: it records one failure in the circuit breaker's sliding window (DESIGN.md §14.3).
func (s *StreamSession) MidStreamFailure() { s.breaker.RecordFailure() }

// Close ends the stream and releases the upstream slot based on actual usage; effective only once.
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
