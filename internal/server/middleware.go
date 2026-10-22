package server

import (
	"log/slog"
	"net/http"
	"runtime/debug"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/observability"
	"github.com/Cloud-Eason/llm-gateway/internal/openai"
)

const HeaderRequestID = "X-Request-ID"

// Middleware is a standard http.Handler decorator.
type Middleware func(http.Handler) http.Handler

// Chain composes middleware in the order written: Chain(h, a, b) executes a -> b -> h.
func Chain(h http.Handler, mws ...Middleware) http.Handler {
	for i := len(mws) - 1; i >= 0; i-- {
		h = mws[i](h)
	}
	return h
}

// RequestID reuses the client's X-Request-ID (to correlate logs across systems) or generates a new one,
// and stores a logger with the request_id field in the context, so all subsequent logs carry it.
func RequestID(base *slog.Logger) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			id := r.Header.Get(HeaderRequestID)
			if !validRequestID(id) {
				id = observability.NewRequestID()
			}
			w.Header().Set(HeaderRequestID, id)
			ctx := observability.WithRequestID(r.Context(), id)
			ctx = observability.WithRequestInfo(ctx, &observability.RequestInfo{})
			ctx = observability.WithLogger(ctx, base.With(slog.String("request_id", id)))
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// validRequestID prevents log injection: only length-limited printable ASCII is accepted.
func validRequestID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for i := 0; i < len(id); i++ {
		if id[i] < 0x21 || id[i] > 0x7e {
			return false
		}
	}
	return true
}

// AccessLog records each request's status code, bytes and duration.
// A client that disconnects before the response is recorded as 499 (the Nginx convention), to distinguish it from real 5xx.
func AccessLog(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w}
		next.ServeHTTP(rec, r)

		clientGone := r.Context().Err() != nil
		status := rec.status
		if status == 0 {
			status = http.StatusOK
			if clientGone {
				status = 499
			}
		}
		attrs := []any{
			slog.String("method", r.Method),
			slog.String("path", r.URL.Path),
			slog.Int("status", status),
			slog.Int64("bytes", rec.bytes),
			slog.Float64("duration_ms", float64(time.Since(start).Microseconds())/1000),
			slog.Bool("client_canceled", clientGone),
		}
		if info := observability.RequestInfoFrom(r.Context()); info != nil {
			if info.TenantID != "" {
				attrs = append(attrs, slog.String("tenant_id", info.TenantID), slog.String("key_prefix", info.KeyPrefix))
			}
			if info.Attempts != "" {
				attrs = append(attrs, slog.String("upstream_attempts", info.Attempts), slog.Bool("fallback", info.Fallback))
			}
		}
		observability.LoggerFrom(r.Context()).Info("http request", attrs...)
	})
}

// Recoverer catches handler panics so a bug in a single request cannot bring down the whole process.
func Recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w}
		defer func() {
			v := recover()
			if v == nil {
				return
			}
			if v == http.ErrAbortHandler { // the conventional "abort response" signal; leave it to net/http
				panic(v)
			}
			observability.LoggerFrom(r.Context()).Error("panic in handler",
				slog.Any("panic", v), slog.String("stack", string(debug.Stack())))
			if rec.status == 0 {
				openai.WriteError(rec, openai.NewHTTPError(http.StatusInternalServerError, openai.ErrTypeAPI, "internal_error", "Internal server error"))
			}
		}()
		next.ServeHTTP(rec, r)
	})
}

// statusRecorder records the status code and bytes written.
// Implementing Unwrap() is essential: http.ResponseController uses it to reach the underlying connection to Flush / set deadlines;
// otherwise SSE would be buffered.
type statusRecorder struct {
	http.ResponseWriter
	status int
	bytes  int64
}

func (s *statusRecorder) WriteHeader(code int) {
	if s.status == 0 {
		s.status = code
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	n, err := s.ResponseWriter.Write(b)
	s.bytes += int64(n)
	return n, err
}

func (s *statusRecorder) Unwrap() http.ResponseWriter { return s.ResponseWriter }
