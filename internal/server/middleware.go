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

// Middleware 是标准的 http.Handler 装饰器。
type Middleware func(http.Handler) http.Handler

// Chain 按书写顺序组合中间件：Chain(h, a, b) 的执行顺序是 a -> b -> h。
func Chain(h http.Handler, mws ...Middleware) http.Handler {
	for i := len(mws) - 1; i >= 0; i-- {
		h = mws[i](h)
	}
	return h
}

// RequestID 复用客户端传入的 X-Request-ID（便于跨系统串联日志），否则生成一个新的；
// 并把带 request_id 字段的 logger 放进 context，之后所有日志自动带上它。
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

// validRequestID 防止日志注入：只接受长度受限的可打印 ASCII。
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

// AccessLog 记录每个请求的状态码、字节数和耗时。
// 客户端在响应前断开时记为 499（沿用 Nginx 的约定），便于和真正的 5xx 区分。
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

// Recoverer 捕获 handler 的 panic，避免单个请求的 bug 打垮整个进程。
func Recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w}
		defer func() {
			v := recover()
			if v == nil {
				return
			}
			if v == http.ErrAbortHandler { // 约定的"中止响应"信号，交给 net/http 处理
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

// statusRecorder 记录状态码和写出字节数。
// 实现 Unwrap() 是关键：http.ResponseController 靠它找到底层连接来 Flush / 设置 deadline，
// 否则 SSE 会被缓冲。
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
