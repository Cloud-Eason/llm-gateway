// Package observability 提供结构化日志、请求上下文与 Prometheus 指标。Phase 8（可选）会在这里加入 tracing。
package observability

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"strings"
)

// NewLogger 创建 slog 日志器。format: json | text。
func NewLogger(w io.Writer, level, format string) (*slog.Logger, error) {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(level)); err != nil {
		return nil, fmt.Errorf("invalid log level %q: %w", level, err)
	}
	opts := &slog.HandlerOptions{Level: lvl}
	switch strings.ToLower(format) {
	case "", "json":
		return slog.New(slog.NewJSONHandler(w, opts)), nil
	case "text":
		return slog.New(slog.NewTextHandler(w, opts)), nil
	default:
		return nil, fmt.Errorf("invalid log format %q (want json or text)", format)
	}
}

type loggerKey struct{}
type requestIDKey struct{}

// WithLogger 把带有请求维度字段（request_id 等）的 logger 放进 context。
func WithLogger(ctx context.Context, l *slog.Logger) context.Context {
	return context.WithValue(ctx, loggerKey{}, l)
}

// LoggerFrom 取出请求级 logger；没有时退回全局默认 logger。
func LoggerFrom(ctx context.Context) *slog.Logger {
	if l, ok := ctx.Value(loggerKey{}).(*slog.Logger); ok {
		return l
	}
	return slog.Default()
}

func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDKey{}, id)
}

// RequestIDFrom 返回当前请求的 request_id（Phase 7 写入 Kafka 用量事件时用作幂等键）。
func RequestIDFrom(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey{}).(string)
	return id
}

// NewRequestID 生成 128 位随机 ID。
func NewRequestID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// RequestInfo 是请求级的可变字段容器。由最外层中间件创建并放入 context，
// 内层（如认证中间件）写入，外层的访问日志在请求结束时读取——
// 内层通过 r.WithContext 派生的新 context 对外层不可见，所以需要一个共享的指针。
type RequestInfo struct {
	TenantID  string
	KeyPrefix string
	// Attempts 是上游尝试的完整记录（与 X-Gateway-Attempts 同格式），Fallback 表示由非首选目标服务。
	Attempts string
	Fallback bool
}

type requestInfoKey struct{}

func WithRequestInfo(ctx context.Context, info *RequestInfo) context.Context {
	return context.WithValue(ctx, requestInfoKey{}, info)
}

// RequestInfoFrom 返回请求级字段容器；没有时返回 nil。
func RequestInfoFrom(ctx context.Context) *RequestInfo {
	info, _ := ctx.Value(requestInfoKey{}).(*RequestInfo)
	return info
}
