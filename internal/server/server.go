// Package server 负责 HTTP 服务器的生命周期：中间件、健康检查与优雅关闭。
package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/config"
)

type Server struct {
	cfg        config.ServerConfig
	log        *slog.Logger
	httpSrv    *http.Server
	adminSrv   *http.Server // 未配置 Admin API 时为 nil
	adminAddr  string
	adminBound atomic.Pointer[string] // Admin 实际监听的地址，Serve 之后可读
	baseCancel context.CancelFunc
	ready      atomic.Bool
}

// Option 定制 Server。
type Option func(*options)

type options struct {
	metrics   http.Handler
	admin     http.Handler
	adminAddr string
}

// WithMetrics 在 GET /metrics 暴露 Prometheus 指标。
func WithMetrics(h http.Handler) Option {
	return func(o *options) { o.metrics = h }
}

// WithAdmin 在独立端口上提供 Admin API。与业务端口共用中间件链和优雅关闭流程。
func WithAdmin(addr string, h http.Handler) Option {
	return func(o *options) { o.adminAddr, o.admin = addr, h }
}

// New 用业务 handler 构建服务器。健康检查和 /metrics 不经过中间件（避免刷屏访问日志）。
func New(cfg config.ServerConfig, app http.Handler, log *slog.Logger, opts ...Option) *Server {
	s := &Server{cfg: cfg, log: log}
	var o options
	for _, opt := range opts {
		opt(&o)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { // 存活探针：进程活着即可
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) { // 就绪探针：关闭时先变 503
		if !s.ready.Load() {
			http.Error(w, "draining", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ready"))
	})
	if o.metrics != nil {
		// 与业务接口同端口：网关只在内网暴露。若需要对外开放网关，应把 /metrics 移到独立端口，
		// 因为指标里带有租户名和成本信息。
		mux.Handle("GET /metrics", o.metrics)
	}
	mux.Handle("/", Chain(app, RequestID(log), AccessLog, Recoverer))

	// 所有请求的 context 都派生自 baseCtx：优雅关闭超时后取消它，
	// 正在进行的上游请求会随之中断，而不是被 Close() 粗暴切断后还在后台跑。
	baseCtx, cancel := context.WithCancel(context.Background())
	s.baseCancel = cancel
	s.httpSrv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		IdleTimeout:       cfg.IdleTimeout,
		// 刻意不设置 ReadTimeout / WriteTimeout：它们是整个请求级别的硬上限，
		// 会直接切断持续数分钟的 SSE 流。替代方案：
		//   - 请求体读取超时：handler 中用 ResponseController.SetReadDeadline 单独控制；
		//   - 写超时：每写一个 chunk 前刷新 deadline（见 api/sse.go）；
		//   - 整体时长：由上游总超时（ctx）兜底。
		BaseContext: func(net.Listener) context.Context { return baseCtx },
		ErrorLog:    slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
	if o.admin != nil {
		s.adminAddr = o.adminAddr
		s.adminSrv = &http.Server{
			Handler:           Chain(o.admin, RequestID(log.With(slog.String("listener", "admin"))), AccessLog, Recoverer),
			ReadHeaderTimeout: cfg.ReadHeaderTimeout,
			ReadTimeout:       30 * time.Second, // 管理接口没有长连接流式响应，可以用整体超时
			WriteTimeout:      30 * time.Second,
			IdleTimeout:       cfg.IdleTimeout,
			BaseContext:       func(net.Listener) context.Context { return baseCtx },
			ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
		}
	}
	return s
}

// AdminAddr 返回 Admin API 实际监听的地址（Serve 之后可用；配置 :0 时用于测试）。
func (s *Server) AdminAddr() string {
	if a := s.adminBound.Load(); a != nil {
		return *a
	}
	return ""
}

// Ready 表示是否接受新流量（测试用）。
func (s *Server) Ready() bool { return s.ready.Load() }

// Run 监听配置的地址，直到 ctx 被取消后执行优雅关闭。
func (s *Server) Run(ctx context.Context) error {
	ln, err := net.Listen("tcp", s.cfg.Addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", s.cfg.Addr, err)
	}
	return s.Serve(ctx, ln)
}

// Serve 在给定 listener 上服务，ctx 取消时优雅关闭。
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	errCh := make(chan error, 2)
	if s.adminSrv != nil {
		aln, err := net.Listen("tcp", s.adminAddr)
		if err != nil {
			_ = ln.Close()
			return fmt.Errorf("listen admin %s: %w", s.adminAddr, err)
		}
		bound := aln.Addr().String()
		s.adminBound.Store(&bound)
		go func() {
			s.log.Info("admin API listening", slog.String("addr", aln.Addr().String()))
			errCh <- s.adminSrv.Serve(aln)
		}()
	}
	go func() {
		s.log.Info("gateway listening", slog.String("addr", ln.Addr().String()))
		errCh <- s.httpSrv.Serve(ln)
	}()
	s.ready.Store(true)

	select {
	case err := <-errCh: // 非预期退出（Shutdown 还没被调用）
		s.ready.Store(false)
		s.baseCancel()
		_ = s.httpSrv.Close()
		if s.adminSrv != nil {
			_ = s.adminSrv.Close()
		}
		return err
	case <-ctx.Done():
	}
	return s.shutdown()
}

// shutdown 的步骤：
//  1. /readyz 返回 503，负载均衡器停止转发新请求；
//  2. 等待 DrainDelay，覆盖 LB 健康检查的探测间隔；
//  3. Shutdown：关闭 listener（不再接受新连接）、关闭空闲连接、等待进行中的请求（含 SSE 流）完成；
//  4. 超过 ShutdownTimeout 仍未完成：取消所有请求 context（中断上游调用）并强制关闭连接。
//
// 部署时 docker-compose 的 stop_grace_period / K8s 的 terminationGracePeriodSeconds
// 必须大于 DrainDelay + ShutdownTimeout，否则进程会在优雅关闭完成前被 SIGKILL。
func (s *Server) shutdown() error {
	s.ready.Store(false)
	s.log.Info("shutdown signal received, draining",
		slog.Duration("drain_delay", s.cfg.DrainDelay), slog.Duration("timeout", s.cfg.ShutdownTimeout))
	if s.cfg.DrainDelay > 0 {
		time.Sleep(s.cfg.DrainDelay)
	}

	timeout := s.cfg.ShutdownTimeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	// 两个监听并行关闭，共用同一个超时。
	adminErr := make(chan error, 1)
	if s.adminSrv != nil {
		go func() { adminErr <- s.adminSrv.Shutdown(ctx) }()
	} else {
		adminErr <- nil
	}
	err := errors.Join(s.httpSrv.Shutdown(ctx), <-adminErr)
	s.baseCancel()
	if err != nil {
		_ = s.httpSrv.Close()
		if s.adminSrv != nil {
			_ = s.adminSrv.Close()
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("graceful shutdown did not finish within %s, in-flight requests were aborted", timeout)
		}
		return err
	}
	s.log.Info("shutdown complete")
	return nil
}
