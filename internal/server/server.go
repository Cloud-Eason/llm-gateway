// Package server manages the HTTP server lifecycle: middleware, health checks and graceful shutdown.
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
	adminSrv   *http.Server // nil when the Admin API is not configured
	adminAddr  string
	adminBound atomic.Pointer[string] // actual Admin listen address, readable after Serve
	baseCancel context.CancelFunc
	ready      atomic.Bool
}

// Option customizes the Server.
type Option func(*options)

type options struct {
	metrics   http.Handler
	admin     http.Handler
	adminAddr string
}

// WithMetrics exposes Prometheus metrics at GET /metrics.
func WithMetrics(h http.Handler) Option {
	return func(o *options) { o.metrics = h }
}

// WithAdmin serves the Admin API on a separate port. It shares the middleware chain and graceful shutdown with the main port.
func WithAdmin(addr string, h http.Handler) Option {
	return func(o *options) { o.adminAddr, o.admin = addr, h }
}

// New builds the server around the main handler. Health checks and /metrics bypass the middleware (to keep them out of the access log).
func New(cfg config.ServerConfig, app http.Handler, log *slog.Logger, opts ...Option) *Server {
	s := &Server{cfg: cfg, log: log}
	var o options
	for _, opt := range opts {
		opt(&o)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { // liveness probe: the process being alive is enough
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) { // readiness probe: switches to 503 first on shutdown
		if !s.ready.Load() {
			http.Error(w, "draining", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ready"))
	})
	if o.metrics != nil {
		// Same port as the API: the gateway is exposed only on the internal network. If the gateway is ever exposed externally, move /metrics to a separate port,
		// because metrics include tenant names and cost information.
		mux.Handle("GET /metrics", o.metrics)
	}
	mux.Handle("/", Chain(app, RequestID(log), AccessLog, Recoverer))

	// Every request's context derives from baseCtx: it is canceled when graceful shutdown times out,
	// so in-flight upstream requests are aborted rather than left running in the background after Close() cuts them off.
	baseCtx, cancel := context.WithCancel(context.Background())
	s.baseCancel = cancel
	s.httpSrv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		IdleTimeout:       cfg.IdleTimeout,
		// ReadTimeout / WriteTimeout are deliberately unset: they are hard per-request limits
		// that would cut SSE streams lasting several minutes. Instead:
		//   - request body read timeout: controlled separately in the handler via ResponseController.SetReadDeadline;
		//   - write timeout: the deadline is refreshed before each chunk is written (see api/sse.go);
		//   - overall duration: bounded by the upstream total timeout (ctx).
		BaseContext: func(net.Listener) context.Context { return baseCtx },
		ErrorLog:    slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
	if o.admin != nil {
		s.adminAddr = o.adminAddr
		s.adminSrv = &http.Server{
			Handler:           Chain(o.admin, RequestID(log.With(slog.String("listener", "admin"))), AccessLog, Recoverer),
			ReadHeaderTimeout: cfg.ReadHeaderTimeout,
			ReadTimeout:       30 * time.Second, // the admin API has no long-lived streaming responses, so an overall timeout is fine
			WriteTimeout:      30 * time.Second,
			IdleTimeout:       cfg.IdleTimeout,
			BaseContext:       func(net.Listener) context.Context { return baseCtx },
			ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
		}
	}
	return s
}

// AdminAddr returns the address the Admin API actually listens on (available after Serve; used by tests configured with :0).
func (s *Server) AdminAddr() string {
	if a := s.adminBound.Load(); a != nil {
		return *a
	}
	return ""
}

// Ready reports whether new traffic is accepted (for tests).
func (s *Server) Ready() bool { return s.ready.Load() }

// Run listens on the configured address until ctx is canceled, then shuts down gracefully.
func (s *Server) Run(ctx context.Context) error {
	ln, err := net.Listen("tcp", s.cfg.Addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", s.cfg.Addr, err)
	}
	return s.Serve(ctx, ln)
}

// Serve serves on the given listener and shuts down gracefully when ctx is canceled.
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
	case err := <-errCh: // unexpected exit (Shutdown has not been called yet)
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

// shutdown steps:
//  1. /readyz returns 503, so the load balancer stops forwarding new requests;
//  2. wait DrainDelay to cover the LB health-check interval;
//  3. Shutdown: close the listener (no new connections), close idle connections, and wait for in-flight requests (including SSE streams) to finish;
//  4. if still not done after ShutdownTimeout: cancel all request contexts (aborting upstream calls) and force-close connections.
//
// In deployment, docker-compose's stop_grace_period / K8s's terminationGracePeriodSeconds
// must exceed DrainDelay + ShutdownTimeout, or the process is SIGKILLed before graceful shutdown completes.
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

	// Both listeners shut down in parallel, sharing the same timeout.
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
