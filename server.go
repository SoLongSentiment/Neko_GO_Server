package highloadserver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net"
	"time"

	"github.com/valyala/fasthttp"
)

type Server struct {
	cfg        Config
	metrics    *Metrics
	pool       *Pool
	ready      bool
	httpServer *fasthttp.Server
}

type WorkRequest struct {
	Payload string `json:"payload"`
	Rounds  int    `json:"rounds"`
}

type WorkResponse struct {
	Digest     string `json:"digest"`
	Rounds     int    `json:"rounds"`
	QueueDepth int64  `json:"queue_depth"`
}

var (
	rootPath        = []byte("/")
	healthzPath     = []byte("/healthz")
	readyzPath      = []byte("/readyz")
	metricsPath     = []byte("/metrics")
	metricsJSONPath = []byte("/metrics/json")
	workPath        = []byte("/v1/work")
	indexResponse   = struct {
		Service string   `json:"service"`
		Routes  []string `json:"routes"`
	}{
		Service: "highload-server",
		Routes: []string{
			"GET /healthz",
			"GET /readyz",
			"GET /metrics",
			"GET /metrics/json",
			"POST /v1/work",
		},
	}
	healthzResponse = map[string]string{"status": "ok"}
	readyzResponse  = map[string]string{"status": "ready"}
)

func New(cfg Config) *Server {
	metrics := NewMetrics()
	pool := NewPool(cfg.ActionWorkers, cfg.MaxActionWorkers, cfg.PoolShards, cfg.ActionQueueSize, cfg.PoolScaleInterval, metrics)

	server := &Server{
		cfg:     cfg,
		metrics: metrics,
		pool:    pool,
		ready:   true,
	}

	handler := server.handle
	handler = server.wrapConcurrency(handler)
	handler = server.wrapRecover(handler)
	handler = server.wrapMetrics(handler)

	server.httpServer = &fasthttp.Server{
		Name:                          "highload-server",
		Handler:                       handler,
		Concurrency:                   maxInt(cfg.MaxInFlight, 1024),
		ReadTimeout:                   cfg.RequestTimeout,
		WriteTimeout:                  cfg.RequestTimeout,
		IdleTimeout:                   30 * time.Second,
		ReduceMemoryUsage:             true,
		NoDefaultDate:                 true,
		NoDefaultServerHeader:         true,
		DisableHeaderNamesNormalizing: true,
		LogAllErrors:                  false,
	}

	return server
}

func (s *Server) Close() {
	s.ready = false
	s.pool.Close()
}

func (s *Server) Run(ctx context.Context) error {
	listener, err := (&net.ListenConfig{
		KeepAlive: 90 * time.Second,
	}).Listen(ctx, "tcp", s.cfg.HTTPAddr)
	if err != nil {
		return err
	}
	defer listener.Close()

	errCh := make(chan error, 1)
	go func() {
		errCh <- s.httpServer.Serve(listener)
	}()

	select {
	case <-ctx.Done():
		s.ready = false
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.httpServer.ShutdownWithContext(shutdownCtx)
		return nil
	case err := <-errCh:
		if errors.Is(err, net.ErrClosed) {
			return nil
		}
		return err
	}
}

func (s *Server) Serve(listener net.Listener) error {
	return s.httpServer.Serve(listener)
}

func (s *Server) handle(ctx *fasthttp.RequestCtx) {
	path := ctx.Path()
	switch {
	case bytes.Equal(path, rootPath):
		if !ctx.IsGet() {
			s.methodNotAllowed(ctx, fasthttp.MethodGet)
			return
		}
		s.index(ctx)
	case bytes.Equal(path, healthzPath):
		if !ctx.IsGet() {
			s.methodNotAllowed(ctx, fasthttp.MethodGet)
			return
		}
		s.healthz(ctx)
	case bytes.Equal(path, readyzPath):
		if !ctx.IsGet() {
			s.methodNotAllowed(ctx, fasthttp.MethodGet)
			return
		}
		s.readyz(ctx)
	case bytes.Equal(path, metricsPath):
		if !ctx.IsGet() {
			s.methodNotAllowed(ctx, fasthttp.MethodGet)
			return
		}
		s.promMetrics(ctx)
	case bytes.Equal(path, metricsJSONPath):
		if !ctx.IsGet() {
			s.methodNotAllowed(ctx, fasthttp.MethodGet)
			return
		}
		s.metricsJSON(ctx)
	case bytes.Equal(path, workPath):
		if !ctx.IsPost() {
			s.methodNotAllowed(ctx, fasthttp.MethodPost)
			return
		}
		s.work(ctx)
	default:
		writeFastError(ctx, fasthttp.StatusNotFound, "route not found")
	}
}

func (s *Server) index(ctx *fasthttp.RequestCtx) {
	_ = writeFastJSON(ctx, fasthttp.StatusOK, indexResponse)
}

func (s *Server) healthz(ctx *fasthttp.RequestCtx) {
	_ = writeFastJSON(ctx, fasthttp.StatusOK, healthzResponse)
}

func (s *Server) readyz(ctx *fasthttp.RequestCtx) {
	if !s.ready {
		writeFastError(ctx, fasthttp.StatusServiceUnavailable, "server is shutting down")
		return
	}
	_ = writeFastJSON(ctx, fasthttp.StatusOK, readyzResponse)
}

func (s *Server) promMetrics(ctx *fasthttp.RequestCtx) {
	ctx.SetStatusCode(fasthttp.StatusOK)
	ctx.Response.Header.SetContentType("text/plain; version=0.0.4; charset=utf-8")
	ctx.SetBodyString(s.metrics.Prometheus())
}

func (s *Server) metricsJSON(ctx *fasthttp.RequestCtx) {
	_ = writeFastJSON(ctx, fasthttp.StatusOK, s.metrics.Snapshot())
}

func (s *Server) work(ctx *fasthttp.RequestCtx) {
	body := ctx.PostBody()
	if int64(len(body)) > s.cfg.MaxPayloadBytes {
		writeFastError(ctx, fasthttp.StatusRequestEntityTooLarge, "request body is too large")
		return
	}

	var req WorkRequest
	if err := DecodeJSONBytes(body, &req); err != nil {
		writeFastError(ctx, fasthttp.StatusBadRequest, "invalid json body")
		return
	}
	if req.Payload == "" {
		writeFastError(ctx, fasthttp.StatusBadRequest, "payload is required")
		return
	}
	if req.Rounds < 1 {
		req.Rounds = 1
	}
	if req.Rounds > 4096 {
		req.Rounds = 4096
	}

	reqCtx, cancel := context.WithTimeout(ctx, s.cfg.RequestTimeout)
	defer cancel()

	var digest string
	err := s.pool.Submit(reqCtx, func(taskCtx context.Context) error {
		var err error
		digest, err = computeDigest(taskCtx, req.Payload, req.Rounds)
		return err
	})
	if err != nil {
		switch {
		case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
			writeFastError(ctx, fasthttp.StatusGatewayTimeout, err.Error())
		case errors.Is(err, ErrQueueFull):
			writeFastError(ctx, fasthttp.StatusServiceUnavailable, err.Error())
		default:
			writeFastError(ctx, fasthttp.StatusInternalServerError, err.Error())
		}
		return
	}

	_ = writeFastJSON(ctx, fasthttp.StatusOK, WorkResponse{
		Digest:     digest,
		Rounds:     req.Rounds,
		QueueDepth: s.metrics.PoolQueueDepth(),
	})
}

func computeDigest(ctx context.Context, payload string, rounds int) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}

	sum := sha256.Sum256([]byte(payload))
	for i := 1; i < rounds; i++ {
		if i&63 == 0 {
			if err := ctx.Err(); err != nil {
				return "", err
			}
		}
		sum = sha256.Sum256(sum[:])
	}
	return hex.EncodeToString(sum[:]), nil
}

func (s *Server) wrapConcurrency(next fasthttp.RequestHandler) fasthttp.RequestHandler {
	limiter := make(chan struct{}, maxInt(s.cfg.MaxInFlight, 1))
	return func(ctx *fasthttp.RequestCtx) {
		path := ctx.Path()
		if bytes.Equal(path, healthzPath) || bytes.Equal(path, readyzPath) || bytes.Equal(path, metricsPath) || bytes.Equal(path, metricsJSONPath) {
			next(ctx)
			return
		}

		select {
		case limiter <- struct{}{}:
			s.metrics.IncInFlight()
			defer func() {
				<-limiter
				s.metrics.DecInFlight()
			}()
			next(ctx)
		default:
			s.metrics.Rejected()
			writeFastError(ctx, fasthttp.StatusServiceUnavailable, "too many in-flight requests")
		}
	}
}

func (s *Server) wrapMetrics(next fasthttp.RequestHandler) fasthttp.RequestHandler {
	return func(ctx *fasthttp.RequestCtx) {
		startedAt := time.Now()
		next(ctx)
		s.metrics.ObserveRequest(ctx.Response.StatusCode(), time.Since(startedAt))
	}
}

func (s *Server) wrapRecover(next fasthttp.RequestHandler) fasthttp.RequestHandler {
	return func(ctx *fasthttp.RequestCtx) {
		defer func() {
			if recover() != nil {
				writeFastError(ctx, fasthttp.StatusInternalServerError, "internal server error")
			}
		}()
		next(ctx)
	}
}

func (s *Server) methodNotAllowed(ctx *fasthttp.RequestCtx, method string) {
	ctx.Response.Header.Set("Allow", method)
	writeFastError(ctx, fasthttp.StatusMethodNotAllowed, "method not allowed")
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
