// Package server provides the VectorDB HTTP API.
package server

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
	pb "rohitlohar45/vectordb/api/gen/vectordb/v1"
	"rohitlohar45/vectordb/internal/auth"
	"rohitlohar45/vectordb/internal/observability"
	"rohitlohar45/vectordb/pkg"
)

// HTTPServer represents the HTTP REST and health server for VectorDB.
type HTTPServer struct {
	inFlight chan struct{}
	server   *http.Server
	grpc     *grpc.Server
	policy   *auth.Policy
	metrics  *observability.Metrics
	db       Backend
	logger   *slog.Logger
	cfg      *ServerConfig
	ready    atomic.Bool
	requests atomic.Uint64
	failures atomic.Uint64
}

// responseWriter wraps http.ResponseWriter to capture status codes for logging.
type responseWriter struct {
	http.ResponseWriter
	statusCode int
}

func (rw *responseWriter) WriteHeader(code int) {
	rw.statusCode = code
	rw.ResponseWriter.WriteHeader(code)
}

// errorResponse represents a standardized JSON error message.
type errorResponse struct {
	Error string `json:"error"`
}

// NewHTTPServer creates a new configured HTTPServer instance.
func NewHTTPServer(cfg *ServerConfig, db Backend, logger *slog.Logger) *HTTPServer {
	if logger == nil {
		logger = slog.Default()
	}
	if cfg == nil {
		cfg = DefaultServerConfig()
	}

	copy := *cfg
	cfg = &copy
	defaults := DefaultServerConfig()
	if cfg.ReadTimeout == 0 {
		cfg.ReadTimeout = defaults.ReadTimeout
	}
	if cfg.WriteTimeout == 0 {
		cfg.WriteTimeout = defaults.WriteTimeout
	}
	if cfg.IdleTimeout == 0 {
		cfg.IdleTimeout = defaults.IdleTimeout
	}
	if cfg.MaxBodyBytes == 0 {
		cfg.MaxBodyBytes = defaults.MaxBodyBytes
	}
	if cfg.MaxInFlight == 0 {
		cfg.MaxInFlight = defaults.MaxInFlight
	}
	s := &HTTPServer{
		inFlight: make(chan struct{}, max(1, cfg.MaxInFlight)),
		db:       db,
		logger:   logger,
		cfg:      cfg,
	}

	if db != nil {
		s.ready.Store(true)
	}

	keys := append([]auth.Key(nil), cfg.Keys...)
	if cfg.APIToken != "" {
		keys = append(keys, auth.Key{Name: "admin", Token: cfg.APIToken, Rate: cfg.RateLimit, Burst: cfg.RateBurst})
	}
	s.policy = auth.New(keys)
	s.policy.EnableJWT(cfg.JWTSecret, cfg.JWTIssuer, cfg.JWTAudience, cfg.RateLimit, cfg.RateBurst)
	s.metrics = observability.New(func() float64 {
		if db == nil {
			return 0
		}
		return float64(db.GetStats().VectorCount)
	}, func() float64 {
		if source, ok := db.(interface{ WALSize() int64 }); ok {
			return float64(source.WALSize())
		}
		return 0
	})
	s.metrics.AddGauge("vectordb_requests_in_flight", "Currently admitted HTTP and gRPC requests.", func() float64 { return float64(len(s.inFlight)) })
	if source, ok := db.(interface {
		ReplicationStats() (float64, float64, float64)
	}); ok {
		s.metrics.AddGauge("vectordb_replica_leader", "Whether this replica is the shard leader.", func() float64 { v, _, _ := source.ReplicationStats(); return v })
		s.metrics.AddGauge("vectordb_replication_lag_entries", "Committed entries waiting to apply.", func() float64 { _, commit, applied := source.ReplicationStats(); return max(0, commit-applied) })
	}
	if db != nil {
		s.db = &measuredBackend{Backend: db, metrics: s.metrics}
	}
	streams := uint32(max(128, cfg.MaxInFlight))
	s.grpc = grpc.NewServer(grpc.StatsHandler(otelgrpc.NewServerHandler()), grpc.MaxRecvMsgSize(int(cfg.MaxBodyBytes)), grpc.MaxSendMsgSize(8<<20), grpc.MaxConcurrentStreams(streams), grpc.UnaryInterceptor(s.unaryAuth), grpc.StreamInterceptor(s.streamAuth), grpc.KeepaliveParams(keepalive.ServerParameters{MaxConnectionIdle: 5 * time.Minute, Time: 2 * time.Hour, Timeout: 20 * time.Second}))
	service := &rpcService{backend: s.db, policy: s.policy}
	pb.RegisterVectorServiceServer(s.grpc, service)
	gateway := runtime.NewServeMux()
	if err := pb.RegisterVectorServiceHandlerServer(context.Background(), gateway, service); err != nil {
		panic(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/vectordb.v1.VectorService/", gateway)
	s.registerRoutes(mux)

	handler := loggingMiddleware(logger, recoveryMiddleware(logger, s.guard(mux)))
	root := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor == 2 && strings.HasPrefix(r.Header.Get("Content-Type"), "application/grpc") {
			s.grpc.ServeHTTP(w, r)
			return
		}
		handler.ServeHTTP(w, r)
	})

	s.server = &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           h2c.NewHandler(otelhttp.NewHandler(root, "vectordb.http"), &http2.Server{MaxConcurrentStreams: streams}),
		ReadTimeout:       cfg.ReadTimeout,
		ReadHeaderTimeout: 5 * time.Second,
		MaxHeaderBytes:    16 * 1024,
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       cfg.IdleTimeout,
	}

	return s
}

// registerRoutes sets up the HTTP endpoints.
func (s *HTTPServer) registerRoutes(mux *http.ServeMux) {
	// Health and readiness endpoints
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	mux.HandleFunc("PUT /api/v1/vectors/{id}", s.handleUpdate)
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /readyz", s.handleReadyz)

	// VectorDB API endpoints
	mux.HandleFunc("GET /api/v1/stats", s.handleStats)
	mux.HandleFunc("POST /api/v1/vectors/search", s.handleSearch)
	mux.HandleFunc("POST /api/v1/vectors/batch", s.handleBatchInsert)
	mux.HandleFunc("POST /api/v1/vectors/batch-delete", s.handleBatchDelete)
	mux.HandleFunc("POST /api/v1/vectors", s.handleInsert)
	mux.HandleFunc("DELETE /api/v1/vectors/{id}", s.handleDelete)
	mux.HandleFunc("DELETE /api/v1/vectors", s.handleDeleteMissingID)
}

// Start starts listening and serving HTTP traffic. It blocks until the server is shut down.
func (s *HTTPServer) Start() error {
	if err := s.cfg.Validate(); err != nil {
		return err
	}
	if s.cfg.TLSCAFile != "" {
		data, err := os.ReadFile(s.cfg.TLSCAFile)
		if err != nil {
			return err
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(data) {
			return errors.New("invalid TLS client CA")
		}
		s.server.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS13, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert}
	}
	s.logger.Info("HTTP server starting", "addr", s.server.Addr)
	if s.cfg.TLSCertFile != "" && s.cfg.TLSKeyFile != "" {
		s.logger.Info("TLS enabled for HTTP server", "cert", s.cfg.TLSCertFile)
		return s.server.ListenAndServeTLS(s.cfg.TLSCertFile, s.cfg.TLSKeyFile)
	}
	return s.server.ListenAndServe()
}

// Shutdown gracefully stops the HTTP server.
func (s *HTTPServer) Shutdown(ctx context.Context) error {
	s.ready.Store(false)
	s.logger.Info("shutting down HTTP server")
	stopped := make(chan struct{})
	go func() { s.grpc.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
	case <-ctx.Done():
		s.grpc.Stop()
	}
	err := s.server.Shutdown(ctx)
	if err != nil {
		_ = s.server.Close()
	}
	return err
}

// SetReady updates the readiness status of the server.
func (s *HTTPServer) SetReady(ready bool) {
	s.ready.Store(ready)
}

// Handler returns the underlying http.Handler for testing purposes.
func (s *HTTPServer) Handler() http.Handler {
	return s.server.Handler
}

// handleHealthz handles liveness probes.
func (s *HTTPServer) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"status": "unhealthy",
			"error":  "database is not initialized",
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{
		"status": "healthy",
	})
}

// handleReadyz handles readiness probes.
func (s *HTTPServer) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if !s.ready.Load() || s.db == nil || s.db.Health(r.Context()) != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"status": "not_ready",
			"error":  "database is not ready",
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{
		"status": "ready",
	})
}

// handleStats returns current database and index statistics as JSON.
func (s *HTTPServer) handleStats(w http.ResponseWriter, r *http.Request) {
	if s.db == nil || s.db.Health(r.Context()) != nil {
		writeError(w, http.StatusServiceUnavailable, "database is not initialized")
		return
	}

	stats := s.db.GetStats()
	writeJSON(w, http.StatusOK, stats)
}

// handleInsert handles inserting a new vector.
func (s *HTTPServer) handleInsert(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		writeError(w, http.StatusServiceUnavailable, "database is not initialized")
		return
	}

	var vec vectordb.Vector
	if !s.decode(w, r, &vec) {
		return
	}

	if !authorizeHTTP(w, r, vec.Namespace, true, false) {
		return
	}
	if strings.TrimSpace(vec.ID) == "" {
		writeError(w, http.StatusBadRequest, "vector 'id' is required")
		return
	}

	if len(vec.Data) == 0 {
		writeError(w, http.StatusBadRequest, "vector 'data' cannot be empty")
		return
	}

	if err := s.db.Insert(r.Context(), &vec); err != nil {
		s.logger.Error("database operation failed", "error", err)
		writeBackendError(w, err)
		return
	}

	writeJSON(w, http.StatusCreated, map[string]any{
		"status": "created",
		"id":     vec.ID,
	})
}

// handleSearch handles vector similarity search requests.
func (s *HTTPServer) handleSearch(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		writeError(w, http.StatusServiceUnavailable, "database is not initialized")
		return
	}

	var query vectordb.SearchQuery
	if !s.decode(w, r, &query) {
		return
	}

	if !authorizeHTTP(w, r, query.Namespace, false, false) {
		return
	}
	if len(query.Vector) == 0 {
		writeError(w, http.StatusBadRequest, "query 'vector' cannot be empty")
		return
	}

	if query.TopK < 0 || query.TopK > 1000 {
		writeError(w, http.StatusBadRequest, "top_k must be between 1 and 1000")
		return
	}
	if query.TopK == 0 {
		query.TopK = 10
	}

	results, err := s.db.Search(r.Context(), &query)
	if err != nil {
		s.logger.Error("search failed", "error", err)
		writeBackendError(w, err)
		return
	}

	if results == nil {
		results = []*vectordb.SearchResult{}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"results": results,
		"count":   len(results),
	})
}

// handleDelete handles vector deletion requests.
// Supports path parameter extracting ID manually with fallback to r.PathValue.
func (s *HTTPServer) handleDelete(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		writeError(w, http.StatusServiceUnavailable, "database is not initialized")
		return
	}

	// Extract ID from path parameter
	id := r.PathValue("id")
	if id == "" {
		// Fallback to manual path parsing
		prefix := "/api/v1/vectors/"
		if strings.HasPrefix(r.URL.Path, prefix) {
			pathRest := strings.TrimPrefix(r.URL.Path, prefix)
			parts := strings.Split(pathRest, "/")
			if len(parts) > 0 {
				id = parts[0]
			}
		}
	}
	id = strings.TrimSpace(id)
	if id == "" {
		writeError(w, http.StatusBadRequest, "vector ID is required in URL path")
		return
	}

	namespace := r.URL.Query().Get("namespace")
	if !authorizeHTTP(w, r, namespace, true, false) {
		return
	}

	if err := s.db.Delete(r.Context(), id, namespace); err != nil {
		s.logger.Error("database operation failed", "error", err)
		writeBackendError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"status":    "deleted",
		"id":        id,
		"namespace": namespace,
	})
}

// handleDeleteMissingID handles DELETE requests to /api/v1/vectors without an ID.
func (s *HTTPServer) handleDeleteMissingID(w http.ResponseWriter, r *http.Request) {
	writeError(w, http.StatusBadRequest, "vector ID is required in URL path: /api/v1/vectors/{id}")
}

// writeJSON writes a JSON response with status code and Content-Type header.
func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(data); err != nil {
		slog.Error("failed to encode JSON response", "error", err)
	}
}

// writeError writes a standardized JSON error response.
func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, errorResponse{Error: message})
}

// loggingMiddleware logs HTTP request details using slog.
func loggingMiddleware(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rw := &responseWriter{ResponseWriter: w, statusCode: http.StatusOK}

		next.ServeHTTP(rw, r)

		duration := time.Since(start)
		level := slog.LevelInfo
		if rw.statusCode >= 500 {
			level = slog.LevelError
		} else if rw.statusCode >= 400 {
			level = slog.LevelWarn
		}

		logger.Log(r.Context(), level, "http request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", rw.statusCode,
			"duration", duration,
			"remote_addr", r.RemoteAddr,
		)
	})
}

// recoveryMiddleware catches panics in HTTP handlers and returns a 500 status.
func recoveryMiddleware(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				logger.Error("panic recovered in HTTP handler",
					"error", rec,
					"path", r.URL.Path,
					"method", r.Method,
				)
				writeError(w, http.StatusInternalServerError, "internal server error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func (s *HTTPServer) decode(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, s.cfg.MaxBodyBytes)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	err := decoder.Decode(dst)
	if err == nil {
		var extra any
		if e := decoder.Decode(&extra); e != io.EOF {
			if e == nil {
				err = errors.New("only one JSON value is allowed")
			} else {
				err = e
			}
		}
	}
	if err == nil {
		return true
	}
	var limit *http.MaxBytesError
	if errors.As(err, &limit) {
		writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
	} else {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
	}
	return false
}

func (s *HTTPServer) guard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.requests.Add(1)
		if r.URL.Path != "/healthz" && r.URL.Path != "/readyz" {
			ctx, err := s.policy.Authenticate(r.Context(), r.Header.Get("Authorization"))
			if err != nil {
				s.failures.Add(1)
				writeAuthError(w, err)
				return
			}
			r = r.WithContext(ctx)
			if r.URL.Path != "/metrics" {
				if !s.acquire() {
					w.Header().Set("Retry-After", "1")
					writeError(w, http.StatusTooManyRequests, "server is at capacity")
					return
				}
				defer s.release()
			}
			if r.URL.Path == "/api/v1/stats" || r.URL.Path == "/metrics" {
				if !authorizeHTTP(w, r, "", false, true) {
					return
				}
			}
			r.Body = http.MaxBytesReader(w, r.Body, s.cfg.MaxBodyBytes)

			if !s.ready.Load() || s.db == nil {
				writeError(w, http.StatusServiceUnavailable, "database is not ready")
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}
func (s *HTTPServer) acquire() bool {
	select {
	case s.inFlight <- struct{}{}:
		return true
	default:
		s.metrics.Rejected.Inc()
		return false
	}
}
func (s *HTTPServer) release() { <-s.inFlight }

func (s *HTTPServer) handleMetrics(w http.ResponseWriter, r *http.Request) {
	s.metrics.Handler().ServeHTTP(w, r)
}

func (s *HTTPServer) handleUpdate(w http.ResponseWriter, r *http.Request) {
	var v vectordb.Vector
	if !s.decode(w, r, &v) {
		return
	}
	if v.ID != "" && v.ID != r.PathValue("id") {
		writeError(w, http.StatusBadRequest, "body id must match URL id")
		return
	}
	v.ID = r.PathValue("id")
	if !authorizeHTTP(w, r, v.Namespace, true, false) {
		return
	}
	if len(v.Data) != s.db.GetStats().DimensionSize {
		writeError(w, http.StatusBadRequest, "vector dimension mismatch")
		return
	}
	if err := s.db.Update(r.Context(), &v); err != nil {
		s.logger.Error("database operation failed", "error", err)
		writeBackendError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{"status": "updated", "id": v.ID})
}

func writeAuthError(w http.ResponseWriter, err error) {
	code := http.StatusUnauthorized
	if errors.Is(err, auth.ErrPermissionDenied) {
		code = http.StatusForbidden
	}
	if errors.Is(err, auth.ErrRateLimited) {
		code = http.StatusTooManyRequests
		w.Header().Set("Retry-After", "1")
	}
	writeError(w, code, err.Error())
}
func authorizeHTTP(w http.ResponseWriter, r *http.Request, ns string, write, global bool) bool {
	if err := auth.Authorize(r.Context(), ns, write, global); err != nil {
		writeAuthError(w, err)
		return false
	}
	return true
}
func (s *HTTPServer) handleBatchInsert(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Vectors []*vectordb.Vector `json:"vectors"`
	}
	if !s.decode(w, r, &body) {
		return
	}
	for _, v := range body.Vectors {
		if v == nil {
			writeError(w, 400, "vector is required")
			return
		}
		if !authorizeHTTP(w, r, v.Namespace, true, false) {
			return
		}
	}
	if err := s.db.BatchInsert(r.Context(), body.Vectors); err != nil {
		writeBackendError(w, err)
		return
	}
	writeJSON(w, 201, map[string]int{"inserted_count": len(body.Vectors)})
}
func (s *HTTPServer) handleBatchDelete(w http.ResponseWriter, r *http.Request) {
	var body struct {
		IDs       []string `json:"ids"`
		Namespace string   `json:"namespace"`
	}
	if !s.decode(w, r, &body) || !authorizeHTTP(w, r, body.Namespace, true, false) {
		return
	}
	if err := s.db.BatchDelete(r.Context(), body.IDs, body.Namespace); err != nil {
		writeBackendError(w, err)
		return
	}
	writeJSON(w, 200, map[string]int{"deleted_count": len(body.IDs)})
}
func writeBackendError(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	switch {
	case errors.Is(err, vectordb.ErrInvalidArgument), errors.Is(err, vectordb.ErrDimensionMismatch):
		code = 400
	case errors.Is(err, vectordb.ErrNotFound):
		code = 404
	case errors.Is(err, vectordb.ErrUnavailable), errors.Is(err, vectordb.ErrDatabaseClosed):
		code = 503
	case errors.Is(err, context.DeadlineExceeded):
		code = 504
	case errors.Is(err, vectordb.ErrResourceExhausted):
		code = 429
	}
	message := "database operation failed"
	if code == 400 {
		message = err.Error()
	}
	writeError(w, code, message)
}
