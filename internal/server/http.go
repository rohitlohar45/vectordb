// Package server provides the VectorDB HTTP API.
package server

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"rohitlohar45/vectordb/pkg"
)

// HTTPServer represents the HTTP REST and health server for VectorDB.
type HTTPServer struct {
	server   *http.Server
	db       *vectordb.VectorDB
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
func NewHTTPServer(cfg *ServerConfig, db *vectordb.VectorDB, logger *slog.Logger) *HTTPServer {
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
	s := &HTTPServer{
		db:     db,
		logger: logger,
		cfg:    cfg,
	}

	if db != nil {
		s.ready.Store(true)
	}

	mux := http.NewServeMux()
	s.registerRoutes(mux)

	handler := loggingMiddleware(logger, recoveryMiddleware(logger, s.guard(mux)))

	s.server = &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           handler,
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
	mux.HandleFunc("POST /api/v1/vectors", s.handleInsert)
	mux.HandleFunc("DELETE /api/v1/vectors/{id}", s.handleDelete)
	mux.HandleFunc("DELETE /api/v1/vectors", s.handleDeleteMissingID)
}

// Start starts listening and serving HTTP traffic. It blocks until the server is shut down.
func (s *HTTPServer) Start() error {
	if err := s.cfg.Validate(); err != nil {
		return err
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
	if s.db == nil || s.db.Health(r.Context()) != nil {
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
	if s.db == nil || s.db.Health(r.Context()) != nil {
		writeError(w, http.StatusServiceUnavailable, "database is not initialized")
		return
	}

	var vec vectordb.Vector
	if !s.decode(w, r, &vec) {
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
		s.logger.Error("failed to insert vector", "id", vec.ID, "error", err)
		if strings.Contains(err.Error(), "dimension mismatch") {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, "failed to insert vector")
		return
	}

	writeJSON(w, http.StatusCreated, map[string]any{
		"status": "created",
		"id":     vec.ID,
	})
}

// handleSearch handles vector similarity search requests.
func (s *HTTPServer) handleSearch(w http.ResponseWriter, r *http.Request) {
	if s.db == nil || s.db.Health(r.Context()) != nil {
		writeError(w, http.StatusServiceUnavailable, "database is not initialized")
		return
	}

	var query vectordb.SearchQuery
	if !s.decode(w, r, &query) {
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
		s.logger.Error("failed to search vectors", "error", err)
		if strings.Contains(err.Error(), "dimension mismatch") {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, "search failed")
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
	if s.db == nil || s.db.Health(r.Context()) != nil {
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

	if err := s.db.Delete(r.Context(), id, namespace); err != nil {
		s.logger.Error("failed to delete vector", "id", id, "namespace", namespace, "error", err)
		writeError(w, http.StatusInternalServerError, "failed to delete vector")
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
			if s.cfg.APIToken != "" {
				expected := sha256.Sum256([]byte("Bearer " + s.cfg.APIToken))
				actual := sha256.Sum256([]byte(r.Header.Get("Authorization")))
				if subtle.ConstantTimeCompare(expected[:], actual[:]) != 1 {
					s.failures.Add(1)
					w.Header().Set("WWW-Authenticate", "Bearer")
					writeError(w, http.StatusUnauthorized, "unauthorized")
					return
				}
			}
			if !s.ready.Load() || s.db == nil || s.db.Health(r.Context()) != nil {
				writeError(w, http.StatusServiceUnavailable, "database is not ready")
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func (s *HTTPServer) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = fmt.Fprintf(w, "# TYPE vectordb_http_requests_total counter\nvectordb_http_requests_total %d\n# TYPE vectordb_auth_failures_total counter\nvectordb_auth_failures_total %d\n", s.requests.Load(), s.failures.Load())
	if s.db != nil {
		_, _ = fmt.Fprintf(w, "# TYPE vectordb_vectors gauge\nvectordb_vectors %d\n", s.db.GetStats().VectorCount)
	}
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
	if len(v.Data) != s.db.GetStats().DimensionSize {
		writeError(w, http.StatusBadRequest, "vector dimension mismatch")
		return
	}
	if err := s.db.Update(r.Context(), &v); err != nil {
		s.logger.Error("update failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to update vector")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "updated", "id": v.ID})
}
