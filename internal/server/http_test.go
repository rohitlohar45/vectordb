package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"rohitlohar45/vectordb/pkg"
)

func setupTestDB(t *testing.T, dim int) (*vectordb.VectorDB, func()) {
	t.Helper()
	tempDir, err := os.MkdirTemp("", "vectordb-http-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}

	cfg := &vectordb.Config{
		DataDir:       filepath.Join(tempDir, "data"),
		WALEnabled:    false,
		IndexType:     "brute",
		DimensionSize: dim,
	}

	db, err := vectordb.NewVectorDB(cfg)
	if err != nil {
		os.RemoveAll(tempDir)
		t.Fatalf("failed to create test db: %v", err)
	}

	cleanup := func() {
		_ = db.Close()
		_ = os.RemoveAll(tempDir)
	}

	return db, cleanup
}

func TestHealthAndReadinessEndpoints(t *testing.T) {
	db, cleanup := setupTestDB(t, 4)
	defer cleanup()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := NewHTTPServer(nil, db, logger)

	t.Run("GET /healthz healthy", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected status 200, got %d", rec.Code)
		}

		var resp map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("failed to parse json: %v", err)
		}
		if resp["status"] != "healthy" {
			t.Fatalf("expected status 'healthy', got '%s'", resp["status"])
		}
	})

	t.Run("GET /readyz ready", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected status 200, got %d", rec.Code)
		}

		var resp map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("failed to parse json: %v", err)
		}
		if resp["status"] != "ready" {
			t.Fatalf("expected status 'ready', got '%s'", resp["status"])
		}
	})

	t.Run("GET /readyz not ready", func(t *testing.T) {
		srv.SetReady(false)
		req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected status 503, got %d", rec.Code)
		}

		// Restore ready
		srv.SetReady(true)
	})

	t.Run("nil database healthz and readyz", func(t *testing.T) {
		nilSrv := NewHTTPServer(nil, nil, logger)

		req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
		rec := httptest.NewRecorder()
		nilSrv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected status 503 for nil db healthz, got %d", rec.Code)
		}

		req = httptest.NewRequest(http.MethodGet, "/readyz", nil)
		rec = httptest.NewRecorder()
		nilSrv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected status 503 for nil db readyz, got %d", rec.Code)
		}
	})
}

func TestStatsEndpoint(t *testing.T) {
	db, cleanup := setupTestDB(t, 4)
	defer cleanup()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := NewHTTPServer(nil, db, logger)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/stats", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", rec.Code)
	}

	var stats vectordb.IndexStats
	if err := json.Unmarshal(rec.Body.Bytes(), &stats); err != nil {
		t.Fatalf("failed to unmarshal stats: %v", err)
	}
	if stats.DimensionSize != 4 {
		t.Fatalf("expected dimension 4, got %d", stats.DimensionSize)
	}
}

func TestVectorCRUD(t *testing.T) {
	db, cleanup := setupTestDB(t, 3)
	defer cleanup()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := NewHTTPServer(nil, db, logger)

	// 1. Insert vector
	t.Run("Insert vector success", func(t *testing.T) {
		vec := vectordb.Vector{
			ID:        "v1",
			Data:      []float32{1.0, 0.0, 0.0},
			Metadata:  map[string]interface{}{"category": "sports"},
			Namespace: "test-ns",
		}
		body, _ := json.Marshal(vec)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/vectors", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusCreated {
			t.Fatalf("expected status 201, got %d, body: %s", rec.Code, rec.Body.String())
		}

		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("failed to parse response: %v", err)
		}
		if resp["id"] != "v1" {
			t.Fatalf("expected id v1, got %v", resp["id"])
		}
	})

	// 2. Insert with validation errors
	t.Run("Insert vector missing ID", func(t *testing.T) {
		vec := vectordb.Vector{
			Data: []float32{1.0, 0.0, 0.0},
		}
		body, _ := json.Marshal(vec)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/vectors", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected status 400, got %d", rec.Code)
		}
	})

	t.Run("Insert vector missing data", func(t *testing.T) {
		vec := vectordb.Vector{
			ID: "v-no-data",
		}
		body, _ := json.Marshal(vec)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/vectors", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected status 400, got %d", rec.Code)
		}
	})

	t.Run("Insert vector dimension mismatch", func(t *testing.T) {
		vec := vectordb.Vector{
			ID:   "v-bad-dim",
			Data: []float32{1.0, 0.0}, // dim 2 instead of 3
		}
		body, _ := json.Marshal(vec)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/vectors", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected status 400, got %d", rec.Code)
		}
	})

	// Insert second vector for search test
	{
		vec2 := vectordb.Vector{
			ID:        "v2",
			Data:      []float32{0.0, 1.0, 0.0},
			Metadata:  map[string]interface{}{"category": "music"},
			Namespace: "test-ns",
		}
		body, _ := json.Marshal(vec2)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/vectors", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusCreated {
			t.Fatalf("expected status 201, got %d", rec.Code)
		}
	}

	// 3. Search vectors
	t.Run("Search vector success", func(t *testing.T) {
		query := vectordb.SearchQuery{
			Vector:    []float32{1.0, 0.1, 0.0},
			TopK:      2,
			Namespace: "test-ns",
		}
		body, _ := json.Marshal(query)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/vectors/search", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected status 200, got %d, body: %s", rec.Code, rec.Body.String())
		}

		var searchResp struct {
			Results []*vectordb.SearchResult `json:"results"`
			Count   int                      `json:"count"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &searchResp); err != nil {
			t.Fatalf("failed to decode search response: %v", err)
		}

		if searchResp.Count != 2 {
			t.Fatalf("expected 2 results, got %d", searchResp.Count)
		}
		if len(searchResp.Results) != 2 {
			t.Fatalf("expected 2 results slice, got %d", len(searchResp.Results))
		}
		// v1 should be closer than v2
		if searchResp.Results[0].Vector.ID != "v1" {
			t.Fatalf("expected nearest result to be v1, got %s", searchResp.Results[0].Vector.ID)
		}
	})

	t.Run("Search vector missing query vector", func(t *testing.T) {
		query := vectordb.SearchQuery{
			TopK: 5,
		}
		body, _ := json.Marshal(query)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/vectors/search", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected status 400, got %d", rec.Code)
		}
	})

	t.Run("Search vector dimension mismatch", func(t *testing.T) {
		query := vectordb.SearchQuery{
			Vector: []float32{1.0, 0.0}, // dim 2 instead of 3
			TopK:   5,
		}
		body, _ := json.Marshal(query)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/vectors/search", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected status 400, got %d", rec.Code)
		}
	})

	// 4. Delete vector
	t.Run("Delete vector success", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodDelete, "/api/v1/vectors/v1?namespace=test-ns", nil)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected status 200, got %d, body: %s", rec.Code, rec.Body.String())
		}

		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("failed to parse response: %v", err)
		}
		if resp["status"] != "deleted" || resp["id"] != "v1" {
			t.Fatalf("unexpected delete response: %v", resp)
		}
	})

	t.Run("Delete vector missing ID", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodDelete, "/api/v1/vectors", nil)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected status 400, got %d", rec.Code)
		}
	})
}

func TestServerLifecycle(t *testing.T) {
	db, cleanup := setupTestDB(t, 2)
	defer cleanup()

	cfg := &ServerConfig{
		HTTPAddr:     "127.0.0.1:0", // random available port
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 5 * time.Second,
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := NewHTTPServer(cfg, db, logger)

	// Test shutdown before start
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown failed: %v", err)
	}
}
