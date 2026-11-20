package server

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"rohitlohar45/vectordb/internal/auth"
	"strings"
	"testing"
)

func TestRequestGuards(t *testing.T) {
	d, cleanup := setupTestDB(t, 2)
	defer cleanup()
	cfg := DefaultServerConfig()
	cfg.APIToken = "secret"
	cfg.MaxBodyBytes = 128
	srv := NewHTTPServer(cfg, d, slog.New(slog.NewTextHandler(io.Discard, nil)))
	cases := []struct {
		method, path, body, token string
		status                    int
	}{
		{"GET", "/healthz", "", "", 200},
		{"GET", "/api/v1/stats", "", "", 401},
		{"GET", "/metrics", "", "wrong", 401},
		{"GET", "/metrics", "", "secret", 200},
		{"POST", "/api/v1/vectors", `{"id":"x","data":[1,0]} {}`, "secret", 400},
		{"POST", "/api/v1/vectors", `{"id":"x","data":[1,0],"unknown":true}`, "secret", 400},
		{"POST", "/api/v1/vectors", `{"id":"x","data":[1,0],"metadata":{"x":"` + strings.Repeat("a", 200) + `"}}`, "secret", 413},
		{"POST", "/api/v1/vectors/search", `{"vector":[1,0],"top_k":1001}`, "secret", 400},
		{"POST", "/api/v1/vectors/search", `{"vector":[1,0],"top_k":-1}`, "secret", 400},
		{"PUT", "/api/v1/vectors/x", `{"data":[1,0]}`, "secret", 200},
		{"PUT", "/api/v1/vectors/x", `{"id":"other","data":[1,0]}`, "secret", 400},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		if tc.token != "" {
			req.Header.Set("Authorization", "Bearer "+tc.token)
		}
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != tc.status {
			t.Errorf("%s %s: got %d want %d: %s", tc.method, tc.path, rec.Code, tc.status, rec.Body.String())
		}
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/readyz", "/api/v1/stats"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer secret")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != 503 {
			t.Fatalf("closed DB served %s: %d", path, rec.Code)
		}
	}
	if err := srv.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestPublicListenerRequiresToken(t *testing.T) {
	cfg := DefaultServerConfig()
	cfg.HTTPAddr = ":8080"
	if err := cfg.Validate(); err == nil {
		t.Fatal("public listener allowed without token")
	}
	cfg.APIToken = "secret"
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestBatchHTTPContract(t *testing.T) {
	d, cleanup := setupTestDB(t, 2)
	defer cleanup()
	cfg := DefaultServerConfig()
	cfg.Keys = []auth.Key{{Token: "tenant", Namespaces: []string{"a"}}}
	srv := NewHTTPServer(cfg, d, slog.New(slog.NewTextHandler(io.Discard, nil)))
	request := func(path, body string, want int) {
		t.Helper()
		req := httptest.NewRequest("POST", path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer tenant")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("%s: got %d want %d: %s", path, rec.Code, want, rec.Body.String())
		}
	}
	request("/api/v1/vectors/batch", `{"vectors":[{"id":"x","namespace":"a","data":[1,0]},{"id":"bad","namespace":"a","data":[1]}]}`, 400)
	if d.GetStats().VectorCount != 0 {
		t.Fatal("invalid batch partially applied")
	}
	request("/api/v1/vectors/batch", `{"vectors":[{"id":"x","namespace":"a","data":[1,0]},{"id":"other","namespace":"b","data":[1,0]}]}`, 403)
	if d.GetStats().VectorCount != 0 {
		t.Fatal("forbidden batch partially applied")
	}
	request("/api/v1/vectors/batch", `{"vectors":[{"id":"x","namespace":"a","data":[1,0]},{"id":"y","namespace":"a","data":[0,1]}]}`, 201)
	request("/api/v1/vectors/search", `{"namespace":"b","vector":[1,0]}`, 403)
	request("/api/v1/vectors/batch-delete", `{"ids":["x"],"namespace":"b"}`, 403)
	request("/api/v1/vectors/batch-delete", `{"ids":["x","y"],"namespace":"a"}`, 200)
	if d.GetStats().VectorCount != 0 {
		t.Fatal("batch delete failed")
	}
}
