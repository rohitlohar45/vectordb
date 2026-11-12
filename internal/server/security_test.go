package server

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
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
