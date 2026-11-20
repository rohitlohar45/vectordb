package observability

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMetricsAndOptionalTracing(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	stop, err := SetupTracing(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	m := New(func() float64 { return 7 }, func() float64 { return 42 })
	m.Observe("search", time.Now().Add(-time.Millisecond), nil)
	m.Observe("insert", time.Now(), errors.New("disk full"))
	m.AddGauge("vectordb_test_gauge", "Test gauge.", func() float64 { return 1 })
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	for _, text := range []string{"vectordb_vectors_total 7", "vectordb_wal_size_bytes 42", `vectordb_operations_total{operation="search",status="ok"} 1`, `vectordb_operations_total{operation="insert",status="error"} 1`, "vectordb_operation_latency_seconds_bucket", "vectordb_test_gauge 1"} {
		if !strings.Contains(rec.Body.String(), text) {
			t.Errorf("missing metric %s", text)
		}
	}
}
