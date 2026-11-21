package observability

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"net/http"
	"time"
)

type Metrics struct {
	Rejected prometheus.Counter
	registry *prometheus.Registry
	Requests *prometheus.CounterVec
	Duration *prometheus.HistogramVec
	Vectors  prometheus.GaugeFunc
}

func New(count func() float64, walSize func() float64) *Metrics {
	r := prometheus.NewRegistry()
	m := &Metrics{registry: r,
		Rejected: prometheus.NewCounter(prometheus.CounterOpts{Name: "vectordb_requests_rejected_total", Help: "Requests rejected at the in-flight capacity limit."}),
		Requests: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "vectordb_operations_total", Help: "Completed operations by method and status."}, []string{"operation", "status"}),
		Duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "vectordb_operation_latency_seconds", Help: "Operation latency including storage and replication.", Buckets: []float64{.0001, .0005, .001, .005, .01, .025, .05, .1, .25, .5, 1, 5}}, []string{"operation"}),
		Vectors:  prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "vectordb_vectors_total", Help: "Current vector count."}, count)}
	r.MustRegister(m.Rejected, m.Requests, m.Duration, m.Vectors, prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "vectordb_wal_size_bytes", Help: "Pending WAL bytes."}, walSize), prometheus.NewGoCollector(), prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}))
	return m
}
func (m *Metrics) Observe(operation string, start time.Time, err error) {
	status := "ok"
	if err != nil {
		status = "error"
	}
	m.Requests.WithLabelValues(operation, status).Inc()
	m.Duration.WithLabelValues(operation).Observe(time.Since(start).Seconds())
}
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}
func (m *Metrics) AddGauge(name, help string, value func() float64) {
	m.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: name, Help: help}, value))
}
