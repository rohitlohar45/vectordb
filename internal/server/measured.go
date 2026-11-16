package server

import (
	"context"
	"go.opentelemetry.io/otel"
	"rohitlohar45/vectordb/internal/observability"
	"rohitlohar45/vectordb/pkg"
	"time"
)

type measuredBackend struct {
	Backend
	metrics *observability.Metrics
}

func (m *measuredBackend) Insert(ctx context.Context, v *vectordb.Vector) (err error) {
	ctx, span := otel.Tracer("vectordb").Start(ctx, "vectordb.insert")
	defer span.End()
	start := time.Now()
	defer func() { m.metrics.Observe("insert", start, err) }()
	return m.Backend.Insert(ctx, v)
}
func (m *measuredBackend) Update(ctx context.Context, v *vectordb.Vector) (err error) {
	ctx, span := otel.Tracer("vectordb").Start(ctx, "vectordb.update")
	defer span.End()
	start := time.Now()
	defer func() { m.metrics.Observe("update", start, err) }()
	return m.Backend.Update(ctx, v)
}
func (m *measuredBackend) BatchInsert(ctx context.Context, v []*vectordb.Vector) (err error) {
	ctx, span := otel.Tracer("vectordb").Start(ctx, "vectordb.batch_insert")
	defer span.End()
	start := time.Now()
	defer func() { m.metrics.Observe("batch_insert", start, err) }()
	return m.Backend.BatchInsert(ctx, v)
}
func (m *measuredBackend) BatchDelete(ctx context.Context, ids []string, ns string) (err error) {
	ctx, span := otel.Tracer("vectordb").Start(ctx, "vectordb.batch_delete")
	defer span.End()
	start := time.Now()
	defer func() { m.metrics.Observe("batch_delete", start, err) }()
	return m.Backend.BatchDelete(ctx, ids, ns)
}
func (m *measuredBackend) Search(ctx context.Context, q *vectordb.SearchQuery) (results []*vectordb.SearchResult, err error) {
	ctx, span := otel.Tracer("vectordb").Start(ctx, "vectordb.search")
	defer span.End()
	start := time.Now()
	defer func() { m.metrics.Observe("search", start, err) }()
	return m.Backend.Search(ctx, q)
}
func (m *measuredBackend) Delete(ctx context.Context, id, ns string) (err error) {
	ctx, span := otel.Tracer("vectordb").Start(ctx, "vectordb.delete")
	defer span.End()
	start := time.Now()
	defer func() { m.metrics.Observe("delete", start, err) }()
	return m.Backend.Delete(ctx, id, ns)
}
