// Package vectordb exposes the embedded vector database API.
package vectordb

import (
	"context"
	"encoding/json"
	"fmt"
	"rohitlohar45/vectordb/internal/db"
)

type Config = db.Config
type Vector = db.Vector
type SearchQuery = db.SearchQuery
type SearchResult = db.SearchResult
type IndexStats = db.IndexStats

var (
	ErrInvalidArgument   = db.ErrInvalidArgument
	ErrDimensionMismatch = db.ErrDimensionMismatch
	ErrDatabaseClosed    = db.ErrDatabaseClosed
	ErrUnavailable       = db.ErrUnavailable
	ErrNotFound          = db.ErrNotFound
	ErrResourceExhausted = db.ErrResourceExhausted
)

type VectorDB struct{ db *db.VectorDB }

func NewVectorDB(config *Config) (*VectorDB, error) {
	d, err := db.NewVectorDB(config)
	if err != nil {
		return nil, err
	}
	return &VectorDB{db: d}, nil
}
func (d *VectorDB) Insert(ctx context.Context, v *Vector) error { return d.db.Insert(ctx, v) }
func (d *VectorDB) Update(ctx context.Context, v *Vector) error { return d.db.Update(ctx, v) }
func (d *VectorDB) Search(ctx context.Context, q *SearchQuery) ([]*SearchResult, error) {
	return d.db.Search(ctx, q)
}
func (d *VectorDB) Delete(ctx context.Context, id, namespace string) error {
	return d.db.Delete(ctx, id, namespace)
}
func (d *VectorDB) BatchInsert(ctx context.Context, v []*Vector) error {
	return d.db.BatchInsert(ctx, v)
}
func (d *VectorDB) BatchDelete(ctx context.Context, ids []string, namespace string) error {
	return d.db.BatchDelete(ctx, ids, namespace)
}
func (d *VectorDB) GetStats() *IndexStats                         { return d.db.GetStats() }
func (d *VectorDB) Health(ctx context.Context) error              { return d.db.Health(ctx) }
func (d *VectorDB) WALSize() int64                                { return d.db.WALSize() }
func (d *VectorDB) Close() error                                  { return d.db.Close() }
func (d *VectorDB) Export(ctx context.Context) ([]*Vector, error) { return d.db.Export(ctx) }

// Restore replaces contents from a snapshot. Call only while the node is offline.
func (d *VectorDB) Restore(ctx context.Context, vectors []*Vector) error {
	old, err := d.Export(ctx)
	if err != nil {
		return err
	}
	for _, v := range old {
		if err := d.Delete(ctx, v.ID, v.Namespace); err != nil {
			return err
		}
	}
	for start := 0; start < len(vectors); start += 1000 {
		end := min(start+1000, len(vectors))
		if err := d.BatchInsert(ctx, vectors[start:end]); err != nil {
			return err
		}
	}
	return nil
}
func ValidateVector(v *Vector, dimension int) error {
	if err := db.ValidateVector(v, dimension); err != nil {
		return err
	}
	if _, err := json.Marshal(v.Metadata); err != nil {
		return fmt.Errorf("%w: invalid metadata", ErrInvalidArgument)
	}
	return nil
}
func ValidateDelete(ids []string, namespace string) error { return db.ValidateDelete(ids, namespace) }
