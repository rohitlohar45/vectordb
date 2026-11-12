package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type VectorDB struct {
	storage  *Storage
	index    Index
	wal      *WAL
	metadata *MetadataEngine
	mu       sync.RWMutex
	config   *Config
	closed   bool
	failed   error
}

type Config struct {
	DataDir       string `json:"data_dir"`
	WALEnabled    bool   `json:"wal_enabled"`
	IndexType     string `json:"index_type"`
	DimensionSize int    `json:"dimension_size"`
}

func vectorKey(namespace, id string) string {
	key, _ := json.Marshal([2]string{namespace, id})
	return string(key)
}

func NewVectorDB(config *Config) (*VectorDB, error) {
	if config == nil {
		return nil, fmt.Errorf("config is required")
	}
	cfg := *config
	if cfg.DimensionSize <= 0 {
		return nil, fmt.Errorf("dimension must be positive")
	}
	if cfg.DataDir == "" {
		cfg.DataDir = "./data"
	}
	if cfg.IndexType == "" {
		cfg.IndexType = "hnsw"
	}
	var index Index
	switch cfg.IndexType {
	case "hnsw":
		index = NewHNSWIndex(cfg.DimensionSize)
	case "brute":
		index = NewBruteForceIndex(cfg.DimensionSize)
	default:
		return nil, fmt.Errorf("unsupported index type: %s", cfg.IndexType)
	}
	storage, err := NewStorage(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	db := &VectorDB{storage: storage, index: index, metadata: NewMetadataEngine(), config: &cfg}
	if cfg.WALEnabled {
		db.wal, err = NewWAL(filepath.Join(cfg.DataDir, "wal"))
		if err != nil {
			_ = storage.Close()
			return nil, err
		}
		if err = db.replayWAL(); err != nil {
			_ = db.Close()
			return nil, err
		}
	}
	vectors, err := storage.LoadAll()
	if err == nil {
		for _, v := range vectors {
			if err = db.validateVector(v); err != nil {
				break
			}
			if err = db.index.Add(v); err != nil {
				break
			}
			db.addMetadata(v)
		}
	}
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("bootstrap: %w", err)
	}
	return db, nil
}

func (db *VectorDB) replayWAL() error {
	entries, err := db.wal.ReadAll()
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.Vector == nil {
			return fmt.Errorf("invalid WAL entry %d", entry.ID)
		}
		switch entry.Operation {
		case "INSERT", "UPDATE":
			if err = db.validateVector(entry.Vector); err == nil {
				err = db.storage.Store(entry.Vector)
			}
		case "DELETE":
			err = db.storage.Delete(entry.Vector.ID, entry.Vector.Namespace)
		default:
			return fmt.Errorf("unknown WAL operation %q", entry.Operation)
		}
		if err != nil {
			return fmt.Errorf("replay WAL entry %d: %w", entry.ID, err)
		}
	}
	return db.wal.Truncate()
}

func validateData(data []float32, dimension int) error {
	if len(data) != dimension {
		return fmt.Errorf("dimension mismatch: expected %d, got %d", dimension, len(data))
	}
	for _, x := range data {
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return fmt.Errorf("vector must contain finite numbers")
		}
	}
	return nil
}

func (db *VectorDB) validateVector(v *Vector) error {
	if v == nil {
		return fmt.Errorf("vector is required")
	}
	if strings.TrimSpace(v.ID) == "" {
		return fmt.Errorf("vector id is required")
	}
	return validateData(v.Data, db.config.DimensionSize)
}

func cloneVector(v *Vector) (*Vector, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("invalid vector metadata: %w", err)
	}
	var result Vector
	err = json.Unmarshal(data, &result)
	return &result, err
}

func (db *VectorDB) addMetadata(v *Vector) {
	copy := *v
	copy.ID = vectorKey(v.Namespace, v.ID)
	db.metadata.DeleteVector(copy.ID)
	db.metadata.AddVector(&copy)
}

func (db *VectorDB) available(ctx context.Context) error {
	if db.closed {
		return fmt.Errorf("database is closed")
	}
	if db.failed != nil {
		return fmt.Errorf("database requires restart after write failure: %w", db.failed)
	}
	return ctx.Err()
}

func (db *VectorDB) Insert(ctx context.Context, v *Vector) error { return db.put(ctx, v, "INSERT") }
func (db *VectorDB) Update(ctx context.Context, v *Vector) error { return db.put(ctx, v, "UPDATE") }

func (db *VectorDB) put(ctx context.Context, v *Vector, operation string) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.available(ctx); err != nil {
		return err
	}
	if err := db.validateVector(v); err != nil {
		return err
	}
	copy, err := cloneVector(v)
	if err != nil {
		return err
	}
	copy.Timestamp = time.Now().UTC()
	return db.mutate(operation, copy)
}

// A failed durable write stops further operations until recovery on restart.
func (db *VectorDB) mutate(operation string, v *Vector) error {
	if db.wal != nil {
		if err := db.wal.Append(&WALEntry{Operation: operation, Vector: v, Timestamp: time.Now().UTC()}); err != nil {
			db.failed = err
			return err
		}
	}
	var err error
	if operation == "DELETE" {
		err = db.storage.Delete(v.ID, v.Namespace)
	} else {
		err = db.storage.Store(v)
	}
	if err == nil {
		if operation == "DELETE" {
			err = db.index.Delete(v.ID, v.Namespace)
			db.metadata.DeleteVector(vectorKey(v.Namespace, v.ID))
		} else {
			err = db.index.Add(v)
			db.addMetadata(v)
		}
	}
	if err == nil && db.wal != nil {
		err = db.wal.Truncate()
	}
	if err != nil {
		db.failed = err
	}
	return err
}

func (db *VectorDB) Search(ctx context.Context, q *SearchQuery) ([]*SearchResult, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if err := db.available(ctx); err != nil {
		return nil, err
	}
	if q == nil {
		return nil, fmt.Errorf("query is required")
	}
	if err := validateData(q.Vector, db.config.DimensionSize); err != nil {
		return nil, err
	}
	if q.TopK <= 0 {
		return nil, fmt.Errorf("top_k must be positive")
	}
	var candidates []string
	if len(q.MetadataFilter) > 0 {
		candidates = db.metadata.Filter(q.Namespace, q.MetadataFilter)
		if len(candidates) == 0 {
			return []*SearchResult{}, nil
		}
	}
	results, err := db.index.Search(q.Vector, q.TopK, q.Namespace, candidates)
	if err != nil {
		return nil, err
	}
	copies := make([]*SearchResult, 0, len(results))
	for _, r := range results {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		v, err := cloneVector(r.Vector)
		if err != nil {
			return nil, err
		}
		copies = append(copies, &SearchResult{Vector: v, Distance: r.Distance})
	}
	return copies, nil
}

func (db *VectorDB) Delete(ctx context.Context, id, namespace string) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.available(ctx); err != nil {
		return err
	}
	if strings.TrimSpace(id) == "" {
		return fmt.Errorf("vector id is required")
	}
	return db.mutate("DELETE", &Vector{ID: id, Namespace: namespace})
}
func (db *VectorDB) GetStats() *IndexStats {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.index.Stats()
}
func (db *VectorDB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	db.closed = true
	var err error
	if db.wal != nil {
		err = db.wal.Close()
	}
	return errors.Join(err, db.storage.Close())
}

func (db *VectorDB) Health(ctx context.Context) error {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.available(ctx)
}
