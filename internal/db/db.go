package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

type segment struct {
	mu       sync.RWMutex
	index    Index
	metadata *MetadataEngine
}

type writeRequest struct {
	ctx     context.Context
	entries []*WALEntry
	done    chan error
}

type VectorDB struct {
	exportMu  sync.RWMutex
	storage   *Storage
	wal       *WAL
	segments  []segment
	mu        sync.RWMutex // lifecycle only; ordinary operations hold a shared lock
	config    *Config
	closed    bool
	failureMu sync.RWMutex
	failed    error
	writes    chan *writeRequest
	stopped   chan struct{}
}

type Config struct {
	BlockCacheBytes   int64         `json:"block_cache_bytes" yaml:"block_cache_bytes"`
	IndexCacheBytes   int64         `json:"index_cache_bytes" yaml:"index_cache_bytes"`
	MemTableBytes     int64         `json:"memtable_bytes" yaml:"memtable_bytes"`
	ValueLogFileBytes int64         `json:"value_log_file_bytes" yaml:"value_log_file_bytes"`
	DataDir           string        `json:"data_dir" yaml:"data_dir"`
	WALEnabled        bool          `json:"wal_enabled" yaml:"wal_enabled"`
	IndexType         string        `json:"index_type" yaml:"index_type"`
	DimensionSize     int           `json:"dimension_size" yaml:"dimension_size"`
	Shards            int           `json:"shards" yaml:"shards"`
	HNSWM             int           `json:"hnsw_m" yaml:"hnsw_m"`
	EfConstruction    int           `json:"ef_construction" yaml:"ef_construction"`
	EfSearch          int           `json:"ef_search" yaml:"ef_search"`
	WriteBatchSize    int           `json:"write_batch_size" yaml:"write_batch_size"`
	WriteDelay        time.Duration `json:"write_delay" yaml:"write_delay"`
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
	if cfg.IndexType != "brute" && cfg.IndexType != "hnsw" {
		return nil, fmt.Errorf("%w: unsupported index %q", ErrInvalidArgument, cfg.IndexType)
	}
	if cfg.Shards == 0 {
		cfg.Shards = 8
	}
	if cfg.WriteBatchSize == 0 {
		cfg.WriteBatchSize = 64
	}
	if cfg.WriteDelay == 0 {
		cfg.WriteDelay = time.Millisecond
	}
	if cfg.Shards < 1 || cfg.Shards > 256 || cfg.WriteBatchSize < 1 || cfg.WriteBatchSize > 1000 || cfg.WriteDelay < 0 {
		return nil, fmt.Errorf("%w: invalid sharding/write pipeline settings", ErrInvalidArgument)
	}
	if cfg.HNSWM < 0 || cfg.HNSWM == 1 || cfg.EfConstruction < 0 || cfg.EfSearch < 0 {
		return nil, fmt.Errorf("%w: invalid HNSW parameters", ErrInvalidArgument)
	}
	storage, err := NewStorageWithConfig(cfg.DataDir, cfg)
	if err != nil {
		return nil, err
	}
	db := &VectorDB{storage: storage, config: &cfg, segments: make([]segment, cfg.Shards), writes: make(chan *writeRequest, 256), stopped: make(chan struct{})}
	for i := range db.segments {
		var index Index
		if cfg.IndexType == "brute" {
			index = NewBruteForceIndex(cfg.DimensionSize)
		} else {
			index = NewTunedHNSWIndex(cfg)
		}
		db.segments[i] = segment{index: index, metadata: NewMetadataEngine()}
	}
	if cfg.WALEnabled {
		db.wal, err = NewWAL(filepath.Join(cfg.DataDir, "wal"))
		if err != nil {
			_ = storage.Close()
			return nil, err
		}
		if err = db.replayWAL(); err != nil {
			_ = db.closeStorage()
			return nil, err
		}
	}
	vectors, err := storage.LoadAll()
	if err == nil {
		for _, v := range vectors {
			if err = db.validateVector(v); err != nil {
				break
			}
			seg := &db.segments[db.shard(v.Namespace, v.ID)]
			if err = seg.index.Add(v); err != nil {
				break
			}
			addMetadata(seg, v)
		}
	}
	if err != nil {
		_ = db.closeStorage()
		return nil, fmt.Errorf("bootstrap: %w", err)
	}
	go db.writeLoop()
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
		return fmt.Errorf("%w: expected %d, got %d", ErrDimensionMismatch, dimension, len(data))
	}
	for _, x := range data {
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return fmt.Errorf("%w: vector must contain finite numbers", ErrInvalidArgument)
		}
	}
	return nil
}

func (db *VectorDB) validateVector(v *Vector) error {
	if v == nil {
		return fmt.Errorf("%w: vector is required", ErrInvalidArgument)
	}
	if strings.TrimSpace(v.ID) == "" {
		return fmt.Errorf("%w: vector id is required", ErrInvalidArgument)
	}
	if len(v.ID) > 512 || len(v.Namespace) > 256 || strings.ContainsAny(v.Namespace, "\x00\r\n") {
		return fmt.Errorf("%w: invalid ID or namespace", ErrInvalidArgument)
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

func addMetadata(seg *segment, v *Vector) {
	copy := *v
	copy.ID = vectorKey(v.Namespace, v.ID)
	seg.metadata.DeleteVector(copy.ID)
	seg.metadata.AddVector(&copy)
}

func (db *VectorDB) shard(namespace, id string) int {
	h := fnv.New64a()
	_, _ = h.Write([]byte(vectorKey(namespace, id)))
	return int(h.Sum64() % uint64(len(db.segments)))
}
func (db *VectorDB) available(ctx context.Context) error {
	if db.closed {
		return ErrDatabaseClosed
	}
	db.failureMu.RLock()
	failed := db.failed
	db.failureMu.RUnlock()
	if failed != nil {
		return fmt.Errorf("%w: restart required: %v", ErrUnavailable, failed)
	}
	return ctx.Err()
}
func (db *VectorDB) Insert(ctx context.Context, v *Vector) error {
	return db.BatchInsert(ctx, []*Vector{v})
}
func (db *VectorDB) Update(ctx context.Context, v *Vector) error { return db.Insert(ctx, v) }

func (db *VectorDB) BatchInsert(ctx context.Context, vectors []*Vector) error {
	if len(vectors) == 0 || len(vectors) > 1000 {
		return fmt.Errorf("%w: batch size must be 1..1000", ErrInvalidArgument)
	}
	entries := make([]*WALEntry, 0, len(vectors))
	for _, v := range vectors {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := db.validateVector(v); err != nil {
			return err
		}
		copy, err := cloneVector(v)
		if err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidArgument, err)
		}
		if copy.Timestamp.IsZero() {
			copy.Timestamp = time.Now().UTC()
		}
		entries = append(entries, &WALEntry{Operation: "INSERT", Vector: copy, Timestamp: copy.Timestamp})
	}
	return db.submit(ctx, entries)
}
func (db *VectorDB) BatchDelete(ctx context.Context, ids []string, namespace string) error {
	if err := ValidateDelete(ids, namespace); err != nil {
		return err
	}
	entries := make([]*WALEntry, 0, len(ids))
	for _, id := range ids {
		if strings.TrimSpace(id) == "" || len(id) > 512 {
			return fmt.Errorf("%w: invalid vector id", ErrInvalidArgument)
		}
		entries = append(entries, &WALEntry{Operation: "DELETE", Vector: &Vector{ID: id, Namespace: namespace}, Timestamp: time.Now().UTC()})
	}
	return db.submit(ctx, entries)
}
func (db *VectorDB) submit(ctx context.Context, entries []*WALEntry) error {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if err := db.available(ctx); err != nil {
		return err
	}
	req := &writeRequest{ctx: ctx, entries: entries, done: make(chan error, 1)}
	select {
	case db.writes <- req:
	case <-ctx.Done():
		return ctx.Err()
	}
	// Once queued, a canceled request may still commit. IDs make retries safe.
	select {
	case err := <-req.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (db *VectorDB) writeLoop() {
	defer close(db.stopped)
	for first := range db.writes {
		group := []*writeRequest{first}
		timer := time.NewTimer(db.config.WriteDelay)
	collect:
		for len(group) < db.config.WriteBatchSize {
			select {
			case req, ok := <-db.writes:
				if !ok {
					break collect
				}
				group = append(group, req)
			case <-timer.C:
				break collect
			}
		}
		timer.Stop()
		var active []*writeRequest
		for _, req := range group {
			if err := req.ctx.Err(); err != nil {
				req.done <- err
			} else {
				active = append(active, req)
			}
		}
		var entries []*WALEntry
		for _, req := range active {
			entries = append(entries, req.entries...)
		}
		if len(entries) == 0 {
			continue
		}
		db.failureMu.RLock()
		err := db.failed
		db.failureMu.RUnlock()
		if err == nil {
			err = db.apply(entries)
		}
		if err != nil {
			db.failureMu.Lock()
			db.failed = err
			db.failureMu.Unlock()
		}
		for _, req := range active {
			req.done <- err
		}
	}
}
func (db *VectorDB) apply(entries []*WALEntry) (err error) {
	// Exports must see a complete durable batch, while ordinary searches may
	// continue reading the previous published version during disk sync.
	db.exportMu.Lock()
	defer func() {
		if err != nil {
			db.failureMu.Lock()
			db.failed = err
			db.failureMu.Unlock()
		}
		db.exportMu.Unlock()
	}()
	if db.wal != nil {
		if err := db.wal.AppendBatch(entries); err != nil {
			return err
		}
	}
	if err := db.storage.Apply(entries); err != nil {
		return err
	}
	if err := db.publish(entries); err != nil {
		return err
	}
	if db.wal != nil {
		return db.wal.Truncate()
	}
	return nil
}
func (db *VectorDB) publish(entries []*WALEntry) (err error) {
	affected := map[int]bool{}
	for _, e := range entries {
		affected[db.shard(e.Vector.Namespace, e.Vector.ID)] = true
	}
	order := make([]int, 0, len(affected))
	for i := range affected {
		order = append(order, i)
	}
	sort.Ints(order)
	for _, i := range order {
		db.segments[i].mu.Lock()
	}
	defer func() {
		if err != nil {
			db.failureMu.Lock()
			db.failed = err
			db.failureMu.Unlock()
		}
		for _, i := range order {
			db.segments[i].mu.Unlock()
		}
	}()
	for _, e := range entries {
		v := e.Vector
		seg := &db.segments[db.shard(v.Namespace, v.ID)]
		if e.Operation == "DELETE" {
			if err := seg.index.Delete(v.ID, v.Namespace); err != nil {
				return err
			}
			seg.metadata.DeleteVector(vectorKey(v.Namespace, v.ID))
		} else {
			if err := seg.index.Add(v); err != nil {
				return err
			}
			addMetadata(seg, v)
		}
	}
	return nil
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
	if q.TopK <= 0 || q.TopK > 1000 {
		return nil, fmt.Errorf("%w: top_k must be 1..1000", ErrInvalidArgument)
	}
	if err := ValidateFilter(q.MetadataFilter); err != nil {
		return nil, err
	}
	// Keep a single view of local state across all index segments. Otherwise a
	// search could observe half of a committed multi-vector update.
	for i := range db.segments {
		db.segments[i].mu.RLock()
	}
	defer func() {
		for i := range db.segments {
			db.segments[i].mu.RUnlock()
		}
	}()
	if err := db.available(ctx); err != nil {
		return nil, err
	}
	type response struct {
		results []*SearchResult
		err     error
	}
	responses := make(chan response, len(db.segments))
	for i := range db.segments {
		go func(seg *segment) {
			if err := ctx.Err(); err != nil {
				responses <- response{err: err}
				return
			}
			var candidates []string
			if len(q.MetadataFilter) > 0 {
				candidates = seg.metadata.Filter(q.Namespace, q.MetadataFilter)
				if len(candidates) == 0 {
					responses <- response{}
					return
				}
			}
			results, err := seg.index.Search(q.Vector, q.TopK, q.Namespace, candidates)
			responses <- response{results: results, err: err}
		}(&db.segments[i])
	}
	var results []*SearchResult
	var firstErr error
	for range db.segments {
		res := <-responses
		if res.err != nil {
			firstErr = errors.Join(firstErr, res.err)
		}
		results = append(results, res.results...)
	}
	if firstErr != nil {
		return nil, firstErr
	}
	sort.Slice(results, func(i, j int) bool {
		if results[i].Distance == results[j].Distance {
			return vectorKey(results[i].Vector.Namespace, results[i].Vector.ID) < vectorKey(results[j].Vector.Namespace, results[j].Vector.ID)
		}
		return results[i].Distance < results[j].Distance
	})
	if len(results) > q.TopK {
		results = results[:q.TopK]
	}
	copies := make([]*SearchResult, 0, len(results))
	for _, r := range results {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		v := copyForRead(r.Vector, q.OmitVectorData)
		copies = append(copies, &SearchResult{Vector: v, Distance: r.Distance})
	}
	return copies, nil
}

func (db *VectorDB) Delete(ctx context.Context, id, namespace string) error {
	return db.BatchDelete(ctx, []string{id}, namespace)
}
func (db *VectorDB) GetStats() *IndexStats {
	db.mu.RLock()
	defer db.mu.RUnlock()
	stats := &IndexStats{NamespaceCount: map[string]int{}, DimensionSize: db.config.DimensionSize, IndexType: db.config.IndexType}
	for i := range db.segments {
		seg := &db.segments[i]
		seg.mu.RLock()
		s := seg.index.Stats()
		seg.mu.RUnlock()
		stats.VectorCount += s.VectorCount
		for ns, count := range s.NamespaceCount {
			stats.NamespaceCount[ns] += count
		}
	}
	return stats
}
func (db *VectorDB) closeStorage() error {
	var err error
	if db.wal != nil {
		err = db.wal.Close()
	}
	return errors.Join(err, db.storage.Close())
}
func (db *VectorDB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	db.closed = true
	close(db.writes)
	<-db.stopped
	return db.closeStorage()
}
func (db *VectorDB) Health(ctx context.Context) error {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.available(ctx)
}
func (db *VectorDB) WALSize() int64 {
	if db.wal == nil {
		return 0
	}
	return db.wal.Size()
}

func (db *VectorDB) Export(ctx context.Context) ([]*Vector, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if err := db.available(ctx); err != nil {
		return nil, err
	}
	db.exportMu.RLock()
	defer db.exportMu.RUnlock()
	if err := db.available(ctx); err != nil {
		return nil, err
	}
	for i := range db.segments {
		db.segments[i].mu.RLock()
	}
	defer func() {
		for i := range db.segments {
			db.segments[i].mu.RUnlock()
		}
	}()
	return db.storage.LoadAll()
}

func copyValue(value interface{}) interface{} {
	switch v := value.(type) {
	case map[string]interface{}:
		result := make(map[string]interface{}, len(v))
		for k, x := range v {
			result[k] = copyValue(x)
		}
		return result
	case []interface{}:
		result := make([]interface{}, len(v))
		for i, x := range v {
			result[i] = copyValue(x)
		}
		return result
	default:
		return value
	}
}
func copyForRead(v *Vector, omitData bool) *Vector {
	copy := *v
	copy.Data = nil
	if !omitData {
		copy.Data = append([]float32(nil), v.Data...)
	}
	if v.Metadata != nil {
		copy.Metadata = copyValue(v.Metadata).(map[string]interface{})
	}
	return &copy
}
func ValidateVector(v *Vector, dimension int) error {
	d := &VectorDB{config: &Config{DimensionSize: dimension}}
	return d.validateVector(v)
}
func ValidateDelete(ids []string, namespace string) error {
	if len(ids) == 0 || len(ids) > 1000 || len(namespace) > 256 || strings.ContainsAny(namespace, "\x00\r\n") {
		return ErrInvalidArgument
	}
	for _, id := range ids {
		if strings.TrimSpace(id) == "" || len(id) > 512 {
			return ErrInvalidArgument
		}
	}
	return nil
}
