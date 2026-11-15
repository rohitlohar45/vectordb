package db

import (
	"fmt"
	"math"
	"sort"
	"sync"

	"rohitlohar45/vectordb/internal/db/hnsw"
)

type Index interface {
	Add(vector *Vector) error
	Search(query []float32, topK int, namespace string, candidateIDs []string) ([]*SearchResult, error)
	Update(vector *Vector) error
	Delete(id, namespace string) error
	Stats() *IndexStats
}

type BruteForceIndex struct {
	vectors   map[string]*Vector
	dimension int
	mu        sync.RWMutex
}

func NewBruteForceIndex(dimension int) *BruteForceIndex {
	return &BruteForceIndex{
		vectors:   make(map[string]*Vector),
		dimension: dimension,
	}
}

func (idx *BruteForceIndex) Add(vector *Vector) error {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	if len(vector.Data) != idx.dimension {
		return fmt.Errorf("vector dimension mismatch: expected %d, got %d", idx.dimension, len(vector.Data))
	}

	idx.vectors[vectorKey(vector.Namespace, vector.ID)] = vector
	return nil
}

func (idx *BruteForceIndex) Search(query []float32, topK int, namespace string, candidateIDs []string) ([]*SearchResult, error) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	if len(query) != idx.dimension {
		return nil, fmt.Errorf("query dimension mismatch: expected %d, got %d", idx.dimension, len(query))
	}

	if topK <= 0 {
		return []*SearchResult{}, nil
	}

	var candidates []*Vector
	candidateSet := make(map[string]bool)

	if len(candidateIDs) > 0 {
		for _, id := range candidateIDs {
			candidateSet[id] = true
		}
	}

	for _, vector := range idx.vectors {
		if namespace != "" && vector.Namespace != namespace {
			continue
		}
		if len(candidateIDs) > 0 && !candidateSet[vectorKey(vector.Namespace, vector.ID)] {
			continue
		}
		candidates = append(candidates, vector)
	}

	var results []*SearchResult
	for _, vector := range candidates {
		distance := cosineSimilarity(query, vector.Data)
		results = append(results, &SearchResult{
			Vector:   vector,
			Distance: distance,
		})
	}

	sort.Slice(results, func(i, j int) bool {
		return results[i].Distance < results[j].Distance
	})

	if topK > len(results) {
		topK = len(results)
	}
	return results[:topK], nil
}

func (idx *BruteForceIndex) Update(vector *Vector) error {
	return idx.Add(vector)
}

func (idx *BruteForceIndex) Delete(id, namespace string) error {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	delete(idx.vectors, vectorKey(namespace, id))
	return nil
}

func (idx *BruteForceIndex) Stats() *IndexStats {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	namespaceCounts := make(map[string]int)
	for _, vector := range idx.vectors {
		namespaceCounts[vector.Namespace]++
	}

	return &IndexStats{
		VectorCount:    len(idx.vectors),
		NamespaceCount: namespaceCounts,
		DimensionSize:  idx.dimension,
		IndexType:      "brute",
	}
}

type HNSWIndex struct {
	index     *hnsw.Index
	dimension int
}

func NewHNSWIndex(dimension int) *HNSWIndex {
	cfg := hnsw.DefaultConfig(dimension)
	return &HNSWIndex{
		index:     hnsw.NewIndex(cfg),
		dimension: dimension,
	}
}

func (idx *HNSWIndex) Add(vector *Vector) error {
	if len(vector.Data) != idx.dimension {
		return fmt.Errorf("vector dimension mismatch: expected %d, got %d", idx.dimension, len(vector.Data))
	}
	return idx.index.Add(vectorKey(vector.Namespace, vector.ID), vector.Data, vector.Namespace, vector)
}

func (idx *HNSWIndex) Search(query []float32, topK int, namespace string, candidateIDs []string) ([]*SearchResult, error) {
	if len(query) != idx.dimension {
		return nil, fmt.Errorf("query dimension mismatch: expected %d, got %d", idx.dimension, len(query))
	}

	rawResults, err := idx.index.Search(query, topK, namespace, candidateIDs)
	if err != nil {
		return nil, err
	}

	results := make([]*SearchResult, len(rawResults))
	for i, res := range rawResults {
		var vec *Vector
		if v, ok := res.Value.(*Vector); ok && v != nil {
			vec = v
		} else {
			vec = &Vector{
				ID:        res.ID,
				Data:      res.Vector,
				Namespace: res.Namespace,
			}
		}
		results[i] = &SearchResult{
			Vector:   vec,
			Distance: res.Distance,
		}
	}
	return results, nil
}

func (idx *HNSWIndex) Update(vector *Vector) error {
	if len(vector.Data) != idx.dimension {
		return fmt.Errorf("vector dimension mismatch: expected %d, got %d", idx.dimension, len(vector.Data))
	}
	return idx.index.Update(vectorKey(vector.Namespace, vector.ID), vector.Data, vector.Namespace, vector)
}

func (idx *HNSWIndex) Delete(id, namespace string) error {
	return idx.index.Delete(vectorKey(namespace, id))
}

func (idx *HNSWIndex) Stats() *IndexStats {
	count, nsCounts := idx.index.Stats()
	return &IndexStats{
		VectorCount:    count,
		NamespaceCount: nsCounts,
		DimensionSize:  idx.dimension,
		IndexType:      "hnsw",
	}
}

func cosineSimilarity(a, b []float32) float32 {
	if len(a) != len(b) {
		return math.MaxFloat32
	}

	var dotProduct, normA, normB float64
	for i := range a {
		x, y := float64(a[i]), float64(b[i])
		dotProduct += x * y
		normA += x * x
		normB += y * y
	}
	if normA == 0 || normB == 0 {
		return math.MaxFloat32
	}
	similarity := dotProduct / (math.Sqrt(normA) * math.Sqrt(normB))
	return float32(1 - math.Max(-1, math.Min(1, similarity)))
}

func NewTunedHNSWIndex(config Config) *HNSWIndex {
	cfg := hnsw.DefaultConfig(config.DimensionSize)
	if config.HNSWM > 0 {
		cfg.M = config.HNSWM
	}
	if config.EfConstruction > 0 {
		cfg.EfConstruction = config.EfConstruction
	}
	if config.EfSearch > 0 {
		cfg.EfSearch = config.EfSearch
	}
	return &HNSWIndex{index: hnsw.NewIndex(cfg), dimension: config.DimensionSize}
}
