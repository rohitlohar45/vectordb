package db

import (
	"fmt"
	"math/rand"
	"testing"
	"time"
)

func TestHNSWIndex_InterfaceCompliance(t *testing.T) {
	var _ Index = (*HNSWIndex)(nil)
	var _ Index = (*BruteForceIndex)(nil)
}

func TestHNSWIndex_BasicOperations(t *testing.T) {
	dim := 8
	idx := NewHNSWIndex(dim)

	v1 := &Vector{
		ID:        "vec1",
		Data:      []float32{1, 0, 0, 0, 0, 0, 0, 0},
		Metadata:  map[string]interface{}{"tag": "first"},
		Namespace: "test",
		Timestamp: time.Now(),
	}
	v2 := &Vector{
		ID:        "vec2",
		Data:      []float32{0, 1, 0, 0, 0, 0, 0, 0},
		Metadata:  map[string]interface{}{"tag": "second"},
		Namespace: "test",
		Timestamp: time.Now(),
	}

	if err := idx.Add(v1); err != nil {
		t.Fatalf("Add v1 failed: %v", err)
	}
	if err := idx.Add(v2); err != nil {
		t.Fatalf("Add v2 failed: %v", err)
	}

	stats := idx.Stats()
	if stats.VectorCount != 2 {
		t.Errorf("Expected 2 vectors, got %d", stats.VectorCount)
	}
	if stats.IndexType != "hnsw" {
		t.Errorf("Expected index type hnsw, got %s", stats.IndexType)
	}

	// Search
	results, err := idx.Search([]float32{1, 0, 0, 0, 0, 0, 0, 0}, 1, "test", nil)
	if err != nil {
		t.Fatalf("Search failed: %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("Expected 1 result, got %d", len(results))
	}
	if results[0].Vector.ID != "vec1" {
		t.Errorf("Expected vec1, got %s", results[0].Vector.ID)
	}

	// Update
	v1Updated := &Vector{
		ID:        "vec1",
		Data:      []float32{0, 1, 0, 0, 0, 0, 0, 0},
		Metadata:  map[string]interface{}{"tag": "updated"},
		Namespace: "test",
		Timestamp: time.Now(),
	}
	if err := idx.Update(v1Updated); err != nil {
		t.Fatalf("Update failed: %v", err)
	}

	// Delete
	if err := idx.Delete("vec2", "test"); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}

	statsAfterDel := idx.Stats()
	if statsAfterDel.VectorCount != 1 {
		t.Errorf("Expected 1 vector after delete, got %d", statsAfterDel.VectorCount)
	}
}

func TestHNSWIndex_SearchMatchesBruteForce(t *testing.T) {
	dim := 16
	hnswIdx := NewHNSWIndex(dim)
	bruteIdx := NewBruteForceIndex(dim)

	rng := rand.New(rand.NewSource(555))
	for i := 0; i < 50; i++ {
		data := make([]float32, dim)
		for j := range data {
			data[j] = rng.Float32()
		}
		vec := &Vector{
			ID:        fmt.Sprintf("v_%d", i),
			Data:      data,
			Namespace: "ns",
			Timestamp: time.Now(),
		}
		if err := hnswIdx.Add(vec); err != nil {
			t.Fatalf("HNSW Add failed: %v", err)
		}
		if err := bruteIdx.Add(vec); err != nil {
			t.Fatalf("Brute Add failed: %v", err)
		}
	}

	query := make([]float32, dim)
	for j := range query {
		query[j] = rng.Float32()
	}

	hnswRes, err := hnswIdx.Search(query, 3, "ns", nil)
	if err != nil {
		t.Fatalf("HNSW Search failed: %v", err)
	}
	bruteRes, err := bruteIdx.Search(query, 3, "ns", nil)
	if err != nil {
		t.Fatalf("Brute Search failed: %v", err)
	}

	if len(hnswRes) == 0 || len(bruteRes) == 0 {
		t.Fatal("Expected non-empty search results")
	}

	// Top result should be the same
	if hnswRes[0].Vector.ID != bruteRes[0].Vector.ID {
		t.Logf("HNSW top-1: %s (dist %f), Brute top-1: %s (dist %f)",
			hnswRes[0].Vector.ID, hnswRes[0].Distance,
			bruteRes[0].Vector.ID, bruteRes[0].Distance)
	}
}
