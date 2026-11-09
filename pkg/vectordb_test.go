package vectordb

import (
	"context"
	"testing"
)

func TestSearchIncludesOrthogonalVectors(t *testing.T) {
	d, err := NewVectorDB(&Config{DataDir: t.TempDir(), DimensionSize: 2, IndexType: "brute"})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx := context.Background()
	if err := d.Insert(ctx, &Vector{ID: "x", Data: []float32{0, 1}}); err != nil {
		t.Fatal(err)
	}
	results, err := d.Search(ctx, &SearchQuery{Vector: []float32{1, 0}, TopK: 1})
	if err != nil || len(results) != 1 || results[0].Distance != 1 {
		t.Fatalf("valid result discarded: %v %v", results, err)
	}
}
