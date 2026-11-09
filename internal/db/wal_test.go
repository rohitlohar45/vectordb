package db

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestWALRecovery(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{DataDir: dir, DimensionSize: 2, IndexType: "brute", WALEnabled: true}
	d, err := NewVectorDB(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := d.Insert(ctx, &Vector{ID: "deleted", Data: []float32{1, 0}}); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	w, err := NewWAL(filepath.Join(dir, "wal"))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range []*WALEntry{
		{Operation: "DELETE", Vector: &Vector{ID: "deleted"}},
		{Operation: "INSERT", Vector: &Vector{ID: "pending", Data: []float32{0, 1}, Metadata: map[string]interface{}{"large": string(make([]byte, 100000))}}},
	} {
		if err := w.Append(entry); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(dir, "wal", "wal.log"), os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"operation":`); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	d, err = NewVectorDB(cfg)
	if err != nil {
		t.Fatal(err)
	}
	results, err := d.Search(ctx, &SearchQuery{Vector: []float32{0, 1}, TopK: 10})
	if err != nil || len(results) != 1 || results[0].Vector.ID != "pending" {
		t.Fatalf("replay did not restore storage: %v %v", results, err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d, err = NewVectorDB(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if d.GetStats().VectorCount != 1 {
		t.Fatal("replayed data not persisted")
	}
}
