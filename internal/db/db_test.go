package db

import (
	"context"
	"fmt"
	"math"
	"sync"
	"testing"
)

func TestPersistenceAndNamespaces(t *testing.T) {
	for _, kind := range []string{"brute", "hnsw"} {
		for _, wal := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/wal=%v", kind, wal), func(t *testing.T) {
				cfg := &Config{DataDir: t.TempDir(), DimensionSize: 2, IndexType: kind, WALEnabled: wal}
				d, err := NewVectorDB(cfg)
				if err != nil {
					t.Fatal(err)
				}
				ctx := context.Background()
				for _, ns := range []string{"", "a:b", "a"} {
					v := &Vector{ID: "x:y", Namespace: ns, Data: []float32{1, 0}, Metadata: map[string]interface{}{"n": 7, "null": nil}}
					if err := d.Insert(ctx, v); err != nil {
						t.Fatal(err)
					}
					v.Data[0] = 0
				}
				if d.GetStats().VectorCount != 3 {
					t.Fatal("namespace collision")
				}
				q := &SearchQuery{Vector: []float32{1, 0}, TopK: 10, MetadataFilter: map[string]interface{}{"n": 7, "null": nil}}
				results, err := d.Search(ctx, q)
				if err != nil || len(results) != 3 {
					t.Fatalf("filter: %v %v", results, err)
				}
				results[0].Vector.Data[0] = 0
				if err := d.Delete(ctx, "x:y", "a:b"); err != nil {
					t.Fatal(err)
				}
				if err := d.Update(ctx, &Vector{ID: "x:y", Namespace: "a", Data: []float32{0, 1}, Metadata: map[string]interface{}{"n": 8}}); err != nil {
					t.Fatal(err)
				}
				if err := d.Close(); err != nil {
					t.Fatal(err)
				}
				d, err = NewVectorDB(cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer d.Close()
				if d.GetStats().VectorCount != 2 {
					t.Fatal("wrong recovered count")
				}
				q.MetadataFilter = map[string]interface{}{"n": 7}
				results, err = d.Search(ctx, q)
				if err != nil || len(results) != 1 || results[0].Vector.Namespace != "" || results[0].Vector.Data[0] != 1 {
					t.Fatalf("recovery: %v %v", results, err)
				}
			})
		}
	}
}

func TestValidationAndConcurrentClose(t *testing.T) {
	if _, err := NewVectorDB(nil); err == nil {
		t.Fatal("nil config accepted")
	}
	cfg := &Config{DataDir: t.TempDir(), DimensionSize: 2, WALEnabled: true}
	d, err := NewVectorDB(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, v := range []*Vector{nil, {ID: "", Data: []float32{1, 0}}, {ID: "bad", Data: []float32{1}}, {ID: "bad", Data: []float32{float32(math.NaN()), 0}}} {
		if err := d.Insert(ctx, v); err == nil {
			t.Fatal("invalid vector accepted")
		}
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d, err = NewVectorDB(cfg)
	if err != nil {
		t.Fatal("invalid write poisoned recovery", err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_ = d.Insert(ctx, &Vector{ID: "x", Data: []float32{1, 0}})
				_, _ = d.Search(ctx, &SearchQuery{Vector: []float32{1, 0}, TopK: 1})
			}
		}()
	}
	_ = d.Close()
	wg.Wait()
}

func TestDurableFailureRequiresRestart(t *testing.T) {
	cfg := &Config{DataDir: t.TempDir(), DimensionSize: 2, IndexType: "brute", WALEnabled: true}
	d, err := NewVectorDB(cfg)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate a failed storage transaction after the WAL has been synced.
	if err := d.storage.Close(); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := d.Insert(ctx, &Vector{ID: "pending", Data: []float32{1, 0}}); err == nil {
		t.Fatal("failed storage write accepted")
	}
	if err := d.Health(ctx); err == nil {
		t.Fatal("failed database remained healthy")
	}
	if err := d.Insert(ctx, &Vector{ID: "later", Data: []float32{0, 1}}); err == nil {
		t.Fatal("write after durable failure accepted")
	}
	_ = d.Close()
	d, err = NewVectorDB(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	results, err := d.Search(ctx, &SearchQuery{Vector: []float32{1, 0}, TopK: 10})
	if err != nil || len(results) != 1 || results[0].Vector.ID != "pending" {
		t.Fatalf("pending write lost: %v %v", results, err)
	}
}

func TestBatchValidationAndConcurrentWrites(t *testing.T) {
	d, err := NewVectorDB(&Config{DataDir: t.TempDir(), DimensionSize: 2, WALEnabled: true, Shards: 4, IndexType: "brute"})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx := context.Background()
	if err := d.BatchInsert(ctx, []*Vector{{ID: "good", Data: []float32{1, 0}}, {ID: "bad", Data: []float32{1}}}); err == nil {
		t.Fatal("invalid batch accepted")
	}
	if d.GetStats().VectorCount != 0 {
		t.Fatal("invalid batch partially applied")
	}
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if err := d.BatchInsert(ctx, []*Vector{{ID: fmt.Sprint(i), Data: []float32{1, 0}}, {ID: fmt.Sprint(i), Namespace: "other", Data: []float32{0, 1}}}); err != nil {
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
	if d.GetStats().VectorCount != 64 {
		t.Fatal("concurrent write lost")
	}
	results, err := d.Search(ctx, &SearchQuery{Vector: []float32{1, 0}, TopK: 32})
	if err != nil || len(results) != 32 {
		t.Fatalf("merge: %d %v", len(results), err)
	}
	for _, r := range results {
		if r.Vector.Namespace != "" {
			t.Fatal("wrong global top-k")
		}
	}
	if err := d.BatchDelete(ctx, []string{"0", "1"}, ""); err != nil {
		t.Fatal(err)
	}
	if d.GetStats().VectorCount != 62 {
		t.Fatal("batch delete crossed namespace")
	}
}

func TestCompactSearchPreservesStoredEmbedding(t *testing.T) {
	d, err := NewVectorDB(&Config{DataDir: t.TempDir(), DimensionSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx := context.Background()
	if err := d.Insert(ctx, &Vector{ID: "x", Data: []float32{1, 0}, Metadata: map[string]interface{}{"tag": "test"}}); err != nil {
		t.Fatal(err)
	}
	q := &SearchQuery{Vector: []float32{1, 0}, TopK: 1, OmitVectorData: true}
	compact, err := d.Search(ctx, q)
	if err != nil || len(compact) != 1 || compact[0].Vector.Data != nil || compact[0].Vector.Metadata["tag"] != "test" {
		t.Fatalf("compact response: %v %v", compact, err)
	}
	q.OmitVectorData = false
	full, err := d.Search(ctx, q)
	if err != nil || len(full) != 1 || len(full[0].Vector.Data) != 2 || full[0].Vector.Data[0] != 1 {
		t.Fatal("projection changed stored embedding", err)
	}
}

func TestSearchDoesNotObservePartialLocalBatch(t *testing.T) {
	d, err := NewVectorDB(&Config{DataDir: t.TempDir(), DimensionSize: 2, Shards: 8, IndexType: "brute"})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx := context.Background()
	batch := func(version int) []*Vector {
		return []*Vector{{ID: "left", Data: []float32{1, 0}, Metadata: map[string]interface{}{"version": version}}, {ID: "right", Data: []float32{0, 1}, Metadata: map[string]interface{}{"version": version}}}
	}
	if err := d.BatchInsert(ctx, batch(0)); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 1; i <= 100; i++ {
			if err := d.BatchInsert(ctx, batch(i)); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	for i := 0; i < 1000; i++ {
		results, err := d.Search(ctx, &SearchQuery{Vector: []float32{1, 1}, TopK: 2})
		if err != nil || len(results) != 2 {
			t.Fatal(err)
		}
		if results[0].Vector.Metadata["version"] != results[1].Vector.Metadata["version"] {
			t.Fatal("search observed a partially applied local batch")
		}
		if i%50 == 0 {
			snapshot, err := d.Export(ctx)
			if err != nil || len(snapshot) != 2 {
				t.Fatal("export failed", err)
			}
			if snapshot[0].Metadata["version"] != snapshot[1].Metadata["version"] {
				t.Fatal("export observed a partially persisted batch")
			}
		}
	}
	<-done
}
