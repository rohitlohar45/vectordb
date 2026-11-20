package db

import (
	"testing"
)

func TestStorageRoundTripAndIsolation(t *testing.T) {
	dir := t.TempDir()
	s, err := NewStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	vector := &Vector{ID: "x:y", Namespace: "a:b", Data: []float32{1, 0}, Metadata: map[string]interface{}{"n": 2}}
	if err := s.Store(vector); err != nil {
		t.Fatal(err)
	}
	loaded, err := s.Load(vector.ID, vector.Namespace)
	if err != nil || loaded.ID != vector.ID || loaded.Namespace != vector.Namespace {
		t.Fatalf("round trip %v %v", loaded, err)
	}
	if _, err := s.Load(vector.ID, "other"); err == nil {
		t.Fatal("cross-namespace load")
	}
	if err := s.Delete(vector.ID, "other"); err != nil {
		t.Fatal(err)
	}
	if all, err := s.LoadAll(); err != nil || len(all) != 1 {
		t.Fatal("cross-namespace delete", all, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = NewStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Load(vector.ID, vector.Namespace); err != nil {
		t.Fatal("restart lost vector", err)
	}
	if err := s.Delete(vector.ID, vector.Namespace); err != nil {
		t.Fatal(err)
	}
	if all, err := s.LoadAll(); err != nil || len(all) != 0 {
		t.Fatal("delete was not persisted", all, err)
	}
}

func TestInvalidDatabaseConfigurations(t *testing.T) {
	for _, cfg := range []*Config{nil, {DimensionSize: 0}, {DimensionSize: 2, IndexType: "unknown"}, {DimensionSize: 2, Shards: -1}, {DimensionSize: 2, HNSWM: 1}, {DimensionSize: 2, WriteBatchSize: -1}, {DimensionSize: 2, EfSearch: -1}} {
		if d, err := NewVectorDB(cfg); err == nil {
			_ = d.Close()
			t.Fatalf("invalid config accepted: %+v", cfg)
		}
	}
}
