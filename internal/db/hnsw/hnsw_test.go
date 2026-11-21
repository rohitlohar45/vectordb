package hnsw

import (
	"fmt"
	"math"
	"math/rand"
	"sort"
	"sync"
	"testing"
)

func randomVec(dim int, rng *rand.Rand) []float32 {
	v := make([]float32, dim)
	for i := range v {
		v[i] = rng.Float32()*2 - 1
	}
	return v
}

func TestHNSW_BasicInsertAndSearch(t *testing.T) {
	dim := 16
	cfg := DefaultConfig(dim)
	idx := NewIndex(cfg)

	rng := rand.New(rand.NewSource(42))
	vecs := make([][]float32, 20)
	for i := 0; i < 20; i++ {
		vecs[i] = randomVec(dim, rng)
		err := idx.Add(fmt.Sprintf("v%d", i), vecs[i], "default", nil)
		if err != nil {
			t.Fatalf("Add failed: %v", err)
		}
	}

	count, nsCounts := idx.Stats()
	if count != 20 {
		t.Errorf("Expected 20 vectors, got %d", count)
	}
	if nsCounts["default"] != 20 {
		t.Errorf("Expected 20 in default namespace, got %d", nsCounts["default"])
	}

	// Exact query search
	results, err := idx.Search(vecs[0], 1, "default", nil)
	if err != nil {
		t.Fatalf("Search failed: %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("Expected 1 result, got %d", len(results))
	}
	if results[0].ID != "v0" {
		t.Errorf("Expected ID v0, got %s", results[0].ID)
	}
	if results[0].Distance > 1e-4 {
		t.Errorf("Expected distance ~0 for identical vector, got %f", results[0].Distance)
	}
}

func TestHNSW_MultiLayerLevels(t *testing.T) {
	dim := 8
	cfg := DefaultConfig(dim)
	idx := NewIndex(cfg)

	rng := rand.New(rand.NewSource(123))
	for i := 0; i < 200; i++ {
		v := randomVec(dim, rng)
		if err := idx.Add(fmt.Sprintf("node_%d", i), v, "ns", nil); err != nil {
			t.Fatalf("Add failed: %v", err)
		}
	}

	if idx.entryPoint == nil {
		t.Fatal("Expected entry point to be set")
	}
	if idx.maxLevel < 0 {
		t.Errorf("Expected maxLevel >= 0, got %d", idx.maxLevel)
	}
	if idx.entryPoint.level != idx.maxLevel {
		t.Errorf("Expected entry point level %d to match maxLevel %d", idx.entryPoint.level, idx.maxLevel)
	}
}

func TestHNSW_SearchAccuracyVsBruteForce(t *testing.T) {
	dim := 16
	n := 150
	cfg := Config{
		M:              16,
		EfConstruction: 200,
		EfSearch:       64,
		Dimension:      dim,
	}
	idx := NewIndex(cfg)

	rng := rand.New(rand.NewSource(999))
	vectors := make(map[string][]float32)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("vec_%d", i)
		v := randomVec(dim, rng)
		vectors[id] = v
		if err := idx.Add(id, v, "main", nil); err != nil {
			t.Fatalf("Add failed: %v", err)
		}
	}

	numQueries := 20
	recallHits := 0
	topK := 5

	for q := 0; q < numQueries; q++ {
		query := randomVec(dim, rng)

		// Brute force calculation
		type cand struct {
			id   string
			dist float32
		}
		var bruteForceList []cand
		qNorm, _ := normalize(query)
		for id, v := range vectors {
			vNorm, _ := normalize(v)
			var dot float32
			for i := range qNorm {
				dot += qNorm[i] * vNorm[i]
			}
			dist := 1.0 - dot
			if dist < 0 {
				dist = 0
			}
			bruteForceList = append(bruteForceList, cand{id: id, dist: dist})
		}
		sort.Slice(bruteForceList, func(i, j int) bool {
			return bruteForceList[i].dist < bruteForceList[j].dist
		})

		// HNSW search
		results, err := idx.Search(query, topK, "main", nil)
		if err != nil {
			t.Fatalf("HNSW search error: %v", err)
		}
		if len(results) < topK {
			t.Fatalf("Expected %d results, got %d", topK, len(results))
		}

		hnswSet := make(map[string]bool)
		for _, r := range results {
			hnswSet[r.ID] = true
		}

		for i := 0; i < topK; i++ {
			if hnswSet[bruteForceList[i].id] {
				recallHits++
			}
		}
	}

	recall := float64(recallHits) / float64(numQueries*topK)
	if recall < 0.85 {
		t.Errorf("Recall too low: got %.2f, expected >= 0.85", recall)
	}
}

func TestHNSW_NamespaceFiltering(t *testing.T) {
	dim := 16
	cfg := DefaultConfig(dim)
	idx := NewIndex(cfg)

	rng := rand.New(rand.NewSource(77))
	for i := 0; i < 30; i++ {
		ns := "odd"
		if i%2 == 0 {
			ns = "even"
		}
		v := randomVec(dim, rng)
		if err := idx.Add(fmt.Sprintf("id_%d", i), v, ns, nil); err != nil {
			t.Fatalf("Add failed: %v", err)
		}
	}

	query := randomVec(dim, rng)
	resultsEven, err := idx.Search(query, 10, "even", nil)
	if err != nil {
		t.Fatalf("Search failed: %v", err)
	}
	for _, r := range resultsEven {
		if r.Namespace != "even" {
			t.Errorf("Expected namespace even, got %s", r.Namespace)
		}
	}

	resultsOdd, err := idx.Search(query, 10, "odd", nil)
	if err != nil {
		t.Fatalf("Search failed: %v", err)
	}
	for _, r := range resultsOdd {
		if r.Namespace != "odd" {
			t.Errorf("Expected namespace odd, got %s", r.Namespace)
		}
	}
}

func TestHNSW_CandidateIDsFiltering(t *testing.T) {
	dim := 8
	cfg := DefaultConfig(dim)
	idx := NewIndex(cfg)

	rng := rand.New(rand.NewSource(101))
	for i := 0; i < 50; i++ {
		v := randomVec(dim, rng)
		if err := idx.Add(fmt.Sprintf("id_%d", i), v, "default", nil); err != nil {
			t.Fatalf("Add failed: %v", err)
		}
	}

	candidates := []string{"id_5", "id_15", "id_25"}
	query := randomVec(dim, rng)
	results, err := idx.Search(query, 5, "default", candidates)
	if err != nil {
		t.Fatalf("Search failed: %v", err)
	}

	if len(results) > 3 {
		t.Errorf("Expected at most 3 results, got %d", len(results))
	}
	for _, r := range results {
		found := false
		for _, c := range candidates {
			if r.ID == c {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("Result ID %s was not in candidateIDs", r.ID)
		}
	}
}

func TestHNSW_UpdateAndDelete(t *testing.T) {
	dim := 8
	cfg := DefaultConfig(dim)
	idx := NewIndex(cfg)

	v1 := []float32{1, 0, 0, 0, 0, 0, 0, 0}
	v2 := []float32{0, 1, 0, 0, 0, 0, 0, 0}

	_ = idx.Add("node1", v1, "default", "val1")
	_ = idx.Add("node2", v2, "default", "val2")

	// Update node1
	v1Updated := []float32{0, 1, 0, 0, 0, 0, 0, 0}
	if err := idx.Update("node1", v1Updated, "default", "val1_updated"); err != nil {
		t.Fatalf("Update failed: %v", err)
	}

	results, err := idx.Search(v1Updated, 1, "default", nil)
	if err != nil {
		t.Fatalf("Search failed: %v", err)
	}
	if len(results) == 0 || results[0].Distance > 1e-4 {
		t.Errorf("Expected close match after update")
	}

	// Delete node1
	if err := idx.Delete("node1"); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}

	resultsAfterDel, err := idx.Search(v1Updated, 5, "default", nil)
	if err != nil {
		t.Fatalf("Search failed: %v", err)
	}
	for _, r := range resultsAfterDel {
		if r.ID == "node1" {
			t.Errorf("Deleted node1 was still found in search results")
		}
	}
}

func TestHNSW_ConcurrentAccess(t *testing.T) {
	dim := 8
	cfg := DefaultConfig(dim)
	idx := NewIndex(cfg)

	// Pre-populate
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 20; i++ {
		_ = idx.Add(fmt.Sprintf("init_%d", i), randomVec(dim, rng), "ns", nil)
	}

	var wg sync.WaitGroup
	// Concurrently add and search
	for g := 0; g < 10; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			localRng := rand.New(rand.NewSource(int64(gid * 100)))
			for i := 0; i < 20; i++ {
				v := randomVec(dim, localRng)
				if i%2 == 0 {
					_ = idx.Add(fmt.Sprintf("g%d_%d", gid, i), v, "ns", nil)
				} else {
					_, _ = idx.Search(v, 3, "ns", nil)
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestHNSW_DimensionMismatch(t *testing.T) {
	dim := 8
	cfg := DefaultConfig(dim)
	idx := NewIndex(cfg)

	err := idx.Add("bad", []float32{1, 2}, "ns", nil)
	if err == nil {
		t.Error("Expected error for vector dimension mismatch on Add")
	}

	_, err = idx.Search([]float32{1, 2}, 5, "ns", nil)
	if err == nil {
		t.Error("Expected error for query dimension mismatch on Search")
	}
}

func TestHNSW_ZeroVector(t *testing.T) {
	dim := 4
	cfg := DefaultConfig(dim)
	idx := NewIndex(cfg)

	zeroVec := []float32{0, 0, 0, 0}
	if err := idx.Add("zero", zeroVec, "ns", nil); err != nil {
		t.Fatalf("Failed to add zero vector: %v", err)
	}

	results, err := idx.Search(zeroVec, 1, "ns", nil)
	if err != nil {
		t.Fatalf("Search failed: %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("Expected 1 result, got %d", len(results))
	}
	if results[0].Distance != math.MaxFloat32 {
		t.Errorf("Expected distance MaxFloat32 for zero vector, got %f", results[0].Distance)
	}
}

func TestDuplicateVectorsReturnRequestedCount(t *testing.T) {
	idx := NewIndex(DefaultConfig(2))
	for i := 0; i < 250; i++ {
		if err := idx.Add(fmt.Sprint(i), []float32{1, 0}, "a", nil); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 50; i++ {
		if err := idx.Delete(fmt.Sprint(i)); err != nil {
			t.Fatal(err)
		}
	}
	results, err := idx.Search([]float32{1, 0}, 200, "a", nil)
	if err != nil || len(results) != 200 {
		t.Fatalf("short result set for duplicate vectors: count=%d err=%v", len(results), err)
	}
	seen := map[string]bool{}
	for _, r := range results {
		if seen[r.ID] {
			t.Fatal("duplicate result")
		}
		seen[r.ID] = true
		if r.Distance != 0 {
			t.Fatal("wrong duplicate-vector distance")
		}
	}
}

func TestRecallAt128DimensionsAfterBufferReuse(t *testing.T) {
	cfg := DefaultConfig(128)
	cfg.EfSearch = 64
	idx := NewIndex(cfg)
	idx.rand = rand.New(rand.NewSource(17))
	rng := rand.New(rand.NewSource(23))
	vectors := make([][]float32, 1000)
	for i := range vectors {
		vectors[i] = randomVec(128, rng)
		if err := idx.Add(fmt.Sprint(i), vectors[i], "a", nil); err != nil {
			t.Fatal(err)
		}
	}
	// Repeated updates and deletes exercise reusable visitation slots.
	for i := 0; i < 100; i++ {
		if err := idx.Update(fmt.Sprint(i), vectors[i], "a", nil); err != nil {
			t.Fatal(err)
		}
	}
	var hits int
	for queryIndex := 0; queryIndex < 32; queryIndex++ {
		query := randomVec(128, rng)
		norm, _ := normalize(query)
		exact := make([]struct {
			id       string
			distance float32
		}, len(vectors))
		for i, vector := range vectors {
			normalized, _ := normalize(vector)
			exact[i].id = fmt.Sprint(i)
			exact[i].distance = idx.distance(norm, normalized)
		}
		sort.Slice(exact, func(i, j int) bool { return exact[i].distance < exact[j].distance })
		result, err := idx.Search(query, 10, "a", nil)
		if err != nil {
			t.Fatal(err)
		}
		wanted := map[string]bool{}
		for _, item := range exact[:10] {
			wanted[item.id] = true
		}
		for _, item := range result {
			if wanted[item.ID] {
				hits++
			}
		}
	}
	recall := float64(hits) / 320
	if recall < .9 {
		t.Fatalf("recall@10 %.3f is below 0.90", recall)
	}
	t.Logf("recall@10 %.3f", recall)
}
