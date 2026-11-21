package hnsw

import (
	"container/heap"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"sync"
	"time"
)

// Config holds configuration parameters for the HNSW index.
type Config struct {
	M              int // Max connections per node (default: 16)
	EfConstruction int // Size of dynamic candidate list during construction (default: 200)
	EfSearch       int // Size of dynamic candidate list during search (default: 50)
	MaxLevel       int // Max number of layers (auto-calculated if 0)
	Dimension      int // Vector dimension
}

// SearchResult holds search result from HNSW index.
type SearchResult struct {
	ID        string
	Vector    []float32
	Distance  float32
	Namespace string
	Value     any
}

// Node represents an element in the HNSW multi-layer graph.
type Node struct {
	slot      int
	id        string
	vector    []float32 // Pre-normalized vector
	rawVector []float32 // Original vector
	namespace string
	value     any
	level     int
	isZero    bool
	friends   [][]*Node // Neighbor connections per level
}

// Index represents the Hierarchical Navigable Small World index.
type Index struct {
	visitPool  sync.Pool
	slotCount  int
	freeSlots  []int
	config     Config
	mL         float64
	mu         sync.RWMutex
	nodes      map[string]*Node
	entryPoint *Node
	maxLevel   int
	rand       *rand.Rand
	randMu     sync.Mutex
}

// DefaultConfig returns a default configuration for a given vector dimension.
func DefaultConfig(dimension int) Config {
	return Config{
		M:              16,
		EfConstruction: 200,
		EfSearch:       50,
		MaxLevel:       0,
		Dimension:      dimension,
	}
}

// NewIndex creates a new HNSW index with the given configuration.
func NewIndex(config Config) *Index {
	if config.M <= 0 {
		config.M = 16
	}
	if config.EfConstruction <= 0 {
		config.EfConstruction = 200
	}
	if config.EfSearch <= 0 {
		config.EfSearch = 50
	}
	mL := 1.0 / math.Log(float64(config.M))
	if config.MaxLevel <= 0 {
		config.MaxLevel = 16
	}

	return &Index{
		visitPool:  sync.Pool{New: func() any { return &visits{} }},
		config:     config,
		mL:         mL,
		nodes:      make(map[string]*Node),
		entryPoint: nil,
		maxLevel:   -1,
		rand:       rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

type visits struct {
	marks []uint32
	epoch uint32
	items []distItem
}

func (v *visits) item(node *Node, distance float32) *distItem {
	v.items = append(v.items, distItem{node: node, dist: distance})
	return &v.items[len(v.items)-1]
}
func (idx *Index) releaseVisits(v *visits) {
	clear(v.items)
	v.items = v.items[:0]
	idx.visitPool.Put(v)
}

func (idx *Index) acquireVisits() *visits {
	v := idx.visitPool.Get().(*visits)
	if len(v.marks) < idx.slotCount {
		v.marks = append(v.marks, make([]uint32, idx.slotCount-len(v.marks))...)
	}
	v.epoch++
	if v.epoch == 0 {
		clear(v.marks)
		v.epoch = 1
	}
	return v
}
func (v *visits) mark(node *Node) bool {
	if v.marks[node.slot] == v.epoch {
		return false
	}
	v.marks[node.slot] = v.epoch
	return true
}

type distItem struct {
	node *Node
	dist float32
}

// minHeap is a min-priority queue ordered by dist ascending (smallest dist at root).
type minHeap []*distItem

func (h minHeap) Len() int           { return len(h) }
func (h minHeap) Less(i, j int) bool { return h[i].dist < h[j].dist }
func (h minHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *minHeap) Push(x any)        { *h = append(*h, x.(*distItem)) }
func (h *minHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// maxHeap is a max-priority queue ordered by dist descending (largest dist at root).
type maxHeap []*distItem

func (h maxHeap) Len() int           { return len(h) }
func (h maxHeap) Less(i, j int) bool { return h[i].dist > h[j].dist }
func (h maxHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *maxHeap) Push(x any)        { *h = append(*h, x.(*distItem)) }
func (h *maxHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

func (h maxHeap) worstDist() float32 {
	if len(h) == 0 {
		return math.MaxFloat32
	}
	return h[0].dist
}

// normalize computes the unit vector (L2 norm) for cosine distance calculations.
func normalize(v []float32) ([]float32, bool) {
	var normSq float64
	for _, x := range v {
		normSq += float64(x) * float64(x)
	}
	if normSq == 0 {
		return make([]float32, len(v)), true
	}
	invNorm := 1.0 / math.Sqrt(normSq)
	normed := make([]float32, len(v))
	for i, x := range v {
		normed[i] = float32(float64(x) * invNorm)
	}
	return normed, false
}

// distance calculates cosine distance between two pre-normalized vectors: 1 - dot_product.
func (idx *Index) distance(a, b []float32) float32 {
	b = b[:len(a)]
	var x0, x1, x2, x3 float32
	i := 0
	for ; i+3 < len(a); i += 4 {
		x0 += a[i] * b[i]
		x1 += a[i+1] * b[i+1]
		x2 += a[i+2] * b[i+2]
		x3 += a[i+3] * b[i+3]
	}
	dot := x0 + x1 + x2 + x3
	for ; i < len(a); i++ {
		dot += a[i] * b[i]
	}
	dist := 1.0 - dot
	if dist < 0 {
		return 0
	}
	return dist
}

func (idx *Index) nodeDistance(query []float32, queryIsZero bool, n *Node) float32 {
	if queryIsZero || n.isZero {
		return math.MaxFloat32
	}
	return idx.distance(query, n.vector)
}

func (idx *Index) randomLevel() int {
	idx.randMu.Lock()
	r := idx.rand.Float64()
	idx.randMu.Unlock()

	if r <= 0 {
		r = 1e-10
	}
	lvl := int(-math.Log(r) * idx.mL)
	if idx.config.MaxLevel > 0 && lvl > idx.config.MaxLevel {
		lvl = idx.config.MaxLevel
	}
	return lvl
}

func addConnection(from, to *Node, lc int) {
	if from == to {
		return
	}
	for _, n := range from.friends[lc] {
		if n.id == to.id {
			return
		}
	}
	from.friends[lc] = append(from.friends[lc], to)
}

func (idx *Index) shrinkConnections(n *Node, lc int, mMax int) {
	if len(n.friends[lc]) <= mMax {
		return
	}
	type nbrDist struct {
		nbr  *Node
		dist float32
	}
	list := make([]nbrDist, len(n.friends[lc]))
	for i, nbr := range n.friends[lc] {
		list[i] = nbrDist{nbr: nbr, dist: idx.distance(n.vector, nbr.vector)}
	}
	sort.Slice(list, func(i, j int) bool {
		return list[i].dist < list[j].dist
	})
	n.friends[lc] = make([]*Node, mMax)
	for i := 0; i < mMax; i++ {
		n.friends[lc][i] = list[i].nbr
	}
}

// searchLayerAtLevel searches for nearest neighbors to vec at a specific graph level.
func (idx *Index) searchLayerAtLevel(vec []float32, isZero bool, ep *Node, ef int, lc int) []*distItem {
	visited := idx.acquireVisits()
	defer idx.releaseVisits(visited)
	candidates := &minHeap{}
	results := &maxHeap{}

	d := idx.nodeDistance(vec, isZero, ep)
	visited.mark(ep)
	heap.Push(candidates, &distItem{node: ep, dist: d})
	heap.Push(results, &distItem{node: ep, dist: d})

	for candidates.Len() > 0 {
		cand := heap.Pop(candidates).(*distItem)

		if results.Len() >= ef && cand.dist > results.worstDist() {
			break
		}

		for _, neighbor := range cand.node.friends[lc] {
			if !visited.mark(neighbor) {
				continue
			}

			nd := idx.nodeDistance(vec, isZero, neighbor)
			if results.Len() < ef || nd < results.worstDist() {
				heap.Push(candidates, &distItem{node: neighbor, dist: nd})
				heap.Push(results, &distItem{node: neighbor, dist: nd})
				if results.Len() > ef {
					heap.Pop(results)
				}
			}
		}
	}

	res := make([]*distItem, results.Len())
	for i := len(res) - 1; i >= 0; i-- {
		res[i] = heap.Pop(results).(*distItem)
	}
	return res
}

// Add inserts a vector into the HNSW index.
func (idx *Index) Add(id string, vector []float32, namespace string, value any) error {
	if len(vector) != idx.config.Dimension {
		return fmt.Errorf("vector dimension mismatch: expected %d, got %d", idx.config.Dimension, len(vector))
	}

	idx.mu.Lock()
	defer idx.mu.Unlock()

	// If node already exists, remove it first
	if _, exists := idx.nodes[id]; exists {
		idx.deleteLocked(id)
	}

	normed, isZero := normalize(vector)
	rawCopy := make([]float32, len(vector))
	copy(rawCopy, vector)

	nodeLevel := idx.randomLevel()
	slot := idx.slotCount
	if len(idx.freeSlots) > 0 {
		slot = idx.freeSlots[len(idx.freeSlots)-1]
		idx.freeSlots = idx.freeSlots[:len(idx.freeSlots)-1]
	} else {
		idx.slotCount++
	}

	node := &Node{
		slot:      slot,
		id:        id,
		vector:    normed,
		rawVector: rawCopy,
		namespace: namespace,
		value:     value,
		level:     nodeLevel,
		isZero:    isZero,
		friends:   make([][]*Node, nodeLevel+1),
	}
	for i := 0; i <= nodeLevel; i++ {
		mMax := idx.config.M
		if i == 0 {
			mMax = 2 * idx.config.M
		}
		node.friends[i] = make([]*Node, 0, mMax)
	}

	// First node in the graph
	if idx.entryPoint == nil {
		idx.entryPoint = node
		idx.maxLevel = nodeLevel
		idx.nodes[id] = node
		return nil
	}

	curr := idx.entryPoint
	currDist := idx.nodeDistance(node.vector, node.isZero, curr)
	maxL := idx.maxLevel

	// Greedily traverse down to min(nodeLevel, maxL)
	for lc := maxL; lc > nodeLevel; lc-- {
		changed := true
		for changed {
			changed = false
			for _, neighbor := range curr.friends[lc] {
				d := idx.nodeDistance(node.vector, node.isZero, neighbor)
				if d < currDist {
					currDist = d
					curr = neighbor
					changed = true
				}
			}
		}
	}

	// For levels from min(nodeLevel, maxL) down to 0:
	// Do beam search to find efConstruction nearest neighbors and connect
	startLevel := nodeLevel
	if maxL < startLevel {
		startLevel = maxL
	}

	for lc := startLevel; lc >= 0; lc-- {
		mMax := idx.config.M
		if lc == 0 {
			mMax = 2 * idx.config.M
		}

		res := idx.searchLayerAtLevel(node.vector, node.isZero, curr, idx.config.EfConstruction, lc)

		numToConnect := mMax
		if len(res) < numToConnect {
			numToConnect = len(res)
		}

		for i := 0; i < numToConnect; i++ {
			nbr := res[i].node
			addConnection(node, nbr, lc)
			addConnection(nbr, node, lc)
			if len(nbr.friends[lc]) > mMax {
				idx.shrinkConnections(nbr, lc, mMax)
			}
		}

		if len(res) > 0 {
			curr = res[0].node
		}
	}

	idx.nodes[id] = node

	if nodeLevel > idx.maxLevel {
		idx.entryPoint = node
		idx.maxLevel = nodeLevel
	}

	return nil
}

// Search searches the HNSW graph for the nearest neighbors.
func (idx *Index) Search(query []float32, topK int, namespace string, candidateIDs []string) ([]*SearchResult, error) {
	if len(query) != idx.config.Dimension {
		return nil, fmt.Errorf("query dimension mismatch: expected %d, got %d", idx.config.Dimension, len(query))
	}
	if topK <= 0 {
		return []*SearchResult{}, nil
	}

	idx.mu.RLock()
	defer idx.mu.RUnlock()

	if len(idx.nodes) == 0 || idx.entryPoint == nil {
		return []*SearchResult{}, nil
	}

	normQuery, queryIsZero := normalize(query)

	// If candidateIDs is provided and small, score candidates directly for exact recall
	if len(candidateIDs) > 0 && len(candidateIDs) <= idx.config.EfSearch*2 {
		return idx.searchCandidates(normQuery, queryIsZero, topK, namespace, candidateIDs)
	}

	var candidateSet map[string]struct{}
	if len(candidateIDs) > 0 {
		candidateSet = make(map[string]struct{}, len(candidateIDs))
		for _, id := range candidateIDs {
			candidateSet[id] = struct{}{}
		}
	}

	results, err := idx.searchGraph(normQuery, queryIsZero, topK, namespace, candidateSet)
	if err != nil {
		return nil, err
	}
	// Pruning and deletes can disconnect sparse or duplicate-heavy graph regions.
	// Recover result completeness when traversal exhausts before filling top-K.
	if len(results) < min(topK, len(idx.nodes)) {
		ids := make([]string, 0, len(idx.nodes))
		for id, node := range idx.nodes {
			if namespace != "" && node.namespace != namespace {
				continue
			}
			if candidateSet != nil {
				if _, ok := candidateSet[id]; !ok {
					continue
				}
			}
			ids = append(ids, id)
		}
		return idx.searchCandidates(normQuery, queryIsZero, topK, namespace, ids)
	}
	return results, nil
}

func (idx *Index) searchCandidates(normQuery []float32, queryIsZero bool, topK int, namespace string, candidateIDs []string) ([]*SearchResult, error) {
	var results []*SearchResult
	for _, id := range candidateIDs {
		node, exists := idx.nodes[id]
		if !exists {
			continue
		}
		if namespace != "" && node.namespace != namespace {
			continue
		}
		dist := idx.nodeDistance(normQuery, queryIsZero, node)
		results = append(results, &SearchResult{
			ID:        node.id,
			Vector:    node.rawVector,
			Distance:  dist,
			Namespace: node.namespace,
			Value:     node.value,
		})
	}

	sort.Slice(results, func(i, j int) bool {
		return results[i].Distance < results[j].Distance
	})

	if topK < len(results) {
		results = results[:topK]
	}
	return results, nil
}

func (idx *Index) searchGraph(normQuery []float32, queryIsZero bool, topK int, namespace string, candidateSet map[string]struct{}) ([]*SearchResult, error) {
	matches := func(n *Node) bool {
		if namespace != "" && n.namespace != namespace {
			return false
		}
		if candidateSet != nil {
			if _, ok := candidateSet[n.id]; !ok {
				return false
			}
		}
		return true
	}

	curr := idx.entryPoint
	currDist := idx.nodeDistance(normQuery, queryIsZero, curr)

	// Greedily traverse layers above layer 0 (1-nearest neighbor search)
	for lc := idx.maxLevel; lc >= 1; lc-- {
		changed := true
		for changed {
			changed = false
			for _, neighbor := range curr.friends[lc] {
				d := idx.nodeDistance(normQuery, queryIsZero, neighbor)
				if d < currDist {
					currDist = d
					curr = neighbor
					changed = true
				}
			}
		}
	}

	// At layer 0, do beam search with efSearch candidates
	ef := idx.config.EfSearch
	if topK > ef {
		ef = topK
	}

	visited := idx.acquireVisits()
	defer idx.releaseVisits(visited)
	candidates := &minHeap{}
	results := &maxHeap{}

	visited.mark(curr)
	first := visited.item(curr, currDist)
	heap.Push(candidates, first)
	if matches(curr) {
		heap.Push(results, first)
	}

	for candidates.Len() > 0 {
		cand := heap.Pop(candidates).(*distItem)

		if results.Len() >= ef && cand.dist > results.worstDist() {
			break
		}

		for _, neighbor := range cand.node.friends[0] {
			if !visited.mark(neighbor) {
				continue
			}

			d := idx.nodeDistance(normQuery, queryIsZero, neighbor)
			if results.Len() < ef || d < results.worstDist() {
				item := visited.item(neighbor, d)
				heap.Push(candidates, item)
				if matches(neighbor) {
					heap.Push(results, item)
					if results.Len() > ef {
						heap.Pop(results)
					}
				}
			}
		}
	}

	out := make([]*SearchResult, results.Len())
	for i := len(out) - 1; i >= 0; i-- {
		item := heap.Pop(results).(*distItem)
		out[i] = &SearchResult{
			ID:        item.node.id,
			Vector:    item.node.rawVector,
			Distance:  item.dist,
			Namespace: item.node.namespace,
			Value:     item.node.value,
		}
	}

	if topK < len(out) {
		out = out[:topK]
	}
	return out, nil
}

// Update updates an existing vector in the index.
func (idx *Index) Update(id string, vector []float32, namespace string, value any) error {
	return idx.Add(id, vector, namespace, value)
}

func (idx *Index) deleteLocked(id string) error {
	node, exists := idx.nodes[id]
	if !exists {
		return nil
	}

	for _, nbr := range idx.nodes {
		for lc := 0; lc <= nbr.level; lc++ {
			newFriends := make([]*Node, 0, len(nbr.friends[lc]))
			for _, f := range nbr.friends[lc] {
				if f.id != id {
					newFriends = append(newFriends, f)
				}
			}
			nbr.friends[lc] = newFriends
		}
	}

	delete(idx.nodes, id)
	idx.freeSlots = append(idx.freeSlots, node.slot)

	if idx.entryPoint != nil && idx.entryPoint.id == id {
		idx.entryPoint = nil
		idx.maxLevel = -1
		for _, n := range idx.nodes {
			if idx.entryPoint == nil || n.level > idx.maxLevel {
				idx.entryPoint = n
				idx.maxLevel = n.level
			}
		}
	}

	return nil
}

// Delete removes a vector by id from the index.
func (idx *Index) Delete(id string) error {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	return idx.deleteLocked(id)
}

// Stats returns the vector count and namespace distribution.
func (idx *Index) Stats() (int, map[string]int) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	nsCounts := make(map[string]int)
	for _, node := range idx.nodes {
		nsCounts[node.namespace]++
	}
	return len(idx.nodes), nsCounts
}
