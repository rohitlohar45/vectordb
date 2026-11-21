package cluster_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"rohitlohar45/vectordb/internal/cluster"
	"rohitlohar45/vectordb/internal/server"
	"rohitlohar45/vectordb/internal/testutil"
	"rohitlohar45/vectordb/pkg"
)

func freeAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	a := l.Addr().String()
	_ = l.Close()
	return a
}
func leader(t *testing.T, nodes []*cluster.Replica) *cluster.Replica {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		for _, n := range nodes {
			if n != nil && n.Health(context.Background()) == nil {
				return n
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("no elected leader")
	return nil
}
func TestQuorumFailoverAndSnapshotRestore(t *testing.T) {
	cert, key, ca := testutil.Certificates(t)
	peers := make([]cluster.Peer, 3)
	for i := range peers {
		peers[i] = cluster.Peer{ID: fmt.Sprint(i), Address: freeAddress(t)}
	}
	configs := make([]vectordb.Config, 3)
	nodes := make([]*cluster.Replica, 3)
	for i := range nodes {
		configs[i] = vectordb.Config{DataDir: t.TempDir(), DimensionSize: 2, IndexType: "brute", WALEnabled: true, Shards: 2}
		n, err := cluster.NewReplica(cluster.ReplicaConfig{ID: peers[i].ID, Address: peers[i].Address, Peers: peers, Bootstrap: i == 0, TLSCert: cert, TLSKey: key, TLSCA: ca}, configs[i])
		if err != nil {
			t.Fatal(err)
		}
		nodes[i] = n
	}
	defer func() {
		for _, n := range nodes {
			if n != nil {
				_ = n.Close()
			}
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	first := leader(t, nodes)
	if err := first.Insert(ctx, &vectordb.Vector{ID: "one", Namespace: "a", Data: []float32{1, 0}}); err != nil {
		t.Fatal(err)
	}
	if err := first.Insert(ctx, &vectordb.Vector{ID: "bad", Data: []float32{1}}); !errors.Is(err, vectordb.ErrDimensionMismatch) {
		t.Fatal("invalid command entered consensus", err)
	}
	if err := first.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	for version := 0; version < 10; version++ {
		if err := first.Update(ctx, &vectordb.Vector{ID: "one", Namespace: "a", Data: []float32{1, 0}, Metadata: map[string]interface{}{"version": version}}); err != nil {
			t.Fatal(err)
		}
		result, err := first.Search(ctx, &vectordb.SearchQuery{Vector: []float32{1, 0}, TopK: 1, Namespace: "a"})
		if err != nil || len(result) != 1 || result[0].Vector.Metadata["version"] != float64(version) {
			t.Fatalf("read missed completed write %d: %v %v", version, result, err)
		}
	}
	_, before, _ := first.ReplicationStats()
	for i := 0; i < 10; i++ {
		if _, err := first.Search(ctx, &vectordb.SearchQuery{Vector: []float32{1, 0}, TopK: 1, Namespace: "a"}); err != nil {
			t.Fatal(err)
		}
	}
	_, after, _ := first.ReplicationStats()
	if after != before {
		t.Fatal("steady-state reads appended Raft log entries", before, after)
	}
	firstIndex := 0
	for i, n := range nodes {
		if n == first {
			firstIndex = i
			_ = n.Close()
			nodes[i] = nil
			break
		}
	}
	next := leader(t, nodes)
	results, err := next.Search(ctx, &vectordb.SearchQuery{Vector: []float32{1, 0}, TopK: 10, Namespace: "a"})
	if err != nil || len(results) != 1 {
		t.Fatalf("committed data lost on failover: %v %v", results, err)
	}
	if err := next.Insert(ctx, &vectordb.Vector{ID: "two", Namespace: "a", Data: []float32{0, 1}}); err != nil {
		t.Fatal(err)
	}
	// Erase the stopped node's materialized index; recover it from its Raft snapshot.
	if err := os.RemoveAll(filepath.Join(configs[firstIndex].DataDir, "badger")); err != nil {
		t.Fatal(err)
	}
	n, err := cluster.NewReplica(cluster.ReplicaConfig{ID: peers[firstIndex].ID, Address: peers[firstIndex].Address, Peers: peers, TLSCert: cert, TLSKey: key, TLSCA: ca}, configs[firstIndex])
	if err != nil {
		t.Fatal(err)
	}
	nodes[firstIndex] = n
	if n.GetStats().VectorCount < 1 {
		t.Fatal("snapshot did not restore erased materialized storage")
	}
	// Remove both followers: an isolated leader must neither accept writes nor serve a successful read.
	for i, n := range nodes {
		if n != next {
			_ = n.Close()
			nodes[i] = nil
		}
	}
	short, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	if _, err := next.Search(short, &vectordb.SearchQuery{Vector: []float32{1, 0}, TopK: 10}); err == nil {
		t.Fatal("isolated leader served a strong read")
	}
}

func TestCoordinatorRoutesAndMergesWithoutPartialResults(t *testing.T) {
	var servers []*httptest.Server
	var shards []cluster.ShardConfig
	for i := 0; i < 2; i++ {
		d, err := vectordb.NewVectorDB(&vectordb.Config{DataDir: t.TempDir(), DimensionSize: 2, IndexType: "brute", Shards: 2})
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		cfg := server.DefaultServerConfig()
		cfg.APIToken = "internal"
		srv := server.NewHTTPServer(cfg, d, slog.New(slog.NewTextHandler(io.Discard, nil)))
		ts := httptest.NewServer(srv.Handler())
		defer ts.Close()
		servers = append(servers, ts)
		shards = append(shards, cluster.ShardConfig{ID: fmt.Sprint(i), Replicas: []string{strings.TrimPrefix(ts.URL, "http://")}})
	}
	c, err := cluster.NewCoordinator(cluster.CoordinatorConfig{Dimension: 2, Token: "internal", Shards: shards})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var vectors []*vectordb.Vector
	for i := 0; i < 30; i++ {
		vectors = append(vectors, &vectordb.Vector{ID: fmt.Sprint(i), Namespace: "a", Data: []float32{float32(i + 1), 1}})
	}
	if err := c.BatchInsert(ctx, vectors); err != nil {
		t.Fatal(err)
	}
	results, err := c.Search(ctx, &vectordb.SearchQuery{Vector: []float32{30, 1}, TopK: 5, Namespace: "a"})
	if err != nil || len(results) != 5 || results[0].Vector.ID != "29" {
		t.Fatalf("wrong global merge: %v %v", results, err)
	}
	compact, err := c.Search(ctx, &vectordb.SearchQuery{Vector: []float32{30, 1}, TopK: 5, Namespace: "a", OmitVectorData: true})
	if err != nil || len(compact) != 5 || len(compact[0].Vector.Data) != 0 || compact[0].Vector.ID != "29" {
		t.Fatalf("coordinator projection: %v %v", compact, err)
	}
	if err := c.Health(ctx); err != nil {
		t.Fatal(err)
	}
	if c.GetStats().VectorCount != 30 {
		t.Fatal("shard count mismatch")
	}
	if err := c.Delete(ctx, "29", "a"); err != nil {
		t.Fatal(err)
	}
	servers[0].Close()
	if results, err := c.Search(ctx, &vectordb.SearchQuery{Vector: []float32{1, 0}, TopK: 5}); err == nil || results != nil {
		t.Fatal("partial shard results returned as success")
	}
}
