package cluster

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"github.com/cespare/xxhash/v2"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	pb "rohitlohar45/vectordb/api/gen/vectordb/v1"
	"rohitlohar45/vectordb/pkg"
)

type ShardConfig struct {
	ID       string   `yaml:"id"`
	Replicas []string `yaml:"replicas"`
}
type CoordinatorConfig struct {
	Shards    []ShardConfig `yaml:"shards"`
	Token     string        `yaml:"-"`
	TLSCA     string        `yaml:"tls_ca"`
	TLSCert   string        `yaml:"tls_cert"`
	TLSKey    string        `yaml:"tls_key"`
	Dimension int           `yaml:"dimension"`
}
type shardClient struct {
	id      string
	clients []pb.VectorServiceClient
	leader  atomic.Uint32
}
type ringPoint struct {
	hash  uint64
	shard int
}
type Coordinator struct {
	shards    []*shardClient
	ring      []ringPoint
	conns     []*grpc.ClientConn
	token     string
	dimension int
	statsMu   sync.RWMutex
	stats     *vectordb.IndexStats
}

func hash(value string) uint64 { return xxhash.Sum64String(value) }
func NewCoordinator(cfg CoordinatorConfig) (*Coordinator, error) {
	if len(cfg.Shards) == 0 || cfg.Dimension <= 0 {
		return nil, fmt.Errorf("coordinator needs shards and a dimension")
	}
	if cfg.TLSCA == "" && (cfg.TLSCert != "" || cfg.TLSKey != "") {
		return nil, fmt.Errorf("cluster client certificate requires a CA")
	}
	var creds credentials.TransportCredentials = insecure.NewCredentials()
	if cfg.TLSCA != "" {
		data, err := os.ReadFile(cfg.TLSCA)
		if err != nil {
			return nil, err
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(data) {
			return nil, fmt.Errorf("invalid cluster CA")
		}
		tlsConfig := &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}
		if cfg.TLSCert != "" || cfg.TLSKey != "" {
			cert, err := tls.LoadX509KeyPair(cfg.TLSCert, cfg.TLSKey)
			if err != nil {
				return nil, err
			}
			tlsConfig.Certificates = []tls.Certificate{cert}
		}
		creds = credentials.NewTLS(tlsConfig)
	}
	c := &Coordinator{token: cfg.Token, dimension: cfg.Dimension, stats: &vectordb.IndexStats{NamespaceCount: map[string]int{}, DimensionSize: cfg.Dimension, IndexType: "distributed"}}
	seen := map[string]bool{}
	for i, shard := range cfg.Shards {
		if shard.ID == "" || seen[shard.ID] || len(shard.Replicas) == 0 {
			_ = c.Close()
			return nil, fmt.Errorf("invalid or duplicate shard")
		}
		seen[shard.ID] = true
		client := &shardClient{id: shard.ID}
		for _, target := range shard.Replicas {
			conn, err := grpc.NewClient(target, grpc.WithStatsHandler(otelgrpc.NewClientHandler()), grpc.WithTransportCredentials(creds), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(8<<20)))
			if err != nil {
				_ = c.Close()
				return nil, err
			}
			c.conns = append(c.conns, conn)
			client.clients = append(client.clients, pb.NewVectorServiceClient(conn))
		}
		c.shards = append(c.shards, client)
		for v := 0; v < 128; v++ {
			c.ring = append(c.ring, ringPoint{hash: hash(fmt.Sprintf("%s/%d", shard.ID, v)), shard: i})
		}
	}
	sort.Slice(c.ring, func(i, j int) bool { return c.ring[i].hash < c.ring[j].hash })
	return c, nil
}
func (c *Coordinator) route(namespace, id string) int {
	h := hash(namespace + "\x00" + id)
	i := sort.Search(len(c.ring), func(i int) bool { return c.ring[i].hash >= h })
	if i == len(c.ring) {
		i = 0
	}
	return c.ring[i].shard
}
func (c *Coordinator) call(ctx context.Context, shard *shardClient, fn func(context.Context, pb.VectorServiceClient) error) error {
	start := int(shard.leader.Load()) % len(shard.clients)
	var last error
	for i := 0; i < len(shard.clients); i++ {
		index := (start + i) % len(shard.clients)
		attempt, cancel := context.WithTimeout(ctx, 2*time.Second)
		if c.token != "" {
			attempt = metadata.NewOutgoingContext(attempt, metadata.Pairs("authorization", "Bearer "+c.token))
		}
		err := fn(attempt, shard.clients[index])
		cancel()
		if err == nil {
			shard.leader.Store(uint32(index))
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		switch status.Code(err) {
		case codes.InvalidArgument:
			return fmt.Errorf("%w: %s", vectordb.ErrInvalidArgument, status.Convert(err).Message())
		case codes.NotFound:
			return vectordb.ErrNotFound
		case codes.ResourceExhausted:
			return vectordb.ErrResourceExhausted
		case codes.Unavailable, codes.DeadlineExceeded:
			last = err
		default:
			return fmt.Errorf("%w: shard %s: %v", vectordb.ErrUnavailable, shard.id, err)
		}
	}
	return fmt.Errorf("%w: shard %s has no available leader: %v", vectordb.ErrUnavailable, shard.id, last)
}
func protoVector(v *vectordb.Vector) *pb.Vector {
	m, _ := structpb.NewStruct(v.Metadata)
	var timestamp *timestamppb.Timestamp
	if !v.Timestamp.IsZero() {
		timestamp = timestamppb.New(v.Timestamp)
	}
	return &pb.Vector{Id: v.ID, Namespace: v.Namespace, Data: v.Data, Metadata: m, Timestamp: timestamp}
}
func (c *Coordinator) Insert(ctx context.Context, v *vectordb.Vector) error {
	return c.BatchInsert(ctx, []*vectordb.Vector{v})
}
func (c *Coordinator) Update(ctx context.Context, v *vectordb.Vector) error { return c.Insert(ctx, v) }
func (c *Coordinator) BatchInsert(ctx context.Context, vectors []*vectordb.Vector) error {
	if len(vectors) == 0 || len(vectors) > 1000 {
		return vectordb.ErrInvalidArgument
	}
	groups := map[int][]*pb.Vector{}
	for _, v := range vectors {
		if err := vectordb.ValidateVector(v, c.dimension); err != nil {
			return err
		}
		if _, err := structpb.NewStruct(v.Metadata); err != nil {
			return vectordb.ErrInvalidArgument
		}
		i := c.route(v.Namespace, v.ID)
		groups[i] = append(groups[i], protoVector(v))
	}
	return c.fanout(ctx, func(ctx context.Context, i int, shard *shardClient) error {
		if len(groups[i]) == 0 {
			return nil
		}
		return c.call(ctx, shard, func(ctx context.Context, client pb.VectorServiceClient) error {
			_, err := client.BatchInsert(ctx, &pb.BatchInsertRequest{Vectors: groups[i]})
			return err
		})
	})
}
func (c *Coordinator) BatchDelete(ctx context.Context, ids []string, ns string) error {
	if err := vectordb.ValidateDelete(ids, ns); err != nil {
		return err
	}
	groups := map[int][]string{}
	for _, id := range ids {
		i := c.route(ns, id)
		groups[i] = append(groups[i], id)
	}
	return c.fanout(ctx, func(ctx context.Context, i int, shard *shardClient) error {
		if len(groups[i]) == 0 {
			return nil
		}
		return c.call(ctx, shard, func(ctx context.Context, client pb.VectorServiceClient) error {
			_, err := client.BatchDelete(ctx, &pb.BatchDeleteRequest{Ids: groups[i], Namespace: ns})
			return err
		})
	})
}
func (c *Coordinator) Delete(ctx context.Context, id, ns string) error {
	return c.BatchDelete(ctx, []string{id}, ns)
}
func (c *Coordinator) fanout(ctx context.Context, fn func(context.Context, int, *shardClient) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan error, len(c.shards))
	for i, shard := range c.shards {
		go func() { results <- fn(ctx, i, shard) }()
	}
	var result error
	for range c.shards {
		if err := <-results; err != nil {
			result = errors.Join(result, err)
			cancel()
		}
	}
	return result
}
func (c *Coordinator) Search(ctx context.Context, q *vectordb.SearchQuery) ([]*vectordb.SearchResult, error) {
	if q == nil || q.TopK < 1 || q.TopK > 1000 {
		return nil, vectordb.ErrInvalidArgument
	}
	if err := vectordb.ValidateVector(&vectordb.Vector{ID: "query", Data: q.Vector}, c.dimension); err != nil {
		return nil, err
	}
	filter, err := structpb.NewStruct(q.MetadataFilter)
	if err != nil {
		return nil, vectordb.ErrInvalidArgument
	}
	parts := make([][]*pb.SearchResult, len(c.shards))
	err = c.fanout(ctx, func(ctx context.Context, i int, shard *shardClient) error {
		return c.call(ctx, shard, func(ctx context.Context, client pb.VectorServiceClient) error {
			res, err := client.Search(ctx, &pb.SearchRequest{Vector: q.Vector, TopK: int32(q.TopK), Namespace: q.Namespace, MetadataFilter: filter, OmitVectorData: q.OmitVectorData})
			if err == nil {
				parts[i] = res.Results
			}
			return err
		})
	})
	if err != nil {
		return nil, err
	}
	var results []*vectordb.SearchResult
	for _, part := range parts {
		for _, r := range part {
			v := r.Vector
			results = append(results, &vectordb.SearchResult{Distance: r.Distance, Vector: &vectordb.Vector{ID: v.Id, Data: v.Data, Namespace: v.Namespace, Metadata: v.Metadata.AsMap(), Timestamp: v.Timestamp.AsTime()}})
		}
	}
	sort.Slice(results, func(i, j int) bool {
		if results[i].Distance == results[j].Distance {
			a, b := results[i].Vector, results[j].Vector
			if a.Namespace == b.Namespace {
				return a.ID < b.ID
			}
			return a.Namespace < b.Namespace
		}
		return results[i].Distance < results[j].Distance
	})
	if len(results) > q.TopK {
		results = results[:q.TopK]
	}
	return results, nil
}
func (c *Coordinator) Health(ctx context.Context) error {
	parts := make([]*pb.GetStatsResponse, len(c.shards))
	if err := c.fanout(ctx, func(ctx context.Context, i int, shard *shardClient) error {
		return c.call(ctx, shard, func(ctx context.Context, client pb.VectorServiceClient) error {
			res, err := client.GetStats(ctx, &pb.GetStatsRequest{})
			if err == nil {
				parts[i] = res
			}
			return err
		})
	}); err != nil {
		return err
	}
	stats := &vectordb.IndexStats{NamespaceCount: map[string]int{}, DimensionSize: c.dimension, IndexType: "distributed"}
	for _, p := range parts {
		if int(p.DimensionSize) != c.dimension {
			return fmt.Errorf("%w: shard dimension mismatch", vectordb.ErrUnavailable)
		}
		stats.VectorCount += int(p.VectorCount)
		for ns, n := range p.NamespaceCount {
			stats.NamespaceCount[ns] += int(n)
		}
	}
	c.statsMu.Lock()
	c.stats = stats
	c.statsMu.Unlock()
	return nil
}
func (c *Coordinator) GetStats() *vectordb.IndexStats {
	c.statsMu.RLock()
	defer c.statsMu.RUnlock()
	copy := *c.stats
	copy.NamespaceCount = map[string]int{}
	for ns, n := range c.stats.NamespaceCount {
		copy.NamespaceCount[ns] = n
	}
	return &copy
}
func (c *Coordinator) Close() error {
	var err error
	for _, conn := range c.conns {
		err = errors.Join(err, conn.Close())
	}
	return err
}
