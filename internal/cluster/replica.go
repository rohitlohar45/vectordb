package cluster

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"
	raftbolt "github.com/hashicorp/raft-boltdb/v2"
	"rohitlohar45/vectordb/pkg"
)

type Peer struct {
	ID      string `yaml:"id"`
	Address string `yaml:"address"`
}
type ReplicaConfig struct {
	ID        string `yaml:"id"`
	Address   string `yaml:"address"`
	Advertise string `yaml:"advertise"`
	Peers     []Peer `yaml:"peers"`
	Bootstrap bool   `yaml:"bootstrap"`
	TLSCert   string `yaml:"tls_cert"`
	TLSKey    string `yaml:"tls_key"`
	TLSCA     string `yaml:"tls_ca"`
}

type readRequest struct{ done chan error }
type Replica struct {
	applied      atomic.Uint64
	readFloor    atomic.Uint64
	readMu       sync.RWMutex
	readClosed   bool
	reads        chan *readRequest
	readsStopped chan struct{}
	db           *vectordb.VectorDB
	raft         *raft.Raft
	transport    *raft.NetworkTransport
	store        *raftbolt.BoltStore
	failureMu    sync.RWMutex
	failure      error
}
type command struct {
	Operation string             `json:"operation"`
	Vectors   []*vectordb.Vector `json:"vectors,omitempty"`
	IDs       []string           `json:"ids,omitempty"`
	Namespace string             `json:"namespace,omitempty"`
}

func NewReplica(config ReplicaConfig, dbConfig vectordb.Config) (*Replica, error) {
	if config.ID == "" || config.Address == "" || len(config.Peers) == 0 {
		return nil, fmt.Errorf("replica ID, address and peer list are required")
	}
	seen := map[string]bool{}
	self := false
	servers := make([]raft.Server, 0, len(config.Peers))
	for _, p := range config.Peers {
		if p.ID == "" || p.Address == "" || seen[p.ID] {
			return nil, fmt.Errorf("invalid replica peers")
		}
		seen[p.ID] = true
		if p.ID == config.ID {
			self = true
		}
		servers = append(servers, raft.Server{ID: raft.ServerID(p.ID), Address: raft.ServerAddress(p.Address), Suffrage: raft.Voter})
	}
	if !self {
		return nil, fmt.Errorf("replica is absent from peer list")
	}
	d, err := vectordb.NewVectorDB(&dbConfig)
	if err != nil {
		return nil, err
	}
	dir := filepath.Join(dbConfig.DataDir, "raft")
	if err := os.MkdirAll(dir, 0700); err != nil {
		_ = d.Close()
		return nil, err
	}
	store, err := raftbolt.NewBoltStore(filepath.Join(dir, "raft.db"))
	if err != nil {
		_ = d.Close()
		return nil, err
	}
	var listener net.Listener
	var tlsConfig *tls.Config
	if config.TLSCert != "" || config.TLSKey != "" || config.TLSCA != "" {
		cert, err := tls.LoadX509KeyPair(config.TLSCert, config.TLSKey)
		if err != nil {
			_ = store.Close()
			_ = d.Close()
			return nil, err
		}
		data, err := os.ReadFile(config.TLSCA)
		if err != nil {
			_ = store.Close()
			_ = d.Close()
			return nil, err
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(data) {
			_ = store.Close()
			_ = d.Close()
			return nil, fmt.Errorf("invalid raft CA")
		}
		tlsConfig = &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: roots, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13}
		listener, err = tls.Listen("tcp", config.Address, tlsConfig)
	} else {
		listener, err = net.Listen("tcp", config.Address)
	}
	if err != nil {
		_ = store.Close()
		_ = d.Close()
		return nil, err
	}
	advertised := config.Advertise
	if advertised == "" {
		advertised = listener.Addr().String()
	}
	address, err := net.ResolveTCPAddr("tcp", advertised)
	if err != nil {
		_ = listener.Close()
		_ = store.Close()
		_ = d.Close()
		return nil, err
	}
	stream := &streamLayer{Listener: listener, tlsConfig: tlsConfig, advertise: address}
	transport := raft.NewNetworkTransport(stream, 8, 5*time.Second, io.Discard)
	snapshots, err := raft.NewFileSnapshotStore(dir, 2, io.Discard)
	if err != nil {
		_ = transport.Close()
		_ = store.Close()
		_ = d.Close()
		return nil, err
	}
	cfg := raft.DefaultConfig()
	cfg.LocalID = raft.ServerID(config.ID)
	cfg.LogOutput = io.Discard
	cfg.SnapshotThreshold = 4096
	cfg.SnapshotInterval = 30 * time.Second
	replica := &Replica{db: d, transport: transport, store: store}
	existing, err := raft.HasExistingState(store, store, snapshots)
	if err != nil {
		_ = transport.Close()
		_ = store.Close()
		_ = d.Close()
		return nil, err
	}
	replica.raft, err = raft.NewRaft(cfg, replica, store, store, snapshots, transport)
	if err != nil {
		_ = replica.Close()
		return nil, err
	}
	if err == nil && config.Bootstrap && !existing {
		err = replica.raft.BootstrapCluster(raft.Configuration{Servers: servers}).Error()
	}
	if err != nil {
		_ = replica.Close()
		return nil, err
	}
	replica.reads = make(chan *readRequest, 1024)
	replica.readsStopped = make(chan struct{})
	go replica.readLoop()
	return replica, nil
}

type streamLayer struct {
	net.Listener
	tlsConfig *tls.Config
	advertise net.Addr
}

func (s *streamLayer) Addr() net.Addr { return s.advertise }
func (s *streamLayer) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	if s.tlsConfig == nil {
		return net.DialTimeout("tcp", string(address), timeout)
	}
	cfg := s.tlsConfig.Clone()
	host, _, err := net.SplitHostPort(string(address))
	if err != nil {
		return nil, err
	}
	cfg.ServerName = host
	return tls.DialWithDialer(&net.Dialer{Timeout: timeout}, "tcp", string(address), cfg)
}
func (r *Replica) setFailure(err error) { r.failureMu.Lock(); r.failure = err; r.failureMu.Unlock() }
func (r *Replica) Apply(log *raft.Log) interface{} {
	r.failureMu.RLock()
	failure := r.failure
	r.failureMu.RUnlock()
	if failure != nil {
		return failure
	}
	var cmd command
	if err := json.Unmarshal(log.Data, &cmd); err != nil {
		r.setFailure(err)
		return err
	}
	var err error
	switch cmd.Operation {
	case "put":
		err = r.db.BatchInsert(context.Background(), cmd.Vectors)
	case "delete":
		err = r.db.BatchDelete(context.Background(), cmd.IDs, cmd.Namespace)
	default:
		err = fmt.Errorf("unknown replicated operation")
	}
	if err != nil {
		r.setFailure(err)
	} else {
		r.applied.Store(log.Index)
	}
	return err
}
func (r *Replica) commit(ctx context.Context, cmd command) error {
	if err := r.Health(ctx); err != nil {
		return err
	}
	data, err := json.Marshal(cmd)
	if err != nil {
		return fmt.Errorf("%w: %v", vectordb.ErrInvalidArgument, err)
	}
	timeout := 5 * time.Second
	if deadline, ok := ctx.Deadline(); ok {
		timeout = time.Until(deadline)
		if timeout <= 0 {
			return ctx.Err()
		}
	}
	future := r.raft.Apply(data, timeout)
	done := make(chan error, 1)
	go func() {
		if err := future.Error(); err != nil {
			done <- fmt.Errorf("%w: %v", vectordb.ErrUnavailable, err)
			return
		}
		if err, ok := future.Response().(error); ok {
			done <- err
			return
		}
		done <- nil
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (r *Replica) Health(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r.failureMu.RLock()
	err := r.failure
	r.failureMu.RUnlock()
	if err != nil {
		return fmt.Errorf("%w: replica apply failure", vectordb.ErrUnavailable)
	}
	if r.raft == nil || r.raft.State() != raft.Leader {
		return fmt.Errorf("%w: not the shard leader", vectordb.ErrUnavailable)
	}
	return r.db.Health(ctx)
}
func (r *Replica) Insert(ctx context.Context, v *vectordb.Vector) error {
	return r.BatchInsert(ctx, []*vectordb.Vector{v})
}
func (r *Replica) Update(ctx context.Context, v *vectordb.Vector) error { return r.Insert(ctx, v) }
func (r *Replica) BatchInsert(ctx context.Context, vectors []*vectordb.Vector) error {
	if len(vectors) == 0 || len(vectors) > 1000 {
		return vectordb.ErrInvalidArgument
	}
	// Validate before consensus so malformed client input cannot poison the FSM.
	data, err := json.Marshal(vectors)
	if err != nil {
		return vectordb.ErrInvalidArgument
	}
	var copy []*vectordb.Vector
	if err := json.Unmarshal(data, &copy); err != nil {
		return err
	}
	dimension := r.db.GetStats().DimensionSize
	for _, v := range copy {
		if err := vectordb.ValidateVector(v, dimension); err != nil {
			return err
		}
		if v.Timestamp.IsZero() {
			v.Timestamp = time.Now().UTC()
		}
	}
	return r.commit(ctx, command{Operation: "put", Vectors: copy})
}
func (r *Replica) BatchDelete(ctx context.Context, ids []string, namespace string) error {
	if err := vectordb.ValidateDelete(ids, namespace); err != nil {
		return err
	}
	return r.commit(ctx, command{Operation: "delete", IDs: ids, Namespace: namespace})
}
func (r *Replica) Delete(ctx context.Context, id, ns string) error {
	return r.BatchDelete(ctx, []string{id}, ns)
}
func (r *Replica) Search(ctx context.Context, q *vectordb.SearchQuery) ([]*vectordb.SearchResult, error) {
	if err := r.Health(ctx); err != nil {
		return nil, err
	}
	r.readMu.RLock()
	defer r.readMu.RUnlock()
	if r.readClosed {
		return nil, vectordb.ErrUnavailable
	}
	req := &readRequest{done: make(chan error, 1)}
	select {
	case r.reads <- req:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case err := <-req.done:
		if err != nil {
			return nil, fmt.Errorf("%w: %v", vectordb.ErrUnavailable, err)
		}
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	return r.db.Search(ctx, q)
}
func (r *Replica) GetStats() *vectordb.IndexStats { return r.db.GetStats() }
func (r *Replica) WALSize() int64                 { return r.db.WALSize() }
func (r *Replica) Close() error {
	r.readMu.Lock()
	defer r.readMu.Unlock()
	if r.readClosed {
		return nil
	}
	r.readClosed = true
	if r.reads != nil {
		close(r.reads)
		<-r.readsStopped
	}
	var err error
	if r.raft != nil {
		err = r.raft.Shutdown().Error()
	}
	if r.transport != nil {
		err = errors.Join(err, r.transport.Close())
	}
	if r.store != nil {
		err = errors.Join(err, r.store.Close())
	}
	return errors.Join(err, r.db.Close())
}
func (r *Replica) Snapshot() (raft.FSMSnapshot, error) {
	vectors, err := r.db.Export(context.Background())
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(vectors)
	return &snapshot{data: data}, err
}
func (r *Replica) Restore(reader io.ReadCloser) error {
	defer reader.Close()
	var vectors []*vectordb.Vector
	if err := json.NewDecoder(reader).Decode(&vectors); err != nil {
		return err
	}
	err := r.db.Restore(context.Background(), vectors)
	r.applied.Store(0)
	r.readFloor.Store(0)
	if err != nil {
		r.setFailure(err)
	}
	return err
}

type snapshot struct{ data []byte }

func (s *snapshot) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write(s.data); err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}
func (s *snapshot) Release() {}

// Checkpoint persists a consensus snapshot for recovery and log compaction.
func (r *Replica) Checkpoint() error { return r.raft.Snapshot().Error() }
func (r *Replica) ReplicationStats() (float64, float64, float64) {
	leader := float64(0)
	if r.raft.State() == raft.Leader {
		leader = 1
	}
	return leader, float64(r.raft.CommitIndex()), float64(max(r.applied.Load(), r.readFloor.Load()))
}

// Each group contains only requests received before its quorum confirmation.
func (r *Replica) readLoop() {
	defer close(r.readsStopped)
	var confirmedTerm uint64
	for first := range r.reads {
		group := []*readRequest{first}
		timer := time.NewTimer(250 * time.Microsecond)
	collect:
		for len(group) < 256 {
			select {
			case req, ok := <-r.reads:
				if !ok {
					break collect
				}
				group = append(group, req)
			case <-timer.C:
				break collect
			}
		}
		timer.Stop()
		err := r.confirmRead(&confirmedTerm)
		for _, req := range group {
			req.done <- err
		}
	}
}

func (r *Replica) barrierFloor(term uint64) error {
	index := r.raft.CommitIndex()
	if err := r.raft.Barrier(5 * time.Second).Error(); err != nil {
		return err
	}
	if r.raft.State() != raft.Leader || r.raft.CurrentTerm() != term {
		return raft.ErrNotLeader
	}
	r.readFloor.Store(index)
	return nil
}

// Establish a committed entry in the current term once, then use fresh quorum
// heartbeats and the real FSM watermark for subsequent linearizable reads.
func (r *Replica) confirmRead(confirmedTerm *uint64) error {
	term := r.raft.CurrentTerm()
	if *confirmedTerm != term {
		if err := r.barrierFloor(term); err != nil {
			return err
		}
		*confirmedTerm = term
		return nil
	}
	// The fence covers commands already committed when this read group starts.
	// Writes committed during quorum confirmation overlap these reads.
	target := r.raft.CommitIndex()
	if err := r.raft.VerifyLeader().Error(); err != nil {
		return err
	}
	if r.raft.State() != raft.Leader || r.raft.CurrentTerm() != term {
		return raft.ErrNotLeader
	}
	floor := r.readFloor.Load()
	if target <= floor {
		return nil
	}
	needed := target
	// No-ops, configuration entries, and barriers do not change vector state.
	// Scan only the suffix not already confirmed applied by a previous read.
	if r.applied.Load() < target {
		needed = floor
		for index := target; index > floor; index-- {
			var log raft.Log
			if err := r.store.GetLog(index, &log); err != nil {
				// Snapshot compaction may remove that suffix during the lookup.
				return r.barrierFloor(term)
			}
			if log.Type == raft.LogCommand {
				needed = index
				break
			}
		}
	}
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(100 * time.Microsecond)
	defer tick.Stop()
	for r.applied.Load() < needed && needed > floor {
		if err := r.Health(context.Background()); err != nil {
			return err
		}
		if r.raft.CurrentTerm() != term {
			return raft.ErrNotLeader
		}
		select {
		case <-tick.C:
		case <-deadline.C:
			return context.DeadlineExceeded
		}
	}
	r.readFloor.Store(target)
	return nil
}
