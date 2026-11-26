# VectorDB

A Go vector database with HNSW or exact cosine search, metadata filters,
HTTP/REST and gRPC on one port, and an optional replicated cluster.
Indexes live in memory and rebuild from persistent storage at startup.

## Run

Use Go 1.26.10 or newer.

```sh
make build
./bin/vectordb-server --dimension 3 --data-dir ./data
curl -X POST localhost:8080/api/v1/vectors \
  -d '{"id":"one","namespace":"docs","data":[1,0,0]}'
curl -X POST localhost:8080/api/v1/vectors/search \
  -d '{"vector":[1,0,0],"top_k":5,"namespace":"docs"}'
```

The default address is `127.0.0.1:8080`. Public listeners require authentication.
Set `VECTORDB_API_TOKEN` for an admin bearer token. Use TLS or a trusted TLS proxy
for remote access. `/healthz` and `/readyz` are public probes; `/metrics` requires
an admin token. WAL is enabled by default.

## Local cluster

```sh
export VECTORDB_API_TOKEN="$(openssl rand -hex 32)"
export VECTORDB_CLUSTER_TOKEN="$(openssl rand -hex 32)"
make cluster-up
make loadtest ARGS="-rps 1000 -duration 30s -vectors 10000"
make chaos
make cluster-down
```

This runs three static shards, each with three Raft voters, behind a coordinator
at `127.0.0.1:8080`. Allow at least 6 GB RAM for the containers. Writes require a
majority; searches verify leadership and quorum before reading. Losing a shard
fails the whole search. Cross-shard batches can partially commit on a failure;
retry using the same namespace and IDs. Streaming commits chunks of 128 vectors.

Static shard membership must remain unchanged for existing data. Adding or
removing shards requires an offline data migration. Do not copy a replica's
Raft directory to a different node identity. `down` preserves data volumes;
`down -v` removes them. This deployment is for a trusted local Docker network.
For remote nodes configure API TLS/mTLS and replica transport TLS.

Optional monitoring (Prometheus and Grafana):

```sh
export GRAFANA_ADMIN_PASSWORD="$(openssl rand -hex 24)"
docker compose -f deploy/docker/compose.yml -f deploy/docker/monitoring.yml up -d
```

## API and configuration

Send `Authorization: Bearer <token>` on authenticated requests.

| Method | Path | Purpose |
| --- | --- | --- |
| POST | `/api/v1/vectors` | Insert or replace |
| PUT | `/api/v1/vectors/{id}` | Insert or replace using the URL ID |
| POST | `/api/v1/vectors/batch` | Insert `{"vectors":[...]}` |
| POST | `/api/v1/vectors/batch-delete` | Delete `{"ids":[...],"namespace":"docs"}` |
| POST | `/api/v1/vectors/search` | Search; lower distance is closer |
| DELETE | `/api/v1/vectors/{id}?namespace=docs` | Delete in one namespace |
| GET | `/api/v1/stats` | Index statistics |

IDs are unique per namespace. An empty search namespace searches all namespaces;
an empty delete namespace targets that namespace only. Scoped keys must specify
an allowed namespace. Filters support equality, `$eq`, `$ne`, `$gt`, `$gte`,
`$lt`, `$lte`, `$exists` and `$nexists`. Set `omit_vector_data: true` to return
IDs, distances and metadata without copying embeddings. The default includes
embeddings. HTTP bodies are limited to 1 MiB, batches
to 1000 vectors, and `top_k` to 1000 (default 10). HNSW results are approximate.

Use `--config file.yaml`; examples are in `deploy/docker/config`. YAML supports
HNSW tuning, local shards, write grouping, Badger cache sizes, API keys with
namespace/read-only scopes and token-bucket limits, replica peers, and TLS.
Environment settings override matching YAML settings; CLI flags override those.
`VECTORDB_DATA_DIR`, `VECTORDB_DIMENSION`, `VECTORDB_INDEX_TYPE`, `VECTORDB_WAL`,
`VECTORDB_HTTP_ADDR`, `VECTORDB_TLS_CERT`, `VECTORDB_TLS_KEY`, `VECTORDB_TLS_CA`
and `VECTORDB_MODE` configure the process. Keep secrets out of version control.
JWT mode uses `VECTORDB_JWT_SECRET` (32+ bytes), `VECTORDB_JWT_ISSUER`, and
`VECTORDB_JWT_AUDIENCE`; tokens require expiry, subject, and `namespaces` or
explicit `admin: true`. `read_only: true` restricts writes. Set
`OTEL_EXPORTER_OTLP_ENDPOINT` to export sampled traces over OTLP/HTTP.

Go library: `rohitlohar45/vectordb/pkg`. Generated gRPC clients and service contracts:
`api/gen/vectordb/v1`; generated gateway/OpenAPI: `api/openapi`. Python HTTP client:
`clients/python/vectordb.py`. `make proto-gen` regenerates contracts using protoc.

## Verification and operations

```sh
make check test build security
make bench
make loadtest ARGS="-rps 100000 -concurrency 512 -duration 60s -max-search-p99 10ms"
```

The load generator reports offered, successful, failed and dropped requests,
achieved throughput, and p50/p95/p99 including queue delay. Failed acceptance
thresholds produce a nonzero exit. 100K requests/s is a target, not a verified
capacity claim. The recorded local development run in
`tests/loadtest/local-result.json` records the earlier baseline;
`tests/loadtest/capacity-result.json` records the optimized implementation.
The 100K target remains unmet.
Results depend on data size, dimension, recall, hardware and
quorum costs. Kubernetes deployment and dynamic rebalancing are not included.

Back up the complete data directory with the node stopped. Preserve the replica
identity, Raft logs/snapshots and Badger files together. Restore with the same
static membership and dimension, then verify readiness and counts. Disk write
failures make a node unavailable until restart and recovery. A canceled or
failed write may have committed; retries with the same IDs are safe.

The 30-second synthetic checks passed at 1,000 full-vector searches/s (p99
6.7 ms) and at 500 requests/s with 1% writes under a proposed 20 ms search /
50 ms insert pilot SLO. The mixed run still missed the original 10 ms search
target. These are local observations, not production guarantees.

For an initial production pilot, use this as a rebuildable search index backed
by your canonical data store. The capped local profile starts at 500 requests/s
and 64 concurrent requests; these are starter limits, not a capacity guarantee:

```sh
docker compose -f deploy/docker/compose.yml -f deploy/docker/pilot.yml up --build -d
make loadtest ARGS="-rps 500 -write-percent 1 -omit-vector-data -duration 30s -max-search-p99 20ms -max-insert-p99 50ms"
```

Qualify your actual vector count, dimensions, filters, recall, write mix and
latency SLO with sustained load and one replica unavailable. Use rate limits,
deadlines and bounded retries with jitter for overload responses (HTTP 429 / gRPC
ResourceExhausted). The server admits at most `max_in_flight` requests (default
128) and keeps probes available under overload. Liveness is separate from database
readiness. Monitor rejected requests, p99, errors, memory and disk; verify backups
by restoring them. Roll out gradually with an application fallback when search
is unavailable. Replicas on one Docker host do not protect against host failure;
HA deployment needs independent failure domains. The distributed mode still needs
longer soak tests and an independent correctness review before critical use.

Profiling is disabled by default. `--debug-addr 127.0.0.1:6060` enables a loopback
pprof listener for CPU, heap and goroutine profiles. Never expose it remotely.
