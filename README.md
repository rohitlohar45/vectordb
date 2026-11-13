# VectorDB

A single-node vector database in Go with persistent storage, cosine search,
metadata filters, and an HTTP API. HNSW is approximate; `brute` gives exact results.
Both indexes are held in memory and rebuilt from disk at startup.

## Run

Use Go 1.26.10 or newer.

```sh
make build
./bin/vectordb-server --dimension 3 --data-dir ./data
```

The default address is `127.0.0.1:8080`. WAL is enabled by default. To listen on
other interfaces, set `VECTORDB_API_TOKEN` and use `--http-addr :8080`.
Use TLS (`--tls-cert` and `--tls-key`) or a trusted TLS reverse proxy for remote access.

```sh
curl -X POST localhost:8080/api/v1/vectors \
  -d '{"id":"one","namespace":"docs","data":[1,0,0],"metadata":{"kind":"note"}}'
curl -X POST localhost:8080/api/v1/vectors/search \
  -d '{"vector":[1,0,0],"top_k":5,"namespace":"docs","metadata_filter":{"kind":"note"}}'
```

When a token is configured, add `Authorization: Bearer <token>` to API and metrics
requests. `/healthz` and `/readyz` are public probes.

| Method | Path | Purpose |
| --- | --- | --- |
| POST | `/api/v1/vectors` | Insert or replace a vector |
| PUT | `/api/v1/vectors/{id}` | Insert or replace, with ID from the URL |
| POST | `/api/v1/vectors/search` | Search; lower distance is closer |
| DELETE | `/api/v1/vectors/{id}?namespace=docs` | Delete within one namespace |
| GET | `/api/v1/stats` | Index statistics |
| GET | `/metrics` | Prometheus request, authentication, and vector metrics |

IDs are unique within a namespace. Omitting the search namespace searches all
namespaces; omitting the delete namespace targets the empty namespace. Metadata
supports equality, `$eq`, `$ne`, `$exists`, and `$nexists`. Numeric values are
normalized through JSON. Vectors must contain finite numbers and match the
configured dimension. HTTP requests are limited to 1 MiB and `top_k` to 1000
(default 10). gRPC is not implemented.

## Container and configuration

```sh
export VECTORDB_API_TOKEN="$(openssl rand -hex 32)"
docker compose up --build -d
```

Compose binds the host port to loopback and stores data in a named volume.
Keep the token in your deployment secret manager. Environment settings:
`VECTORDB_DATA_DIR`, `VECTORDB_HTTP_ADDR`, `VECTORDB_DIMENSION`,
`VECTORDB_INDEX_TYPE`, `VECTORDB_WAL`, `VECTORDB_API_TOKEN`,
`VECTORDB_TLS_CERT`, `VECTORDB_TLS_KEY`, `VECTORDB_LOG_LEVEL`,
`VECTORDB_LOG_FORMAT`. CLI flags override equivalent environment settings.

## Library and maintenance

Import `rohitlohar45/vectordb/pkg` (package name `vectordb`). Create a database
with `NewVectorDB(&vectordb.Config{DataDir: "./data", DimensionSize: 3,
WALEnabled: true})`, pass a context to operations, and call `Close` at shutdown.
See `examples/simple` for a complete example.

```sh
make test
make check
make security
```

Run one process per data directory. Keep the same dimension on restart. Back up
the entire data directory while the server is stopped; restore into an empty
directory and verify `/readyz` and vector counts. A durable write error makes the
database unavailable until restart and WAL recovery. A failed or interrupted
write may have committed; retry inserts/deletes using the same namespace and ID.
Test restore procedures and size memory/latency for your workload before rollout.
