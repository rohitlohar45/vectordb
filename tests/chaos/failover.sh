#!/bin/sh
set -eu
: "${VECTORDB_API_TOKEN:?Set VECTORDB_API_TOKEN}"
: "${VECTORDB_CLUSTER_TOKEN:?Set VECTORDB_CLUSTER_TOKEN}"
compose() { docker compose -f deploy/docker/compose.yml "$@"; }
trap 'compose start s0r0 s1r0 s2r0' EXIT
# Stop one voter per shard; all shards must continue with quorum.
curl -fsS -H "Authorization: Bearer $VECTORDB_API_TOKEN" http://127.0.0.1:8080/readyz >/dev/null
compose kill -s KILL s0r0 s1r0 s2r0
for attempt in $(seq 1 30); do
  if curl -fsS http://127.0.0.1:8080/readyz >/dev/null; then break; fi
  sleep 1
done
go run ./tests/loadtest -vectors 1000 -duration 5s -rps 50 -max-error-rate 0.01
compose start s0r0 s1r0 s2r0
