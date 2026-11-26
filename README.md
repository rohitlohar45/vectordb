# VectorDB

A small vector database written in Go. Add vectors, then find similar ones with
HTTP requests.

## Start

You need Go 1.26.10 or newer.

```sh
make build
./bin/vectordb-server --dimension 3 --data-dir ./data
```

Keep the server running. It listens on `127.0.0.1:8080`.

## Add vectors

Open another terminal and add a couple of three-number vectors:

```sh
curl -X POST http://127.0.0.1:8080/api/v1/vectors \
  -H 'Content-Type: application/json' \
  -d '{"id":"red","namespace":"colors","data":[1,0,0],"metadata":{"name":"red"}}'

curl -X POST http://127.0.0.1:8080/api/v1/vectors \
  -H 'Content-Type: application/json' \
  -d '{"id":"blue","namespace":"colors","data":[0,0,1],"metadata":{"name":"blue"}}'
```

Each vector must have the dimension you chose when starting the server. IDs are
unique within a namespace.

## Search

Search for vectors similar to `[1, 0, 0]` in the `colors` namespace:

```sh
curl -X POST http://127.0.0.1:8080/api/v1/vectors/search \
  -H 'Content-Type: application/json' \
  -d '{"vector":[1,0,0],"top_k":2,"namespace":"colors"}'
```

The closest match is returned first. Data is saved under `./data` and is loaded
again the next time you start the server. Press `Ctrl+C` to stop it.
