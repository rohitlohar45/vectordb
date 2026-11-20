.PHONY: build test bench check lint security clean docker run proto-tools proto-gen cluster-up cluster-down loadtest chaos

BINARY_NAME=vectordb-server
VERSION=$(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS=-ldflags "-X main.version=$(VERSION)"

build:
	go build -trimpath $(LDFLAGS) -o bin/$(BINARY_NAME) ./cmd/vectordb-server

test:
	go test -race -coverpkg=./internal/db/...,./internal/server/...,./internal/auth/...,./internal/cluster/...,./internal/observability/...,./pkg/... -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out | tail -1

bench:
	go test -bench=. -benchmem ./internal/db/...

check:
	test -z "$$(gofmt -l cmd internal pkg examples tests)"
	go vet ./...

lint: check

security:
	go run golang.org/x/vuln/cmd/govulncheck@v1.1.4 ./...

clean:
	rm -rf bin/ coverage.out

docker:
	docker build --build-arg VERSION=$(VERSION) -t vectordb:$(VERSION) .

run: build
	./bin/$(BINARY_NAME)

proto-tools:
	GOBIN=$(CURDIR)/bin/tools go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
	GOBIN=$(CURDIR)/bin/tools go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2
	GOBIN=$(CURDIR)/bin/tools go install github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-grpc-gateway@v2.33.0
	GOBIN=$(CURDIR)/bin/tools go install github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-openapiv2@v2.33.0

proto-gen: proto-tools
	PATH=$(CURDIR)/bin/tools:$$PATH protoc -I api/proto \
	  --go_out=. --go_opt=module=rohitlohar45/vectordb \
	  --go-grpc_out=. --go-grpc_opt=module=rohitlohar45/vectordb \
	  --grpc-gateway_out=. --grpc-gateway_opt=module=rohitlohar45/vectordb,generate_unbound_methods=true \
	  --openapiv2_out=api/openapi --openapiv2_opt=generate_unbound_methods=true \
	  api/proto/vectordb/v1/vectordb.proto

cluster-up:
	docker compose -f deploy/docker/compose.yml up --build -d

cluster-down:
	docker compose -f deploy/docker/compose.yml down

loadtest:
	go run ./tests/loadtest $(ARGS)

chaos:
	./tests/chaos/failover.sh
