.PHONY: build test bench check lint security clean docker run

BINARY_NAME=vectordb-server
VERSION=$(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS=-ldflags "-X main.version=$(VERSION)"

build:
	go build -trimpath $(LDFLAGS) -o bin/$(BINARY_NAME) ./cmd/vectordb-server

test:
	go test -race -coverprofile=coverage.out ./...

bench:
	go test -bench=. -benchmem ./internal/db/...

check:
	test -z "$$(gofmt -l cmd internal pkg examples)"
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
