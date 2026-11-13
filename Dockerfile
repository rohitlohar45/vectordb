FROM golang:1.26.10-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" \
    -o /vectordb-server ./cmd/vectordb-server

FROM alpine:3.23
RUN apk add --no-cache ca-certificates curl \
    && addgroup -S -g 10001 vectordb \
    && adduser -S -u 10001 -G vectordb vectordb \
    && mkdir /data && chown vectordb:vectordb /data
COPY --from=builder /vectordb-server /usr/local/bin/vectordb-server
USER 10001:10001
EXPOSE 8080
VOLUME ["/data"]
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD curl --fail --silent http://127.0.0.1:8080/readyz || exit 1
ENTRYPOINT ["/usr/local/bin/vectordb-server"]
ENV VECTORDB_DATA_DIR=/data VECTORDB_HTTP_ADDR=:8080
