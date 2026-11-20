package main

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestInvalidConfigDoesNotOpenStorage(t *testing.T) {
	t.Setenv("VECTORDB_HTTP_ADDR", ":8080")
	t.Setenv("VECTORDB_API_TOKEN", "")
	if err := run(context.Background(), nil); err == nil {
		t.Fatal("public listener accepted without token")
	}
	t.Setenv("VECTORDB_DIMENSION", "oops")
	if err := run(context.Background(), nil); err == nil {
		t.Fatal("invalid environment accepted")
	}
}

func TestListenFailureReturnsErrorAndClosesDatabase(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	t.Setenv("VECTORDB_HTTP_ADDR", listener.Addr().String())
	t.Setenv("VECTORDB_DIMENSION", "2")
	t.Setenv("VECTORDB_DATA_DIR", t.TempDir())
	if err := run(context.Background(), nil); err == nil {
		t.Fatal("bind failure returned success")
	}
	// Reopening the same data directory must succeed after the failed start.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := run(ctx, []string{"--http-addr", "127.0.0.1:0"}); err != nil {
		t.Fatal(err)
	}
}

func TestYAMLConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	data := []byte("mode: standalone\nserver:\n  http_addr: 127.0.0.1:0\n  read_timeout: 3s\ndatabase:\n  dimension_size: 8\n  hnsw_m: 24\n  write_delay: 2ms\n")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	cfg, _, err := readConfig([]string{"--config", path})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Database.DimensionSize != 8 || cfg.Database.HNSWM != 24 || cfg.Server.ReadTimeout != 3*time.Second || cfg.Database.WriteDelay != 2*time.Millisecond {
		t.Fatalf("config not loaded: %+v", cfg)
	}
	if err := os.WriteFile(path, []byte("unknown_option: true\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := readConfig([]string{"--config=" + path}); err == nil {
		t.Fatal("unknown YAML option accepted")
	}
}
