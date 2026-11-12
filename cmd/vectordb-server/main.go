package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"rohitlohar45/vectordb/internal/server"
	"rohitlohar45/vectordb/pkg"
)

var version = "dev"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:])
	stop()
	if err != nil {
		slog.Error("server stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	cfg := server.DefaultServerConfig()
	dataDir := env("VECTORDB_DATA_DIR", "./data")
	indexType := env("VECTORDB_INDEX_TYPE", "hnsw")
	dimension, err := envInt("VECTORDB_DIMENSION", 128)
	if err != nil {
		return err
	}
	wal := true
	if value := os.Getenv("VECTORDB_WAL"); value != "" {
		wal, err = strconv.ParseBool(value)
		if err != nil {
			return fmt.Errorf("invalid VECTORDB_WAL: %w", err)
		}
	}
	cfg.HTTPAddr = env("VECTORDB_HTTP_ADDR", cfg.HTTPAddr)
	cfg.APIToken = os.Getenv("VECTORDB_API_TOKEN")
	cfg.TLSCertFile = os.Getenv("VECTORDB_TLS_CERT")
	cfg.TLSKeyFile = os.Getenv("VECTORDB_TLS_KEY")
	logLevel := env("VECTORDB_LOG_LEVEL", "info")
	logFormat := env("VECTORDB_LOG_FORMAT", "json")
	fs := flag.NewFlagSet("vectordb-server", flag.ContinueOnError)
	fs.StringVar(&dataDir, "data-dir", dataDir, "Persistent data directory")
	fs.StringVar(&cfg.HTTPAddr, "http-addr", cfg.HTTPAddr, "HTTP listen address")
	fs.StringVar(&indexType, "index-type", indexType, "hnsw or brute")
	fs.IntVar(&dimension, "dimension", dimension, "Vector dimension")
	fs.BoolVar(&wal, "wal", wal, "Enable write-ahead log")
	fs.StringVar(&cfg.TLSCertFile, "tls-cert", cfg.TLSCertFile, "TLS certificate")
	fs.StringVar(&cfg.TLSKeyFile, "tls-key", cfg.TLSKeyFile, "TLS private key")
	fs.StringVar(&logLevel, "log-level", logLevel, "debug, info, warn or error")
	fs.StringVar(&logFormat, "log-format", logFormat, "json or text")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments")
	}
	if err := cfg.Validate(); err != nil {
		return err
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(logLevel)); err != nil {
		return err
	}
	opts := &slog.HandlerOptions{Level: level}
	var handler slog.Handler
	switch logFormat {
	case "json":
		handler = slog.NewJSONHandler(os.Stdout, opts)
	case "text":
		handler = slog.NewTextHandler(os.Stdout, opts)
	default:
		return fmt.Errorf("invalid log format %q", logFormat)
	}
	logger := slog.New(handler)
	slog.SetDefault(logger)
	d, err := vectordb.NewVectorDB(&vectordb.Config{DataDir: dataDir, DimensionSize: dimension, IndexType: indexType, WALEnabled: wal})
	if err != nil {
		return err
	}
	srv := server.NewHTTPServer(cfg, d, logger)
	serverErr := make(chan error, 1)
	go func() { serverErr <- srv.Start() }()
	logger.Info("starting VectorDB", "version", version, "addr", cfg.HTTPAddr, "index", indexType, "dimension", dimension)
	select {
	case err = <-serverErr:
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	shutdownErr := srv.Shutdown(shutdownCtx)
	return errors.Join(err, shutdownErr, d.Close())
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
func envInt(key string, fallback int) (int, error) {
	if v := os.Getenv(key); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return 0, fmt.Errorf("invalid %s: %w", key, err)
		}
		return n, nil
	}
	return fallback, nil
}
