package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"gopkg.in/yaml.v3"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"rohitlohar45/vectordb/internal/cluster"
	"rohitlohar45/vectordb/internal/observability"
	"strconv"
	"strings"
	"syscall"
	"time"

	"rohitlohar45/vectordb/internal/server"
	"rohitlohar45/vectordb/pkg"
)

var version = "dev"

type applicationConfig struct {
	Mode        string                    `yaml:"mode"`
	Server      server.ServerConfig       `yaml:"server"`
	Database    vectordb.Config           `yaml:"database"`
	Replica     cluster.ReplicaConfig     `yaml:"replica"`
	Coordinator cluster.CoordinatorConfig `yaml:"coordinator"`
}

func readConfig(args []string) (applicationConfig, string, error) {
	cfg := applicationConfig{Mode: "standalone", Server: *server.DefaultServerConfig(), Database: vectordb.Config{DataDir: "./data", DimensionSize: 128, IndexType: "hnsw", WALEnabled: true}}
	path := os.Getenv("VECTORDB_CONFIG")
	for i, arg := range args {
		if strings.HasPrefix(arg, "--config=") {
			path = strings.TrimPrefix(arg, "--config=")
		}
		if arg == "--config" && i+1 < len(args) {
			path = args[i+1]
		}
	}
	if path == "" {
		return cfg, path, nil
	}
	file, err := os.Open(path)
	if err != nil {
		return cfg, path, err
	}
	defer file.Close()
	decoder := yaml.NewDecoder(file)
	decoder.KnownFields(true)
	if err := decoder.Decode(&cfg); err != nil {
		return cfg, path, err
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return cfg, path, fmt.Errorf("config must contain one YAML document")
	}
	return cfg, path, nil
}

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
	app, configPath, err := readConfig(args)
	if err != nil {
		return err
	}
	cfg := &app.Server
	mode := env("VECTORDB_MODE", app.Mode)
	debugAddress := os.Getenv("VECTORDB_DEBUG_ADDR")
	dataDir := env("VECTORDB_DATA_DIR", app.Database.DataDir)
	indexType := env("VECTORDB_INDEX_TYPE", app.Database.IndexType)
	dimension, err := envInt("VECTORDB_DIMENSION", app.Database.DimensionSize)
	if err != nil {
		return err
	}
	wal := app.Database.WALEnabled
	if value := os.Getenv("VECTORDB_WAL"); value != "" {
		wal, err = strconv.ParseBool(value)
		if err != nil {
			return fmt.Errorf("invalid VECTORDB_WAL: %w", err)
		}
	}
	cfg.HTTPAddr = env("VECTORDB_HTTP_ADDR", cfg.HTTPAddr)
	cfg.APIToken = os.Getenv("VECTORDB_API_TOKEN")
	cfg.JWTSecret = os.Getenv("VECTORDB_JWT_SECRET")
	cfg.TLSCertFile = env("VECTORDB_TLS_CERT", cfg.TLSCertFile)
	cfg.TLSKeyFile = env("VECTORDB_TLS_KEY", cfg.TLSKeyFile)
	cfg.TLSCAFile = env("VECTORDB_TLS_CA", cfg.TLSCAFile)
	cfg.JWTIssuer = env("VECTORDB_JWT_ISSUER", cfg.JWTIssuer)
	cfg.JWTAudience = env("VECTORDB_JWT_AUDIENCE", cfg.JWTAudience)
	logLevel := env("VECTORDB_LOG_LEVEL", "info")
	logFormat := env("VECTORDB_LOG_FORMAT", "json")
	fs := flag.NewFlagSet("vectordb-server", flag.ContinueOnError)
	fs.StringVar(&configPath, "config", configPath, "YAML configuration file")
	fs.StringVar(&mode, "mode", mode, "standalone, replica or coordinator")
	fs.StringVar(&debugAddress, "debug-addr", debugAddress, "Optional loopback profiling listener")
	fs.IntVar(&app.Database.Shards, "shards", app.Database.Shards, "In-process index shards")
	fs.IntVar(&app.Database.EfSearch, "ef-search", app.Database.EfSearch, "HNSW search beam size")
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
	var debugServer *http.Server
	if debugAddress != "" {
		debugServer, err = server.NewDebugServer(debugAddress)
		if err != nil {
			return err
		}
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
	app.Database.DataDir = dataDir
	app.Database.DimensionSize = dimension
	app.Database.IndexType = indexType
	app.Database.WALEnabled = wal
	shutdownTracing, err := observability.SetupTracing(ctx)
	if err != nil {
		return err
	}
	defer func() {
		flush, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownTracing(flush)
	}()
	var d interface {
		server.Backend
		Close() error
	}
	switch mode {
	case "standalone":
		d, err = vectordb.NewVectorDB(&app.Database)
	case "replica":
		d, err = cluster.NewReplica(app.Replica, app.Database)
	case "coordinator":
		app.Coordinator.Token = env("VECTORDB_CLUSTER_TOKEN", cfg.APIToken)
		if app.Coordinator.Dimension == 0 {
			app.Coordinator.Dimension = dimension
		}
		d, err = cluster.NewCoordinator(app.Coordinator)
	default:
		return fmt.Errorf("unknown mode %q", mode)
	}
	if err != nil {
		return err
	}
	srv := server.NewHTTPServer(cfg, d, logger)
	serverErr := make(chan error, 2)
	if debugServer != nil {
		go func() { serverErr <- debugServer.ListenAndServe() }()
	}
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
	if debugServer != nil {
		shutdownErr = errors.Join(shutdownErr, debugServer.Shutdown(shutdownCtx))
	}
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
