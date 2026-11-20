package server

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	pb "rohitlohar45/vectordb/api/gen/vectordb/v1"
	"rohitlohar45/vectordb/internal/testutil"
)

func TestMTLSForHTTPAndGRPC(t *testing.T) {
	certPath, keyPath, caPath := testutil.Certificates(t)
	d, cleanup := setupTestDB(t, 2)
	defer cleanup()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	cfg := DefaultServerConfig()
	cfg.HTTPAddr = address
	cfg.APIToken = "secret"
	cfg.TLSCertFile = certPath
	cfg.TLSKeyFile = keyPath
	cfg.TLSCAFile = caPath
	srv := NewHTTPServer(cfg, d, slog.New(slog.NewTextHandler(io.Discard, nil)))
	stopped := make(chan error, 1)
	go func() { stopped <- srv.Start() }()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		<-stopped
	}()
	data, err := os.ReadFile(caPath)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(data)
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		t.Fatal(err)
	}
	tlsConfig := &tls.Config{RootCAs: roots, Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: tlsConfig}, Timeout: time.Second}
	defer client.CloseIdleConnections()
	ready := false
	for i := 0; i < 50; i++ {
		res, err := client.Get("https://" + address + "/readyz")
		if err == nil {
			_ = res.Body.Close()
			ready = res.StatusCode == 200
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !ready {
		t.Fatal("mTLS HTTP server did not become ready")
	}
	anonymous := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}}, Timeout: time.Second}
	defer anonymous.CloseIdleConnections()
	if response, err := anonymous.Get("https://" + address + "/readyz"); err == nil {
		_ = response.Body.Close()
		t.Fatal("mTLS accepted missing client certificate")
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer secret")
	if _, err := pb.NewVectorServiceClient(conn).GetStats(ctx, &pb.GetStatsRequest{}); err != nil {
		t.Fatal(err)
	}
}
