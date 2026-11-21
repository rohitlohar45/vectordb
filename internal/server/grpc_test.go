package server

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	pb "rohitlohar45/vectordb/api/gen/vectordb/v1"
	"rohitlohar45/vectordb/internal/auth"
)

func TestGRPCAndGateway(t *testing.T) {
	d, cleanup := setupTestDB(t, 2)
	defer cleanup()
	cfg := DefaultServerConfig()
	cfg.APIToken = "admin"
	cfg.Keys = []auth.Key{{Token: "tenant", Namespaces: []string{"tenant"}}, {Token: "reader", Namespaces: []string{"tenant"}, ReadOnly: true}}
	srv := NewHTTPServer(cfg, d, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	conn, err := grpc.NewClient(strings.TrimPrefix(ts.URL, "http://"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := pb.NewVectorServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := client.GetStats(ctx, &pb.GetStatsRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("missing auth: %v", err)
	}
	tenant := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer tenant")
	if _, err := client.BatchInsert(tenant, &pb.BatchInsertRequest{Vectors: []*pb.Vector{{Id: "x", Namespace: "tenant", Data: []float32{1, 0}}, {Id: "y", Namespace: "tenant", Data: []float32{0, 1}}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Search(tenant, &pb.SearchRequest{Vector: []float32{1, 0}, TopK: 1}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("cross-tenant search: %v", err)
	}
	results, err := client.Search(tenant, &pb.SearchRequest{Vector: []float32{1, 0}, Namespace: "tenant", TopK: 2})
	if err != nil || len(results.Results) != 2 {
		t.Fatalf("search: %v %v", results, err)
	}
	compact, err := client.Search(tenant, &pb.SearchRequest{Vector: []float32{1, 0}, Namespace: "tenant", TopK: 2, OmitVectorData: true})
	if err != nil || len(compact.Results) != 2 || len(compact.Results[0].Vector.Data) != 0 || len(results.Results[0].Vector.Data) != 2 {
		t.Fatalf("RPC projection changed default response: %v", err)
	}
	if _, err := client.Search(tenant, &pb.SearchRequest{Vector: []float32{1}, Namespace: "tenant", TopK: 2}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("dimension status: %v", err)
	}
	reader := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer reader")
	if _, err := client.Delete(reader, &pb.DeleteRequest{Id: "x", Namespace: "tenant"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("read-only key wrote: %v", err)
	}
	if _, err := client.Insert(tenant, &pb.InsertRequest{Vector: &pb.Vector{Id: "unary", Namespace: "tenant", Data: []float32{1, 0}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Update(tenant, &pb.UpdateRequest{Vector: &pb.Vector{Id: "unary", Namespace: "tenant", Data: []float32{0, 1}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Delete(tenant, &pb.DeleteRequest{Id: "unary", Namespace: "tenant"}); err != nil {
		t.Fatal(err)
	}
	if health, err := client.HealthCheck(tenant, &pb.HealthCheckRequest{}); err != nil || health.Status != pb.HealthCheckResponse_SERVING {
		t.Fatalf("RPC health: %v %v", health, err)
	}
	stream, err := client.StreamInsert(tenant)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pb.InsertRequest{Vector: &pb.Vector{Id: "streamed", Namespace: "tenant", Data: []float32{1, 1}}}); err != nil {
		t.Fatal(err)
	}
	response, err := stream.CloseAndRecv()
	if err != nil || response.InsertedCount != 1 {
		t.Fatalf("stream: %v %v", response, err)
	}
	req := httptest.NewRequest("POST", "/vectordb.v1.VectorService/Search", strings.NewReader(`{"vector":[1,0],"namespace":"tenant","top_k":3}`))
	req.Header.Set("Authorization", "Bearer tenant")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("gateway: %d %s", rec.Code, rec.Body.String())
	}
	_ = conn.Close()
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}
