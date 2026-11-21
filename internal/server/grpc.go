package server

import (
	"context"
	"errors"
	"io"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	pb "rohitlohar45/vectordb/api/gen/vectordb/v1"
	"rohitlohar45/vectordb/internal/auth"
	"rohitlohar45/vectordb/pkg"
)

type rpcService struct {
	pb.UnimplementedVectorServiceServer
	backend Backend
	policy  *auth.Policy
}

func rpcError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "request canceled")
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "deadline exceeded")
	case errors.Is(err, auth.ErrUnauthenticated):
		return status.Error(codes.Unauthenticated, "unauthorized")
	case errors.Is(err, auth.ErrPermissionDenied):
		return status.Error(codes.PermissionDenied, "namespace access denied")
	case errors.Is(err, auth.ErrRateLimited), errors.Is(err, vectordb.ErrResourceExhausted):
		return status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, vectordb.ErrInvalidArgument), errors.Is(err, vectordb.ErrDimensionMismatch):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, vectordb.ErrNotFound):
		return status.Error(codes.NotFound, "vector not found")
	case errors.Is(err, vectordb.ErrUnavailable), errors.Is(err, vectordb.ErrDatabaseClosed):
		return status.Error(codes.Unavailable, "database unavailable")
	default:
		return status.Error(codes.Internal, "database operation failed")
	}
}
func fromProto(v *pb.Vector) *vectordb.Vector {
	if v == nil {
		return nil
	}
	var ts time.Time
	if v.Timestamp != nil {
		ts = v.Timestamp.AsTime()
	}
	return &vectordb.Vector{ID: v.Id, Data: v.Data, Metadata: v.Metadata.AsMap(), Namespace: v.Namespace, Timestamp: ts}
}
func toProto(v *vectordb.Vector) *pb.Vector {
	m, _ := structpb.NewStruct(v.Metadata)
	return &pb.Vector{Id: v.ID, Data: v.Data, Metadata: m, Namespace: v.Namespace, Timestamp: timestamppb.New(v.Timestamp)}
}
func (s *rpcService) Insert(ctx context.Context, r *pb.InsertRequest) (*pb.InsertResponse, error) {
	v := fromProto(r.Vector)
	if v == nil {
		return nil, rpcError(vectordb.ErrInvalidArgument)
	}
	if err := auth.Authorize(ctx, v.Namespace, true, false); err != nil {
		return nil, rpcError(err)
	}
	if err := s.backend.Insert(ctx, v); err != nil {
		return nil, rpcError(err)
	}
	return &pb.InsertResponse{Success: true, Id: v.ID}, nil
}
func (s *rpcService) Update(ctx context.Context, r *pb.UpdateRequest) (*pb.UpdateResponse, error) {
	_, err := s.Insert(ctx, &pb.InsertRequest{Vector: r.Vector})
	return &pb.UpdateResponse{Success: err == nil}, err
}
func (s *rpcService) BatchInsert(ctx context.Context, r *pb.BatchInsertRequest) (*pb.BatchInsertResponse, error) {
	vectors := make([]*vectordb.Vector, 0, len(r.Vectors))
	for _, v := range r.Vectors {
		if v == nil {
			return nil, rpcError(vectordb.ErrInvalidArgument)
		}
		if err := auth.Authorize(ctx, v.Namespace, true, false); err != nil {
			return nil, rpcError(err)
		}
		vectors = append(vectors, fromProto(v))
	}
	if err := s.backend.BatchInsert(ctx, vectors); err != nil {
		return nil, rpcError(err)
	}
	return &pb.BatchInsertResponse{Success: true, InsertedCount: int32(len(vectors))}, nil
}
func (s *rpcService) BatchDelete(ctx context.Context, r *pb.BatchDeleteRequest) (*pb.DeleteResponse, error) {
	if err := auth.Authorize(ctx, r.Namespace, true, false); err != nil {
		return nil, rpcError(err)
	}
	err := s.backend.BatchDelete(ctx, r.Ids, r.Namespace)
	return &pb.DeleteResponse{Success: err == nil}, rpcError(err)
}
func (s *rpcService) Delete(ctx context.Context, r *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	if err := auth.Authorize(ctx, r.Namespace, true, false); err != nil {
		return nil, rpcError(err)
	}
	err := s.backend.Delete(ctx, r.Id, r.Namespace)
	return &pb.DeleteResponse{Success: err == nil}, rpcError(err)
}
func (s *rpcService) Search(ctx context.Context, r *pb.SearchRequest) (*pb.SearchResponse, error) {
	if err := auth.Authorize(ctx, r.Namespace, false, false); err != nil {
		return nil, rpcError(err)
	}
	topK := int(r.TopK)
	if topK == 0 {
		topK = 10
	}
	results, err := s.backend.Search(ctx, &vectordb.SearchQuery{Vector: r.Vector, TopK: topK, Namespace: r.Namespace, MetadataFilter: r.MetadataFilter.AsMap(), OmitVectorData: r.OmitVectorData})
	if err != nil {
		return nil, rpcError(err)
	}
	response := &pb.SearchResponse{TotalResults: int32(len(results))}
	for _, r := range results {
		response.Results = append(response.Results, &pb.SearchResult{Vector: toProto(r.Vector), Distance: r.Distance})
	}
	return response, nil
}
func (s *rpcService) GetStats(ctx context.Context, r *pb.GetStatsRequest) (*pb.GetStatsResponse, error) {
	if err := auth.Authorize(ctx, "", false, true); err != nil {
		return nil, rpcError(err)
	}
	if err := s.backend.Health(ctx); err != nil {
		return nil, rpcError(err)
	}
	stats := s.backend.GetStats()
	counts := map[string]int64{}
	for ns, n := range stats.NamespaceCount {
		counts[ns] = int64(n)
	}
	return &pb.GetStatsResponse{VectorCount: int64(stats.VectorCount), NamespaceCount: counts, DimensionSize: int32(stats.DimensionSize), IndexType: stats.IndexType}, nil
}
func (s *rpcService) HealthCheck(ctx context.Context, r *pb.HealthCheckRequest) (*pb.HealthCheckResponse, error) {
	state := pb.HealthCheckResponse_SERVING
	if s.backend.Health(ctx) != nil {
		state = pb.HealthCheckResponse_NOT_SERVING
	}
	return &pb.HealthCheckResponse{Status: state}, nil
}
func (s *rpcService) StreamInsert(stream grpc.ClientStreamingServer[pb.InsertRequest, pb.BatchInsertResponse]) error {
	batch := make([]*pb.Vector, 0, 128)
	var total int32
	for {
		r, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if err := s.policy.ChargeContext(stream.Context()); err != nil {
			return rpcError(err)
		}
		batch = append(batch, r.Vector)
		if len(batch) == 128 {
			res, err := s.BatchInsert(stream.Context(), &pb.BatchInsertRequest{Vectors: batch})
			if err != nil {
				return err
			}
			total += res.InsertedCount
			batch = batch[:0]
		}
	}
	if len(batch) > 0 {
		res, err := s.BatchInsert(stream.Context(), &pb.BatchInsertRequest{Vectors: batch})
		if err != nil {
			return err
		}
		total += res.InsertedCount
	}
	return stream.SendAndClose(&pb.BatchInsertResponse{Success: true, InsertedCount: total})
}
func (s *HTTPServer) unaryAuth(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	if s.db == nil || !s.ready.Load() {
		return nil, status.Error(codes.Unavailable, "database not ready")
	}
	md, _ := metadata.FromIncomingContext(ctx)
	tokens := md.Get("authorization")
	token := ""
	if len(tokens) > 0 {
		token = tokens[0]
	}
	ctx, err := s.policy.Authenticate(ctx, token)
	if err != nil {
		return nil, rpcError(err)
	}
	if !s.acquire() {
		return nil, status.Error(codes.ResourceExhausted, "server is at capacity")
	}
	defer s.release()
	return next(ctx, req)
}

type authenticatedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s authenticatedStream) Context() context.Context { return s.ctx }
func (s *HTTPServer) streamAuth(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
	if s.db == nil || !s.ready.Load() {
		return status.Error(codes.Unavailable, "database not ready")
	}
	md, _ := metadata.FromIncomingContext(stream.Context())
	tokens := md.Get("authorization")
	token := ""
	if len(tokens) > 0 {
		token = tokens[0]
	}
	ctx, err := s.policy.Authenticate(stream.Context(), token)
	if err != nil {
		return rpcError(err)
	}
	if !s.acquire() {
		return status.Error(codes.ResourceExhausted, "server is at capacity")
	}
	defer s.release()
	return next(srv, authenticatedStream{ServerStream: stream, ctx: ctx})
}
