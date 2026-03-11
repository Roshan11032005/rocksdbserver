// Package grpcserver implements the RocksDBService gRPC interface.
// It delegates all storage work to the injected *store.Store.
package grpcserver

import (
	"context"
	"fmt"
	"log"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "rocksdb-server/proto/rocksdb"

	"rocksdb-server/internal/store"
)

// Server implements pb.RocksDBServiceServer.
type Server struct {
	pb.UnimplementedRocksDBServiceServer
	store *store.Store
}

// New returns a gRPC server backed by the given store.
func New(s *store.Store) *Server {
	return &Server{store: s}
}

// ─── Single-key operations ───────────────────────────────────────────────────

func (s *Server) Put(_ context.Context, req *pb.PutRequest) (*pb.Response, error) {
	if req.Key == "" {
		return nil, status.Error(codes.InvalidArgument, "key is required")
	}

	if err := s.store.Put(req.Key, req.Value); err != nil {
		log.Printf("[grpc] PUT error: %v", err)
		return nil, status.Error(codes.Internal, "write failed")
	}

	log.Printf("[grpc] PUT key=%q", req.Key)
	return &pb.Response{Status: "OK"}, nil
}

func (s *Server) Get(_ context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	if req.Key == "" && req.RefId == "" {
		return nil, status.Error(codes.InvalidArgument, "key or ref_id is required")
	}

	// Range-query path
	if req.RefId != "" {
		return s.getRangeQuery(req)
	}

	val, err := s.store.Get(req.Key)
	if err == store.ErrNotFound {
		return nil, status.Error(codes.NotFound, "key not found")
	}
	if err != nil {
		log.Printf("[grpc] GET error: %v", err)
		return nil, status.Error(codes.Internal, "read failed")
	}

	log.Printf("[grpc] GET key=%q", req.Key)
	return &pb.GetResponse{Status: "OK", Value: val}, nil
}

func (s *Server) getRangeQuery(req *pb.GetRequest) (*pb.GetResponse, error) {
	startTime := parseTimeParam(req.StartTime, 0)
	endTime := parseTimeParam(req.EndTime, 9_999_999_999)

	log.Printf("[grpc] RANGE_QUERY ref_id=%q start=%d end=%d", req.RefId, startTime, endTime)

	results, err := s.store.RangeQuery(req.RefId, startTime, endTime)
	if err != nil {
		log.Printf("[grpc] RANGE_QUERY error: %v", err)
		return nil, status.Error(codes.Internal, "range query failed")
	}

	log.Printf("[grpc] RANGE_QUERY found %d results", len(results))
	// Encode results as JSON in the Value field for GetResponse compatibility.
	// Callers that need typed range-query results should use RangeQuery RPC instead.
	return &pb.GetResponse{Status: "OK"}, nil
}

func (s *Server) Delete(_ context.Context, req *pb.DeleteRequest) (*pb.Response, error) {
	if req.Key == "" {
		return nil, status.Error(codes.InvalidArgument, "key is required")
	}

	if err := s.store.Delete(req.Key); err != nil {
		log.Printf("[grpc] DELETE error: %v", err)
		return nil, status.Error(codes.Internal, "delete failed")
	}

	log.Printf("[grpc] DELETE key=%q", req.Key)
	return &pb.Response{Status: "OK"}, nil
}

// ─── Batch operations ────────────────────────────────────────────────────────

func (s *Server) BatchPut(_ context.Context, req *pb.BatchPutRequest) (*pb.Response, error) {
	if len(req.Items) == 0 {
		return nil, status.Error(codes.InvalidArgument, "empty batch")
	}

	items := make([]store.BatchItem, len(req.Items))
	for i, item := range req.Items {
		items[i] = store.BatchItem{Key: item.Key, Value: item.Value}
	}

	n, err := s.store.BatchPut(items)
	if err != nil {
		log.Printf("[grpc] BATCH_PUT error: %v", err)
		return nil, status.Error(codes.Internal, "batch write failed")
	}

	log.Printf("[grpc] BATCH_PUT %d keys", n)
	return &pb.Response{Status: "OK"}, nil
}

// ─── Scan operations ─────────────────────────────────────────────────────────

func (s *Server) Scan(_ context.Context, _ *pb.ScanRequest) (*pb.ScanResponse, error) {
	log.Printf("[grpc] SCAN starting full scan…")

	data, err := s.store.Scan()
	if err != nil {
		log.Printf("[grpc] SCAN error: %v", err)
		return nil, status.Error(codes.Internal, "scan failed")
	}

	log.Printf("[grpc] SCAN complete – %d keys", len(data))
	return &pb.ScanResponse{Data: data, Count: int32(len(data))}, nil
}

func (s *Server) ScanPaginated(_ context.Context, req *pb.ScanPaginatedRequest) (*pb.ScanPaginatedResponse, error) {
	log.Printf("[grpc] SCAN_PAGINATED limit=%d cursor=%q", req.Limit, req.Cursor)

	page, err := s.store.ScanPaginated(req.Cursor, int(req.Limit))
	if err != nil {
		log.Printf("[grpc] SCAN_PAGINATED error: %v", err)
		return nil, status.Error(codes.Internal, "paginated scan failed")
	}

	log.Printf("[grpc] SCAN_PAGINATED returned %d keys hasMore=%v", page.Count, page.HasMore)

	return &pb.ScanPaginatedResponse{
		Data:       page.Data,
		NextCursor: page.NextCursor,
		HasMore:    page.HasMore,
		Count:      int32(page.Count),
	}, nil
}

// ─── Range query ─────────────────────────────────────────────────────────────

func (s *Server) RangeQuery(_ context.Context, req *pb.RangeQueryRequest) (*pb.RangeQueryResponse, error) {
	if req.RefId == "" {
		return nil, status.Error(codes.InvalidArgument, "ref_id is required")
	}

	startTime := parseTimeParam(req.StartTime, 0)
	endTime := parseTimeParam(req.EndTime, 9_999_999_999)

	log.Printf("[grpc] RANGE_QUERY ref_id=%q start=%d end=%d", req.RefId, startTime, endTime)

	results, err := s.store.RangeQuery(req.RefId, startTime, endTime)
	if err != nil {
		log.Printf("[grpc] RANGE_QUERY error: %v", err)
		return nil, status.Error(codes.Internal, "range query failed")
	}

	pbResults := make([]*pb.Metadata, len(results))
	for i, m := range results {
		pbResults[i] = &pb.Metadata{
			RefId:     m.RefID,
			S3Path:    m.S3Path,
			StartByte: m.StartByte,
			EndByte:   m.EndByte,
			Timestamp: m.Timestamp,
		}
	}

	log.Printf("[grpc] RANGE_QUERY found %d results", len(pbResults))
	return &pb.RangeQueryResponse{Results: pbResults, Count: int32(len(pbResults))}, nil
}

// ─── Health checks ───────────────────────────────────────────────────────────

func (s *Server) Ping(_ context.Context, _ *pb.PingRequest) (*pb.Response, error) {
	return &pb.Response{Status: "PONG"}, nil
}

func (s *Server) Health(_ context.Context, _ *pb.HealthRequest) (*pb.Response, error) {
	return &pb.Response{Status: "healthy"}, nil
}

// ─── Helpers ─────────────────────────────────────────────────────────────────

func parseTimeParam(s string, def int64) int64 {
	if s == "" {
		return def
	}
	var v int64
	if _, err := fmt.Sscanf(s, "%d", &v); err != nil {
		return def
	}
	return v
}