package main

import (
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"

	"rocksdb-server/config"
	"rocksdb-server/internal/grpcserver"
	"rocksdb-server/internal/httpserver"
	"rocksdb-server/internal/store"
	pb "rocksdb-server/proto/rocksdb"
)

func main() {
	// ── Configuration ──────────────────────────────────────────────────────────
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("failed to load config: %v", err)
	}

	// ── Storage ────────────────────────────────────────────────────────────────
	db, err := store.Open(cfg.DataDir, store.StoreOptions{
		DefaultTTLSeconds: cfg.DefaultTTLSeconds,
		BlockCacheMB:      cfg.BlockCacheMB,
		WriteBufferMB:     cfg.WriteBufferMB,
		MaxWriteBuffers:   cfg.MaxWriteBuffers,
		MaxBGJobs:         cfg.MaxBGJobs,
	})
	if err != nil {
		log.Fatalf("failed to open store: %v", err)
	}
	defer db.Close()

	// ── Servers ────────────────────────────────────────────────────────────────
	errCh := make(chan error, 2)

	go func() { errCh <- runHTTP(cfg.HTTPPort, db) }()
	go func() { errCh <- runGRPC(cfg.GRPCPort, db) }()

	log.Printf("  RocksDB server started")
	log.Printf("     HTTP  →  %s", cfg.HTTPPort)
	log.Printf("    gRPC  →  %s", cfg.GRPCPort)
	log.Printf("     Data  →  %s", cfg.DataDir)

	// ── Graceful shutdown ──────────────────────────────────────────────────────
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	select {
	case err := <-errCh:
		log.Fatalf("server error: %v", err)
	case sig := <-quit:
		log.Printf("received signal %s – shutting down", sig)
	}
}

// runHTTP starts the HTTP server and blocks until it returns an error.
func runHTTP(port string, s *store.Store) error {
	srv := httpserver.New(s)
	addr := fmt.Sprintf(":%s", port)
	log.Printf("[http] listening on %s", addr)
	return http.ListenAndServe(addr, srv.Handler())
}

// runGRPC starts the gRPC server and blocks until it returns an error.
func runGRPC(port string, s *store.Store) error {
	lis, err := net.Listen("tcp", fmt.Sprintf(":%s", port))
	if err != nil {
		return fmt.Errorf("grpc listen: %w", err)
	}

	srv := grpc.NewServer()
	pb.RegisterRocksDBServiceServer(srv, grpcserver.New(s))

	log.Printf("[grpc] listening on %s", lis.Addr())
	return srv.Serve(lis)
}
