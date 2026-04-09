package config

import (
	"bufio"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
)

// Config holds all runtime configuration for the server.
type Config struct {
	HTTPPort          string
	GRPCPort          string
	DataDir           string
	DefaultTTLSeconds int64

	// RocksDB tuning — sized for ~350 GB / 2 billion records per shard.
	// Override via environment variables listed in Load().
	BlockCacheMB    int64 // LRU block cache size (data blocks)
	WriteBufferMB   int   // memtable write-buffer size per buffer
	MaxWriteBuffers int   // number of concurrent write buffers
	MaxBGJobs       int   // background compaction + flush threads
}

// defaults are used when neither .env nor environment variables provide a value.
var defaults = Config{
	HTTPPort:          "9001",
	GRPCPort:          "9002",
	DataDir:           "/data/rocksdb",
	DefaultTTLSeconds: 15_552_000, // 6 months (180 days)

	// 4 GB block cache, 256 MB × 4 write buffers → 1 GB memtable budget.
	// Background jobs split as 3 compaction + 1 flush.
	BlockCacheMB:    4096,
	WriteBufferMB:   256,
	MaxWriteBuffers: 4,
	MaxBGJobs:       4,
}

// Load reads configuration in the following priority order (highest to lowest):
//  1. Existing environment variables
//  2. Values from .env file (if present)
//  3. Built-in defaults
func Load() (*Config, error) {
	if err := loadDotEnv(".env"); err != nil {
		return nil, fmt.Errorf("config: loading .env: %w", err)
	}

	cfg := &Config{
		HTTPPort:          envOr("HTTP_PORT", defaults.HTTPPort),
		GRPCPort:          envOr("GRPC_PORT", defaults.GRPCPort),
		DataDir:           envOr("DATA_DIR", defaults.DataDir),
		DefaultTTLSeconds: envOrInt64("DEFAULT_INSERT_TTL_SECONDS", defaults.DefaultTTLSeconds),
		BlockCacheMB:      envOrInt64("ROCKSDB_BLOCK_CACHE_MB", defaults.BlockCacheMB),
		WriteBufferMB:     envOrInt("ROCKSDB_WRITE_BUFFER_MB", defaults.WriteBufferMB),
		MaxWriteBuffers:   envOrInt("ROCKSDB_MAX_WRITE_BUFFERS", defaults.MaxWriteBuffers),
		MaxBGJobs:         envOrInt("ROCKSDB_MAX_BG_JOBS", defaults.MaxBGJobs),
	}

	log.Printf("[config] HTTP_PORT=%s  GRPC_PORT=%s  DATA_DIR=%s  default_insert_ttl_seconds=%d  block_cache=%dMB  write_buf=%dMB×%d  bg_jobs=%d",
		cfg.HTTPPort, cfg.GRPCPort, cfg.DataDir,
		cfg.DefaultTTLSeconds, cfg.BlockCacheMB, cfg.WriteBufferMB, cfg.MaxWriteBuffers, cfg.MaxBGJobs)

	return cfg, nil
}

// loadDotEnv parses a KEY=VALUE file and sets any keys that are not already
// present in the environment. It is not an error if the file does not exist.
func loadDotEnv(path string) error {
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil // silently skip — .env is optional
	}
	if err != nil {
		return err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	lineNum := 0

	for scanner.Scan() {
		lineNum++
		line := strings.TrimSpace(scanner.Text())

		// Skip blank lines and comments
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		key, val, found := strings.Cut(line, "=")
		if !found {
			log.Printf("[config] .env line %d: skipping malformed entry %q", lineNum, line)
			continue
		}

		key = strings.TrimSpace(key)
		val = strings.TrimSpace(val)
		val = stripQuotes(val)

		// Only set if the variable isn't already in the environment.
		// This preserves values injected by Docker / Kubernetes / the shell.
		if os.Getenv(key) == "" {
			if err := os.Setenv(key, val); err != nil {
				return fmt.Errorf("setenv %s: %w", key, err)
			}
		}
	}

	return scanner.Err()
}

// envOr returns the environment variable value, or fallback if it is unset/empty.
func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// envOrInt returns the environment variable parsed as int, or fallback.
func envOrInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return fallback
}

// envOrInt64 returns the environment variable parsed as int64, or fallback.
func envOrInt64(key string, fallback int64) int64 {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			return n
		}
	}
	return fallback
}

// stripQuotes removes surrounding single or double quotes from a value.
func stripQuotes(s string) string {
	if len(s) >= 2 {
		if (s[0] == '"' && s[len(s)-1] == '"') ||
			(s[0] == '\'' && s[len(s)-1] == '\'') {
			return s[1 : len(s)-1]
		}
	}
	return s
}
