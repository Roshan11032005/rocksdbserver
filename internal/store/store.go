// Package store wraps RocksDB and exposes typed methods for every operation
// the server needs.  All callers import this package; none of them touch
// gorocksdb directly.
package store

import (
	"encoding/base64"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/tecbot/gorocksdb"
)

// Store is a thread-safe wrapper around a RocksDB instance.
type Store struct {
	db                *gorocksdb.DB
	writeOpts         *gorocksdb.WriteOptions
	readOpts          *gorocksdb.ReadOptions
	defaultTTLSeconds int64
}

// StoreOptions carries RocksDB tuning parameters.  The zero value is safe;
// Open() applies sensible large-dataset defaults for any field left at zero.
type StoreOptions struct {
	DefaultTTLSeconds int64 // default key TTL in seconds for Put/BatchPut; default 15,552,000 (6 months)
	BlockCacheMB      int64 // LRU block-cache size for data blocks (MB); default 4096
	WriteBufferMB     int   // memtable write-buffer size per slot (MB); default 256
	MaxWriteBuffers   int   // number of concurrent write buffers; default 4
	MaxBGJobs         int   // total background compaction + flush threads; default 4
}

// Metadata is the decoded form of a range-query result stored under a
// "ref:<refID>:<field>:<timestamp>" key.
type Metadata struct {
	RefID     string
	S3Path    string
	StartByte int64
	EndByte   int64
	Timestamp int64
}

// Open creates the data directory if necessary and opens (or creates) the
// RocksDB database at dataDir, tuned for ~350 GB / 2 billion records per shard.
func Open(dataDir string, sopts StoreOptions) (*Store, error) {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, fmt.Errorf("store: create data dir %q: %w", dataDir, err)
	}

	// ── Resolve option values (apply defaults for zero/unset fields) ──────────
	blockCacheMB := sopts.BlockCacheMB
	if blockCacheMB <= 0 {
		blockCacheMB = 4096 // 4 GB
	}
	writeBufferMB := sopts.WriteBufferMB
	if writeBufferMB <= 0 {
		writeBufferMB = 256 // 256 MB
	}
	maxWriteBufs := sopts.MaxWriteBuffers
	if maxWriteBufs <= 0 {
		maxWriteBufs = 4
	}
	maxBGJobs := sopts.MaxBGJobs
	if maxBGJobs <= 0 {
		maxBGJobs = 4
	}
	defaultTTLSeconds := sopts.DefaultTTLSeconds
	if defaultTTLSeconds <= 0 {
		defaultTTLSeconds = 15_552_000 // 6 months (180 days)
	}

	wbBytes := writeBufferMB * 1024 * 1024
	wbBytesU64 := uint64(wbBytes)

	// ── Block-based table: large cache + bloom filter ─────────────────────────
	bbto := gorocksdb.NewDefaultBlockBasedTableOptions()

	// LRU block cache for data blocks only.  Index and filter blocks are kept
	// in the OS page cache (SetCacheIndexAndFilterBlocks=false, the default),
	// so they do not eat into this budget.
	bbto.SetBlockCache(gorocksdb.NewLRUCache(uint64(blockCacheMB) * 1024 * 1024))

	// 16 KB blocks reduce per-block overhead and improve sequential throughput.
	// Default is 4 KB which adds too much index metadata at 350 GB.
	bbto.SetBlockSize(16 * 1024)

	// Bloom filter: 10 bits/key → ~1 % false-positive rate.
	// Eliminates the vast majority of unnecessary SST file reads for point
	// lookups across 2 billion keys spread over hundreds of SST files.
	bbto.SetFilterPolicy(gorocksdb.NewBloomFilter(10))

	// Index and filter blocks go to OS page cache, not the LRU cache above,
	// so data blocks get the full 4 GB budget.
	bbto.SetCacheIndexAndFilterBlocks(false)

	opts := gorocksdb.NewDefaultOptions()
	opts.SetBlockBasedTableFactory(bbto)
	opts.SetCreateIfMissing(true)

	// ── Write buffers (memtables) ─────────────────────────────────────────────
	// 256 MB × 4 buffers = 1 GB memtable budget.  Large buffers mean fewer L0
	// files and therefore less compaction pressure.
	opts.SetWriteBufferSize(wbBytes)
	opts.SetMaxWriteBufferNumber(maxWriteBufs)
	// Merge at least 2 buffers before flushing to reduce write amplification.
	opts.SetMinWriteBufferNumberToMerge(2)

	// ── Level compaction ──────────────────────────────────────────────────────
	// L1 target ≈ write_buffer_size × max_write_buffer_number (= 1 GB here).
	// With dynamic level sizing RocksDB automatically scales L2…L6 so that
	// L6 absorbs the full 350 GB.
	opts.SetMaxBytesForLevelBase(wbBytesU64 * uint64(maxWriteBufs))
	opts.SetTargetFileSizeBase(64 * 1024 * 1024) // 64 MB SST files
	opts.SetNumLevels(7)                         // L0..L6; L6 holds ~350 GB
	opts.SetLevelCompactionDynamicLevelBytes(true)

	// L0 → L1 compaction fires at 4 files (default).  Slow down / stop writes
	// only at much higher thresholds to allow sustained ingest.
	opts.SetLevel0FileNumCompactionTrigger(4)
	opts.SetLevel0SlowdownWritesTrigger(20)
	opts.SetLevel0StopWritesTrigger(36)

	// ── Compression ───────────────────────────────────────────────────────────
	// LZ4 across all levels: fast decode path for reads, ~2× space saving.
	// This keeps 350 GB of raw data at around 150–180 GB on disk.
	opts.SetCompression(gorocksdb.LZ4Compression)

	// ── Background jobs ───────────────────────────────────────────────────────
	// Reserve 1 slot for flushing memtables; the rest for compaction.
	opts.SetMaxBackgroundFlushes(1)
	opts.SetMaxBackgroundCompactions(maxBGJobs - 1)

	// ── IO / file handling ────────────────────────────────────────────────────
	opts.SetMaxOpenFiles(-1)      // keep all SST files open; raise OS ulimit
	opts.SetBytesPerSync(1 << 20) // 1 MB OS-level sync interval

	// ── Open database ─────────────────────────────────────────────────────────
	db, err := gorocksdb.OpenDb(opts, dataDir)
	if err != nil {
		return nil, fmt.Errorf("store: open rocksdb at %q: %w", dataDir, err)
	}

	log.Printf("[store] opened %q  default_ttl_seconds=%d  block_cache=%dMB  write_buf=%dMB×%d  bg=%d",
		dataDir, defaultTTLSeconds, blockCacheMB, writeBufferMB, maxWriteBufs, maxBGJobs)

	// WAL sync is off by default (good for throughput); explicit for clarity.
	wo := gorocksdb.NewDefaultWriteOptions()
	wo.SetSync(false)

	return &Store{
		db:                db,
		writeOpts:         wo,
		readOpts:          gorocksdb.NewDefaultReadOptions(),
		defaultTTLSeconds: defaultTTLSeconds,
	}, nil
}

// Close releases all RocksDB resources.
func (s *Store) Close() {
	s.db.Close()
}

// ─── Single-key operations ───────────────────────────────────────────────────

// Put writes a single key-value pair.
func (s *Store) Put(key, value string) error {
	encoded := encodeValueWithTTL(value, s.defaultTTLSeconds)
	if err := s.db.Put(s.writeOpts, []byte(key), []byte(encoded)); err != nil {
		return fmt.Errorf("store: put %q: %w", key, err)
	}
	return nil
}

// Get retrieves the value for key.  Returns ("", ErrNotFound) when the key
// does not exist.
func (s *Store) Get(key string) (string, error) {
	val, err := s.db.Get(s.readOpts, []byte(key))
	if err != nil {
		return "", fmt.Errorf("store: get %q: %w", key, err)
	}
	defer val.Free()

	if !val.Exists() {
		return "", ErrNotFound
	}

	decoded, expired := decodeTTLValue(string(val.Data()))
	if expired {
		_ = s.Delete(key)
		return "", ErrNotFound
	}

	return decoded, nil
}

// Delete removes key from the database.
func (s *Store) Delete(key string) error {
	if err := s.db.Delete(s.writeOpts, []byte(key)); err != nil {
		return fmt.Errorf("store: delete %q: %w", key, err)
	}
	return nil
}

// ─── Batch operations ────────────────────────────────────────────────────────

// BatchItem is a single entry in a batch write.
type BatchItem struct {
	Key   string
	Value string
}

// BatchPut writes multiple key-value pairs atomically.
// Items with empty keys are silently skipped.
func (s *Store) BatchPut(items []BatchItem) (int, error) {
	batch := gorocksdb.NewWriteBatch()
	defer batch.Destroy()

	written := 0
	for _, item := range items {
		if item.Key == "" {
			continue
		}
		encoded := encodeValueWithTTL(item.Value, s.defaultTTLSeconds)
		batch.Put([]byte(item.Key), []byte(encoded))
		written++
	}

	if err := s.db.Write(s.writeOpts, batch); err != nil {
		return 0, fmt.Errorf("store: batch put: %w", err)
	}
	return written, nil
}

// ─── Scan operations ─────────────────────────────────────────────────────────

// scanSafetyLimit is the maximum number of records returned by the full Scan
// method.  Loading billions of records into a single map would OOM the server.
// Use ScanPaginated for any serious iteration over a large dataset.
const scanSafetyLimit = 100_000

// Scan returns up to scanSafetyLimit key-value pairs from the database.
// WARNING: this method is intentionally capped — it must NOT be used for
// full iteration over a 350 GB shard.  Use ScanPaginated with cursor-based
// pagination instead.
func (s *Store) Scan() (map[string]string, error) {
	iterOpts := newIterReadOpts()
	defer iterOpts.Destroy()

	it := s.db.NewIterator(iterOpts)
	defer it.Close()

	result := make(map[string]string, min(scanSafetyLimit, 1024))
	count := 0

	for it.SeekToFirst(); it.Valid() && count < scanSafetyLimit; it.Next() {
		decoded, expired := decodeTTLValue(string(it.Value().Data()))
		if expired {
			continue
		}
		result[string(it.Key().Data())] = decoded
		count++
	}

	if count == scanSafetyLimit && it.Valid() {
		log.Printf("[store] WARN scan: returning only first %d records; use scan_paginated for full iteration", scanSafetyLimit)
	}

	if err := it.Err(); err != nil {
		return nil, fmt.Errorf("store: scan iterator: %w", err)
	}
	return result, nil
}

// ScanPage is the result of a single paginated scan request.
type ScanPage struct {
	Data       map[string]string
	NextCursor string
	HasMore    bool
	Count      int
}

// ScanPaginated returns up to limit keys starting after cursor.
// Pass an empty cursor to start from the beginning.
func (s *Store) ScanPaginated(cursor string, limit int) (*ScanPage, error) {
	if limit <= 0 {
		limit = 1_000
	}
	if limit > 50_000 {
		limit = 50_000
	}

	iterOpts := newIterReadOpts()
	defer iterOpts.Destroy()

	it := s.db.NewIterator(iterOpts)
	defer it.Close()

	if cursor != "" {
		it.Seek([]byte(cursor))
		// Advance past the cursor key itself
		if it.Valid() && string(it.Key().Data()) == cursor {
			it.Next()
		}
	} else {
		it.SeekToFirst()
	}

	page := &ScanPage{Data: make(map[string]string)}

	for ; it.Valid() && page.Count < limit; it.Next() {
		key := string(it.Key().Data())
		decoded, expired := decodeTTLValue(string(it.Value().Data()))
		if expired {
			continue
		}
		page.Data[key] = decoded
		page.Count++
		page.NextCursor = key
	}

	if it.Valid() {
		page.HasMore = true
	}

	if err := it.Err(); err != nil {
		return nil, fmt.Errorf("store: paginated scan iterator: %w", err)
	}
	return page, nil
}

// ─── Range query ─────────────────────────────────────────────────────────────

// RangeQuery returns all Metadata records for refID whose timestamp falls
// within [startTime, endTime].  Pass 0 / MaxInt64 to omit either bound.
func (s *Store) RangeQuery(refID string, startTime, endTime int64) ([]Metadata, error) {
	iterOpts := newIterReadOpts()
	defer iterOpts.Destroy()

	it := s.db.NewIterator(iterOpts)
	defer it.Close()

	prefix := "ref:" + refID + ":"
	var results []Metadata

	for it.Seek([]byte(prefix)); it.Valid(); it.Next() {
		key := string(it.Key().Data())
		if !strings.HasPrefix(key, prefix) {
			break
		}

		parts := strings.Split(key, ":")
		if len(parts) < 4 {
			continue
		}

		timestamp := parseInt64(parts[3])
		if timestamp < startTime || timestamp > endTime {
			continue
		}

		decoded, expired := decodeTTLValue(string(it.Value().Data()))
		if expired {
			continue
		}

		s3Path, startByte, endByte, ok := parseMetadataValue(decoded, key)
		if !ok {
			continue
		}

		results = append(results, Metadata{
			RefID:     refID,
			S3Path:    s3Path,
			StartByte: startByte,
			EndByte:   endByte,
			Timestamp: timestamp,
		})
	}

	if err := it.Err(); err != nil {
		return nil, fmt.Errorf("store: range query iterator: %w", err)
	}
	return results, nil
}

// ─── Sentinel errors ─────────────────────────────────────────────────────────

// ErrNotFound is returned by Get when the requested key does not exist.
var ErrNotFound = fmt.Errorf("store: key not found")

// ─── Internal helpers ────────────────────────────────────────────────────────

// newIterReadOpts returns read options suitable for full-scan and range-scan
// iterators.  Key behaviours:
//   - FillCache=false: scan data does not evict hot point-lookup data from the
//     block cache.
//   - ReadaheadSize=2 MB: OS read-ahead for sequential SST file access, giving
//     a large throughput improvement when iterating across hundreds of 64 MB
//     SST files in a 350 GB database.
func newIterReadOpts() *gorocksdb.ReadOptions {
	opts := gorocksdb.NewDefaultReadOptions()
	opts.SetFillCache(false)
	opts.SetReadaheadSize(2 * 1024 * 1024) // 2 MB prefetch for sequential SST reads
	return opts
}

// parseInt64 parses s as a base-10 int64, returning 0 on failure.
func parseInt64(s string) int64 {
	if s == "" {
		return 0
	}
	var v int64
	fmt.Sscanf(s, "%d", &v)
	return v
}

// parseMetadataValue decodes the pipe-delimited value stored under a ref: key.
//
// Supported formats:
//
//	"<s3path>|<startByte>|<endByte>"          (3 parts)
//	"<s3prefix>|<s3suffix>|<startByte>|<endByte>"  (4 parts – path contains a pipe)
func parseMetadataValue(value, key string) (s3Path string, startByte, endByte int64, ok bool) {
	parts := strings.Split(value, "|")

	switch len(parts) {
	case 4:
		s3Path = parts[0] + "|" + parts[1]
		startByte = parseInt64(parts[2])
		endByte = parseInt64(parts[3])
		ok = true
	case 3:
		s3Path = parts[0]
		startByte = parseInt64(parts[1])
		endByte = parseInt64(parts[2])
		ok = true
	default:
		log.Printf("[store] unrecognised value format for key %q: %q", key, value)
	}
	return
}

const ttlValuePrefix = "__ttl_v1__:"

// encodeValueWithTTL wraps values in a versioned envelope so TTL expiry can be
// applied consistently across all read paths while preserving raw-value support.
func encodeValueWithTTL(value string, ttlSeconds int64) string {
	if ttlSeconds <= 0 {
		ttlSeconds = 15_552_000 // 6 months (180 days)
	}

	expiresAtUnix := time.Now().Unix() + ttlSeconds
	b64 := base64.StdEncoding.EncodeToString([]byte(value))
	return fmt.Sprintf("%s%d:%s", ttlValuePrefix, expiresAtUnix, b64)
}

// decodeTTLValue returns (decodedValue, isExpired). Values without the TTL
// envelope are treated as legacy, non-expiring values.
func decodeTTLValue(raw string) (string, bool) {
	if !strings.HasPrefix(raw, ttlValuePrefix) {
		return raw, false
	}

	payload := strings.TrimPrefix(raw, ttlValuePrefix)
	parts := strings.SplitN(payload, ":", 2)
	if len(parts) != 2 {
		return raw, false
	}

	expiresAtUnix, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return raw, false
	}

	if time.Now().Unix() >= expiresAtUnix {
		return "", true
	}

	decoded, err := base64.StdEncoding.DecodeString(parts[1])
	if err != nil {
		return raw, false
	}

	return string(decoded), false
}
