// Package store wraps RocksDB and exposes typed methods for every operation
// the server needs.  All callers import this package; none of them touch
// gorocksdb directly.
package store

import (
	"fmt"
	"log"
	"os"
	"strings"

	"github.com/tecbot/gorocksdb"
)

// Store is a thread-safe wrapper around a RocksDB instance.
type Store struct {
	db        *gorocksdb.DB
	writeOpts *gorocksdb.WriteOptions
	readOpts  *gorocksdb.ReadOptions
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
// RocksDB database at dataDir.
func Open(dataDir string) (*Store, error) {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, fmt.Errorf("store: create data dir %q: %w", dataDir, err)
	}

	opts := gorocksdb.NewDefaultOptions()
	opts.SetCreateIfMissing(true)

	db, err := gorocksdb.OpenDb(opts, dataDir)
	if err != nil {
		return nil, fmt.Errorf("store: open rocksdb at %q: %w", dataDir, err)
	}

	return &Store{
		db:        db,
		writeOpts: gorocksdb.NewDefaultWriteOptions(),
		readOpts:  gorocksdb.NewDefaultReadOptions(),
	}, nil
}

// Close releases all RocksDB resources.
func (s *Store) Close() {
	s.db.Close()
}

// ─── Single-key operations ───────────────────────────────────────────────────

// Put writes a single key-value pair.
func (s *Store) Put(key, value string) error {
	if err := s.db.Put(s.writeOpts, []byte(key), []byte(value)); err != nil {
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
	return string(val.Data()), nil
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
		batch.Put([]byte(item.Key), []byte(item.Value))
		written++
	}

	if err := s.db.Write(s.writeOpts, batch); err != nil {
		return 0, fmt.Errorf("store: batch put: %w", err)
	}
	return written, nil
}

// ─── Scan operations ─────────────────────────────────────────────────────────

// Scan returns every key-value pair in the database.
// Use ScanPaginated for large databases.
func (s *Store) Scan() (map[string]string, error) {
	iterOpts := newIterReadOpts()
	defer iterOpts.Destroy()

	it := s.db.NewIterator(iterOpts)
	defer it.Close()

	result := make(map[string]string)
	count := 0

	for it.SeekToFirst(); it.Valid(); it.Next() {
		result[string(it.Key().Data())] = string(it.Value().Data())
		count++
		if count%10_000 == 0 {
			log.Printf("[store] scan: processed %d keys…", count)
		}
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
	if limit > 10_000 {
		limit = 10_000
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
		page.Data[key] = string(it.Value().Data())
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

		s3Path, startByte, endByte, ok := parseMetadataValue(string(it.Value().Data()), key)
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

// newIterReadOpts returns read options suitable for full-scan iterators.
func newIterReadOpts() *gorocksdb.ReadOptions {
	opts := gorocksdb.NewDefaultReadOptions()
	opts.SetFillCache(false)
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