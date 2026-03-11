// Package httpserver wires the HTTP mux and implements every HTTP handler.
// All handlers delegate storage to the injected *store.Store; none of them
// import gorocksdb directly.
package httpserver

import (
	"encoding/json"
	"io"
	"log"
	"net/http"
	"strconv"

	"rocksdb-server/internal/store"
)

// ─── Request / Response types ────────────────────────────────────────────────

type putRequest struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type getRequest struct {
	Key       string `json:"key"`
	RefID     string `json:"ref_id"`
	StartTime string `json:"start_time"`
	EndTime   string `json:"end_time"`
}

type deleteRequest struct {
	Key string `json:"key"`
}

type response struct {
	Status  string `json:"status"`
	Message string `json:"message,omitempty"`
	Value   string `json:"value,omitempty"`
}

type metadataResponse struct {
	RefID     string `json:"ref_id"`
	S3Path    string `json:"s3_path"`
	StartByte int64  `json:"start_byte"`
	EndByte   int64  `json:"end_byte"`
	Timestamp int64  `json:"timestamp"`
}

type scanPageResponse struct {
	Data       map[string]string `json:"data"`
	NextCursor string            `json:"next_cursor"`
	HasMore    bool              `json:"has_more"`
	Count      int               `json:"count"`
}

// ─── Server ──────────────────────────────────────────────────────────────────

// Server holds the dependencies for all HTTP handlers.
type Server struct {
	store *store.Store
}

// New returns a configured HTTP server.
func New(s *store.Store) *Server {
	return &Server{store: s}
}

// Handler registers all routes and returns the http.Handler to pass to
// http.ListenAndServe.
func (srv *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/put", srv.handlePut)
	mux.HandleFunc("/batch_put", srv.handleBatchPut)
	mux.HandleFunc("/get", srv.handleGet)
	mux.HandleFunc("/delete", srv.handleDelete)
	mux.HandleFunc("/scan", srv.handleScan)
	mux.HandleFunc("/scan_paginated", srv.handleScanPaginated)
	mux.HandleFunc("/ping", srv.handlePing)
	mux.HandleFunc("/health", srv.handleHealth)
	return mux
}

// ─── Handlers ────────────────────────────────────────────────────────────────

func (srv *Server) handlePut(w http.ResponseWriter, r *http.Request) {
	if !allowMethods(w, r, http.MethodPut, http.MethodPost) {
		return
	}

	var req putRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.Key == "" {
		writeError(w, http.StatusBadRequest, "key is required")
		return
	}

	if err := srv.store.Put(req.Key, req.Value); err != nil {
		log.Printf("[http] PUT error: %v", err)
		writeError(w, http.StatusInternalServerError, "write failed")
		return
	}

	log.Printf("[http] PUT key=%q", req.Key)
	writeOK(w, "")
}

func (srv *Server) handleBatchPut(w http.ResponseWriter, r *http.Request) {
	if !allowMethods(w, r, http.MethodPost) {
		return
	}

	var reqs []putRequest
	if !decodeJSON(w, r, &reqs) {
		return
	}
	if len(reqs) == 0 {
		writeError(w, http.StatusBadRequest, "empty batch")
		return
	}

	items := make([]store.BatchItem, len(reqs))
	for i, r := range reqs {
		items[i] = store.BatchItem{Key: r.Key, Value: r.Value}
	}

	n, err := srv.store.BatchPut(items)
	if err != nil {
		log.Printf("[http] BATCH_PUT error: %v", err)
		writeError(w, http.StatusInternalServerError, "batch write failed")
		return
	}

	log.Printf("[http] BATCH_PUT %d keys", n)
	writeOK(w, "")
}

func (srv *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	if !allowMethods(w, r, http.MethodGet, http.MethodPost) {
		return
	}

	var req getRequest

	if r.Method == http.MethodGet {
		q := r.URL.Query()
		req.Key = q.Get("key")
		req.RefID = q.Get("ref_id")
		req.StartTime = q.Get("start_time")
		req.EndTime = q.Get("end_time")
	} else {
		if !decodeJSON(w, r, &req) {
			return
		}
	}

	// Range query path
	if req.RefID != "" {
		srv.handleRangeQuery(w, req)
		return
	}

	if req.Key == "" {
		writeError(w, http.StatusBadRequest, "key or ref_id is required")
		return
	}

	val, err := srv.store.Get(req.Key)
	if err == store.ErrNotFound {
		writeError(w, http.StatusNotFound, "key not found")
		return
	}
	if err != nil {
		log.Printf("[http] GET error: %v", err)
		writeError(w, http.StatusInternalServerError, "read failed")
		return
	}

	log.Printf("[http] GET key=%q", req.Key)
	writeOK(w, val)
}

func (srv *Server) handleRangeQuery(w http.ResponseWriter, req getRequest) {
	startTime := parseTimeParam(req.StartTime, 0)
	endTime := parseTimeParam(req.EndTime, 9_999_999_999)

	log.Printf("[http] RANGE_QUERY ref_id=%q start=%d end=%d", req.RefID, startTime, endTime)

	results, err := srv.store.RangeQuery(req.RefID, startTime, endTime)
	if err != nil {
		log.Printf("[http] RANGE_QUERY error: %v", err)
		writeError(w, http.StatusInternalServerError, "range query failed")
		return
	}

	out := make([]metadataResponse, len(results))
	for i, m := range results {
		out[i] = metadataResponse{
			RefID:     m.RefID,
			S3Path:    m.S3Path,
			StartByte: m.StartByte,
			EndByte:   m.EndByte,
			Timestamp: m.Timestamp,
		}
	}

	log.Printf("[http] RANGE_QUERY found %d results", len(out))
	writeJSON(w, http.StatusOK, out)
}

func (srv *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	if !allowMethods(w, r, http.MethodDelete, http.MethodPost) {
		return
	}

	var key string

	if r.Method == http.MethodDelete {
		key = r.URL.Query().Get("key")
	} else {
		var req deleteRequest
		if !decodeJSON(w, r, &req) {
			return
		}
		key = req.Key
	}

	if key == "" {
		writeError(w, http.StatusBadRequest, "key is required")
		return
	}

	if err := srv.store.Delete(key); err != nil {
		log.Printf("[http] DELETE error: %v", err)
		writeError(w, http.StatusInternalServerError, "delete failed")
		return
	}

	log.Printf("[http] DELETE key=%q", key)
	writeOK(w, "")
}

func (srv *Server) handleScan(w http.ResponseWriter, r *http.Request) {
	if !allowMethods(w, r, http.MethodGet) {
		return
	}

	log.Printf("[http] SCAN starting full scan…")

	data, err := srv.store.Scan()
	if err != nil {
		log.Printf("[http] SCAN error: %v", err)
		writeError(w, http.StatusInternalServerError, "scan failed")
		return
	}

	log.Printf("[http] SCAN complete – %d keys", len(data))
	writeJSON(w, http.StatusOK, data)
}

func (srv *Server) handleScanPaginated(w http.ResponseWriter, r *http.Request) {
	if !allowMethods(w, r, http.MethodGet) {
		return
	}

	limit := 1_000
	if l := r.URL.Query().Get("limit"); l != "" {
		if n, err := strconv.Atoi(l); err == nil && n > 0 {
			limit = n
		}
	}
	cursor := r.URL.Query().Get("cursor")

	log.Printf("[http] SCAN_PAGINATED limit=%d cursor=%q", limit, cursor)

	page, err := srv.store.ScanPaginated(cursor, limit)
	if err != nil {
		log.Printf("[http] SCAN_PAGINATED error: %v", err)
		writeError(w, http.StatusInternalServerError, "paginated scan failed")
		return
	}

	log.Printf("[http] SCAN_PAGINATED returned %d keys hasMore=%v", page.Count, page.HasMore)

	writeJSON(w, http.StatusOK, scanPageResponse{
		Data:       page.Data,
		NextCursor: page.NextCursor,
		HasMore:    page.HasMore,
		Count:      page.Count,
	})
}

func (srv *Server) handlePing(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, response{Status: "PONG"})
}

func (srv *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, response{Status: "healthy"})
}

// ─── Response helpers ────────────────────────────────────────────────────────

func writeOK(w http.ResponseWriter, value string) {
	writeJSON(w, http.StatusOK, response{Status: "OK", Value: value})
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, response{Status: "error", Message: msg})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("[http] encode response: %v", err)
	}
}

// ─── Request helpers ─────────────────────────────────────────────────────────

// allowMethods checks the request method and writes 405 if it is not allowed.
func allowMethods(w http.ResponseWriter, r *http.Request, methods ...string) bool {
	for _, m := range methods {
		if r.Method == m {
			return true
		}
	}
	writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	return false
}

// decodeJSON reads and decodes the request body into v.
func decodeJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "failed to read request body")
		return false
	}
	defer r.Body.Close()

	if err := json.Unmarshal(body, v); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return false
	}
	return true
}

// parseTimeParam converts a string timestamp to int64, returning def on failure.
func parseTimeParam(s string, def int64) int64 {
	if s == "" {
		return def
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return def
	}
	return v
}