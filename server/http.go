package server

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"mini-db/raftnode"
	"mini-db/store"
)

// Server exposes a Store over HTTP JSON endpoints.
type Server struct {
	store store.Store
	mux   *http.ServeMux
}

// New creates an HTTP Server backed by s.
func New(s store.Store) *Server {
	srv := &Server{
		store: s,
		mux:   http.NewServeMux(),
	}
	srv.mux.HandleFunc("/healthz", srv.handleHealth)
	srv.mux.HandleFunc("/kv/", srv.handleKV)
	return srv
}

// Handler returns the http.Handler for this server.
func (s *Server) Handler() http.Handler {
	return s.mux
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleKV(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/kv/")

	// GET /kv/ or GET /kv/?prefix=... lists matching keys.
	if key == "" && r.Method == http.MethodGet {
		prefix := r.URL.Query().Get("prefix")
		writeJSON(w, http.StatusOK, map[string]any{
			"kvs": s.store.Prefix(prefix),
		})
		return
	}

	if key == "" {
		writeError(w, http.StatusBadRequest, "key must not be empty")
		return
	}

	switch r.Method {
	case http.MethodGet:
		val, ok := s.store.Get(key)
		if !ok {
			writeError(w, http.StatusNotFound, "key not found")
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{
			"key":   key,
			"value": val,
		})

	case http.MethodPut:
		var req struct {
			Value string `json:"value"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeError(w, http.StatusBadRequest, "invalid JSON body, expected {\"value\": \"...\"}")
			return
		}
		if err := s.store.Put(key, req.Value); err != nil {
			writeStoreError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{
			"key":   key,
			"value": req.Value,
		})

	case http.MethodDelete:
		deleted, err := s.store.Delete(key)
		if err != nil {
			writeStoreError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"key":     key,
			"deleted": deleted,
		})

	default:
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func writeStoreError(w http.ResponseWriter, err error) {
	if errors.Is(err, raftnode.ErrNoLeader) || errors.Is(err, raftnode.ErrStopped) {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	writeError(w, http.StatusInternalServerError, err.Error())
}
