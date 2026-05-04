// Package admin hosts the operator-facing HTTP server: dynamic database
// membership, queue depths, health, and metrics. It runs on a separate
// listener from ingress so it can be firewalled independently
// (see docs/INTERFACES.md §3).
package admin

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/yurizf/adb-switcher/internal/queue"
	"github.com/yurizf/adb-switcher/internal/registry"
)

// Server is the admin HTTP server.
type Server struct {
	addr     string
	q        queue.Queue
	registry registry.Registry
	srv      *http.Server
	ready    func() bool

	mu       sync.Mutex
	listener net.Listener
}

// New constructs an admin server. ready is invoked by /readyz and should
// return true when the switcher is able to accept traffic.
func New(addr string, q queue.Queue, reg registry.Registry, ready func() bool) *Server {
	return &Server{addr: addr, q: q, registry: reg, ready: ready}
}

// Addr returns the listener's effective address (host:port). Returns the
// empty string until Start has bound the listener.
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

// Start begins serving.
func (s *Server) Start(_ context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /readyz", s.handleReadyz)
	mux.HandleFunc("GET /admin/queues", s.handleQueues)
	mux.HandleFunc("GET /admin/databases", s.handleListDBs)
	mux.HandleFunc("POST /admin/databases", s.handleAddDB)
	mux.HandleFunc("DELETE /admin/databases/{name}", s.handleRemoveDB)
	mux.HandleFunc("GET /admin/stats", s.handleStats)

	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.listener = ln
	s.srv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	s.mu.Unlock()

	if err := s.srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// Stop performs a graceful shutdown bounded by ctx.
func (s *Server) Stop(ctx context.Context) error {
	s.mu.Lock()
	srv := s.srv
	s.mu.Unlock()
	if srv == nil {
		return nil
	}
	return srv.Shutdown(ctx)
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("OK"))
}

func (s *Server) handleReadyz(w http.ResponseWriter, _ *http.Request) {
	if s.ready != nil && s.ready() {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("READY"))
		return
	}
	http.Error(w, "not ready", http.StatusServiceUnavailable)
}

func (s *Server) handleQueues(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"depths": s.q.Depths()})
}

func (s *Server) handleListDBs(w http.ResponseWriter, _ *http.Request) {
	dbs := s.registry.List()
	out := make([]map[string]any, 0, len(dbs))
	for _, db := range dbs {
		out = append(out, map[string]any{
			"name":              db.Name(),
			"status":            db.Status(),
			"in_flight_queries": db.InFlight(),
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"databases": out})
}

func (s *Server) handleAddDB(w http.ResponseWriter, _ *http.Request) {
	// Body parsing + registry.Add wiring lands in the admin milestone.
	writeJSON(w, http.StatusNotImplemented, map[string]string{"error": "not_implemented"})
}

func (s *Server) handleRemoveDB(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusNotImplemented, map[string]string{"error": "not_implemented"})
}

func (s *Server) handleStats(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"uptime_seconds": 0})
}

func writeJSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}
