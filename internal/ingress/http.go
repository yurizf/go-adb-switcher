// Package ingress hosts the HTTP server that accepts task submissions
// from clients. It validates the envelope, stamps the receive timestamp,
// and pushes onto the queue. It synchronously responds with 202 (queued),
// 4xx (rejected), or 503 (draining).
//
// See docs/INTERFACES.md §1 for the wire contract.
package ingress

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/yurizf/adb-switcher/internal/queue"
	"github.com/yurizf/adb-switcher/internal/task"
)

// Server is the ingress HTTP server.
type Server struct {
	addr string
	q    queue.Queue
	srv  *http.Server

	mu       sync.Mutex
	listener net.Listener
}

// New constructs an ingress server bound to addr. The actual listener is
// not opened until Start.
func New(addr string, q queue.Queue) *Server {
	return &Server{addr: addr, q: q}
}

// Addr returns the listener's effective address (host:port). Returns the
// empty string until Start has bound the listener. Tests that configure
// an ephemeral port via "127.0.0.1:0" use this to discover the actual
// port the kernel chose.
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

// Start begins serving. Returns when the listener fails or Stop is called.
// ctx is plumbed through but not consumed: graceful shutdown is the
// responsibility of the composition root, which calls Stop on its own
// shutdown context.
func (s *Server) Start(_ context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/tasks", s.handleSubmit)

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

func (s *Server) handleSubmit(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	var t task.Task
	if err := json.NewDecoder(r.Body).Decode(&t); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	if err := t.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	t.ApplyDefaults()
	t.ReceivedAt = time.Now().UTC()

	switch err := s.q.Push(r.Context(), &t); {
	case err == nil:
		writeJSON(w, http.StatusAccepted, map[string]string{
			"query_uid": t.QueryUID,
			"status":    "queued",
		})
	case errors.Is(err, queue.ErrDuplicate):
		writeError(w, http.StatusConflict, "duplicate", err.Error())
	case errors.Is(err, queue.ErrFull):
		writeError(w, http.StatusTooManyRequests, "queue_full", err.Error())
	case errors.Is(err, queue.ErrClosed):
		writeError(w, http.StatusServiceUnavailable, "draining", err.Error())
	default:
		writeError(w, http.StatusInternalServerError, "internal", err.Error())
	}
}

func writeJSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, code int, errCode, msg string) {
	writeJSON(w, code, map[string]any{
		"error": map[string]string{"code": errCode, "message": msg},
	})
}
