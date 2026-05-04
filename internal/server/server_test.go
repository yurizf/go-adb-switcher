// End-to-end integration tests for the composition root.
//
// These tests stand up a real *Server with the in-memory backend, a stub
// engine (so we don't need a live database), and an httptest.Server as
// the client's callback target. They exercise the full M2 path:
//
//	ingress  →  queue  →  dispatcher  →  engine (stub)  →  outbox
//	         →  sender →  HTTP POST → httptest callback target
//
// The "real engine" path is unit-tested in internal/engine_test.go; here
// we focus on wiring, lifecycle, and shutdown.
package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/yurizf/adb-switcher/internal/config"
	"github.com/yurizf/adb-switcher/internal/engine"
	"github.com/yurizf/adb-switcher/internal/queue"
	"github.com/yurizf/adb-switcher/internal/server"
	"github.com/yurizf/adb-switcher/internal/task"
)

// ----------------------------------------------------------------------
// Stub engine that synthesizes a result per task and Acks the lease.
// ----------------------------------------------------------------------

type stubEngine struct {
	name string
	calls chan *task.Task

	mu       sync.Mutex
	respond  func(t *task.Task) *task.Result
	stopped  bool
	stopOnce sync.Once
	stop     chan struct{}
	in       chan queue.Lease
	wg       sync.WaitGroup
}

func newStubEngine(name string, respond func(t *task.Task) *task.Result) *stubEngine {
	if respond == nil {
		respond = func(t *task.Task) *task.Result {
			val := "ok"
			return &task.Result{
				QueryUID: t.QueryUID,
				Status:   task.StatusOK,
				Database: t.DatabaseHint,
				Columns:  []string{"echo"},
				Rows:     [][]*string{{&val}},
				Labels:   t.Labels,
			}
		}
	}
	return &stubEngine{
		name:    name,
		respond: respond,
		stop:    make(chan struct{}),
		in:      make(chan queue.Lease, 64),
		calls:   make(chan *task.Task, 64),
	}
}

func (e *stubEngine) Submit(ctx context.Context, lease queue.Lease) error {
	e.mu.Lock()
	stopped := e.stopped
	e.mu.Unlock()
	if stopped {
		return engine.ErrShuttingDown
	}
	select {
	case e.in <- lease:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-e.stop:
		return engine.ErrShuttingDown
	}
}

func (e *stubEngine) Run(ctx context.Context) error {
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		for {
			select {
			case <-e.stop:
				return
			case lease, ok := <-e.in:
				if !ok {
					return
				}
				t := lease.Task()
				_ = lease.Ack(context.Background(), e.respond(t))
				// Notify AFTER Ack so test code that reads `calls` can
				// trust the result is already in the outbox.
				select {
				case e.calls <- t:
				default:
				}
			}
		}
	}()

	<-ctx.Done()
	e.mu.Lock()
	e.stopped = true
	e.mu.Unlock()
	e.stopOnce.Do(func() { close(e.stop) })
	e.wg.Wait()

	close(e.in)
	for lease := range e.in {
		_ = lease.Nack(context.Background(), "stub engine shutting down")
	}
	return nil
}

// ----------------------------------------------------------------------
// Test harness
// ----------------------------------------------------------------------

type harness struct {
	t              *testing.T
	srv            *server.Server
	cancel         context.CancelFunc
	runDone        chan error
	callbackSrv    *httptest.Server
	callbackHits   chan task.Result
	ingressBaseURL string
}

func newHarness(t *testing.T, eng engine.Engine, dbName string) *harness {
	t.Helper()

	cfg := config.Defaults()
	cfg.Server.IngressAddr = "127.0.0.1:0"
	cfg.Server.AdminAddr = "127.0.0.1:0"
	cfg.Server.ShutdownGraceSeconds = 5
	cfg.Callback.RequestTimeoutSeconds = 2
	cfg.Callback.MaxConcurrentDeliveries = 4
	cfg.Databases = nil // engines come in via RegisterEngine

	hits := make(chan task.Result, 16)
	cb := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var res task.Result
		body, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(body, &res); err != nil {
			t.Errorf("callback target: bad json: %v body=%q", err, body)
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		hits <- res
		w.WriteHeader(http.StatusOK)
	}))

	srv, err := server.New(&cfg, server.Hooks{})
	if err != nil {
		cb.Close()
		t.Fatalf("server.New: %v", err)
	}
	if eng != nil {
		srv.RegisterEngine(dbName, eng)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- srv.Run(ctx) }()

	if err := waitForAddr(srv.IngressServer().Addr, 2*time.Second); err != nil {
		cancel()
		<-runDone
		cb.Close()
		t.Fatalf("ingress never bound: %v", err)
	}

	return &harness{
		t:              t,
		srv:            srv,
		cancel:         cancel,
		runDone:        runDone,
		callbackSrv:    cb,
		callbackHits:   hits,
		ingressBaseURL: "http://" + srv.IngressServer().Addr(),
	}
}

func (h *harness) close() {
	h.cancel()
	select {
	case err := <-h.runDone:
		if err != nil {
			h.t.Errorf("server.Run returned error: %v", err)
		}
	case <-time.After(10 * time.Second):
		h.t.Fatal("server.Run did not exit within 10s of cancel")
	}
	h.callbackSrv.Close()
}

func (h *harness) submit(env map[string]any) (int, map[string]any) {
	h.t.Helper()
	body, _ := json.Marshal(env)
	resp, err := http.Post(h.ingressBaseURL+"/v1/tasks", "application/json", bytes.NewReader(body))
	if err != nil {
		h.t.Fatalf("POST /v1/tasks: %v", err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func (h *harness) waitForCallback(d time.Duration) task.Result {
	h.t.Helper()
	select {
	case r := <-h.callbackHits:
		return r
	case <-time.After(d):
		h.t.Fatalf("no callback received within %s", d)
		return task.Result{}
	}
}

func waitForAddr(get func() string, d time.Duration) error {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if addr := get(); addr != "" {
			return nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	return errors.New("timeout")
}

// ----------------------------------------------------------------------
// Tests
// ----------------------------------------------------------------------

func TestEndToEnd_HappyPath(t *testing.T) {
	t.Parallel()
	eng := newStubEngine("primary", nil)
	h := newHarness(t, eng, "primary")
	defer h.close()

	status, body := h.submit(map[string]any{
		"query_uid":     "uid-happy-1",
		"callback_url":  h.callbackSrv.URL,
		"client_id":     "test-client",
		"sql":           "SELECT 1",
		"priority":      7,
		"database_hint": "primary",
		"labels":        map[string]string{"trace_id": "trace-happy"},
	})
	if status != http.StatusAccepted {
		t.Fatalf("ingress status = %d body=%v, want 202", status, body)
	}
	if got, _ := body["status"].(string); got != "queued" {
		t.Fatalf("body status = %q, want queued", got)
	}

	res := h.waitForCallback(3 * time.Second)
	if res.QueryUID != "uid-happy-1" {
		t.Fatalf("callback query_uid = %q, want uid-happy-1", res.QueryUID)
	}
	if res.Status != task.StatusOK {
		t.Fatalf("status = %q, want ok", res.Status)
	}
	if res.Database != "primary" {
		t.Fatalf("database = %q, want primary", res.Database)
	}
	if got, ok := res.Labels["trace_id"]; !ok || got != "trace-happy" {
		t.Fatalf("labels = %v, want trace_id=trace-happy", res.Labels)
	}
}

func TestEndToEnd_RoutingFailed_StillCallsBack(t *testing.T) {
	t.Parallel()
	// No engine for "missing" — dispatcher must synthesize a routing_failed
	// result that goes through the outbox.
	eng := newStubEngine("primary", nil)
	h := newHarness(t, eng, "primary")
	defer h.close()

	status, _ := h.submit(map[string]any{
		"query_uid":     "uid-route-1",
		"callback_url":  h.callbackSrv.URL,
		"client_id":     "test-client-2",
		"sql":           "SELECT 1",
		"priority":      5,
		"database_hint": "missing",
	})
	if status != http.StatusAccepted {
		t.Fatalf("ingress status = %d, want 202", status)
	}

	res := h.waitForCallback(3 * time.Second)
	if res.Status != task.StatusRoutingFailed {
		t.Fatalf("status = %q, want routing_failed", res.Status)
	}
	if res.Error == nil || res.Error.Code != "unknown_database" {
		t.Fatalf("error = %+v, want code unknown_database", res.Error)
	}
	if res.Database != "missing" {
		t.Fatalf("database = %q, want missing (echo of database_hint)", res.Database)
	}
}

func TestEndToEnd_DuplicateRejected409(t *testing.T) {
	t.Parallel()
	// Block the engine so the first task can't drain before we resubmit.
	gate := make(chan struct{})
	eng := newStubEngine("primary", func(t *task.Task) *task.Result {
		<-gate
		val := "ok"
		return &task.Result{
			QueryUID: t.QueryUID,
			Status:   task.StatusOK,
			Database: t.DatabaseHint,
			Rows:     [][]*string{{&val}},
		}
	})
	h := newHarness(t, eng, "primary")
	defer h.close()
	defer close(gate)

	env := map[string]any{
		"query_uid":     "uid-dup-1",
		"callback_url":  h.callbackSrv.URL,
		"client_id":     "test-client-dup",
		"sql":           "SELECT 1",
		"priority":      5,
		"database_hint": "primary",
	}
	if status, _ := h.submit(env); status != http.StatusAccepted {
		t.Fatalf("first submit status = %d, want 202", status)
	}
	status, body := h.submit(env)
	if status != http.StatusConflict {
		t.Fatalf("dup submit status = %d body=%v, want 409", status, body)
	}
}

func TestEndToEnd_PerClientFIFO(t *testing.T) {
	t.Parallel()
	// Two priorities, same client. Engine blocks until the test releases
	// each task in turn so we can assert order. ADR-012: priority does
	// NOT preempt within a single client_id.
	type call struct {
		uid string
		pri int
	}
	releases := make(chan call, 8)
	executed := make(chan call, 8)
	eng := newStubEngine("primary", nil)
	eng.respond = func(t *task.Task) *task.Result {
		executed <- call{t.QueryUID, int(t.Priority)}
		<-releases
		val := "ok"
		return &task.Result{
			QueryUID: t.QueryUID,
			Status:   task.StatusOK,
			Database: t.DatabaseHint,
			Rows:     [][]*string{{&val}},
		}
	}
	h := newHarness(t, eng, "primary")
	defer func() {
		close(releases)
		h.close()
	}()

	// Submit low-priority first, then high-priority. Same client_id.
	for _, c := range []call{{"uid-A", 2}, {"uid-B", 9}} {
		st, _ := h.submit(map[string]any{
			"query_uid":     c.uid,
			"callback_url":  h.callbackSrv.URL,
			"client_id":     "ordered-client",
			"sql":           "SELECT 1",
			"priority":      c.pri,
			"database_hint": "primary",
		})
		if st != http.StatusAccepted {
			t.Fatalf("submit %s status = %d", c.uid, st)
		}
	}

	// First execution must be uid-A even though uid-B is higher priority.
	first := <-executed
	if first.uid != "uid-A" {
		t.Fatalf("first executed = %q (pri=%d); want uid-A (lower priority but submitted first within client_id)", first.uid, first.pri)
	}
	releases <- call{} // release uid-A
	_ = h.waitForCallback(3 * time.Second)

	second := <-executed
	if second.uid != "uid-B" {
		t.Fatalf("second executed = %q; want uid-B", second.uid)
	}
	releases <- call{}
	_ = h.waitForCallback(3 * time.Second)
}

func TestEndToEnd_ShutdownDrainsOutbox(t *testing.T) {
	t.Parallel()
	// Slow callback target so a delivery is in flight at shutdown.
	delivered := make(chan task.Result, 4)
	cb := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var res task.Result
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &res)
		// Simulate slow consumer for the first request only.
		time.Sleep(150 * time.Millisecond)
		delivered <- res
		w.WriteHeader(http.StatusOK)
	}))
	defer cb.Close()

	cfg := config.Defaults()
	cfg.Server.IngressAddr = "127.0.0.1:0"
	cfg.Server.AdminAddr = "127.0.0.1:0"
	cfg.Server.ShutdownGraceSeconds = 5
	cfg.Callback.RequestTimeoutSeconds = 2
	cfg.Callback.MaxConcurrentDeliveries = 1

	eng := newStubEngine("primary", nil)
	srv, err := server.New(&cfg, server.Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	srv.RegisterEngine("primary", eng)

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- srv.Run(ctx) }()
	if err := waitForAddr(srv.IngressServer().Addr, 2*time.Second); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 3; i++ {
		body, _ := json.Marshal(map[string]any{
			"query_uid":     "uid-drain-" + strconv.Itoa(i),
			"callback_url":  cb.URL,
			"client_id":     "drain-client-" + strconv.Itoa(i),
			"sql":           "SELECT 1",
			"priority":      5,
			"database_hint": "primary",
		})
		resp, err := http.Post("http://"+srv.IngressServer().Addr()+"/v1/tasks",
			"application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
	}

	// Wait for all three to land in the outbox before initiating
	// shutdown. The drain semantic is "deliver everything that has
	// reached the outbox at SIGTERM time"; tasks still in the queue
	// are NOT covered (they would be re-claimed by another executor
	// in PG mode; in the inmem dev mode they are lost on shutdown).
	for i := 0; i < 3; i++ {
		select {
		case <-eng.calls:
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d/3 tasks reached the outbox before shutdown", i)
		}
	}

	// With grace = 5s and per-callback delay of 150ms × 3, all three
	// results must still get delivered.
	cancel()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("server.Run: %v", err)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("server.Run did not exit within 8s")
	}

	got := 0
loop:
	for {
		select {
		case <-delivered:
			got++
		default:
			break loop
		}
	}
	if got != 3 {
		t.Fatalf("delivered = %d, want 3 (outbox drain on shutdown)", got)
	}
}

func TestAdmin_HealthReadyAndQueueDepth(t *testing.T) {
	t.Parallel()
	eng := newStubEngine("primary", nil)
	h := newHarness(t, eng, "primary")
	defer h.close()

	if err := waitForAddr(h.srv.AdminServer().Addr, 2*time.Second); err != nil {
		t.Fatalf("admin never bound: %v", err)
	}
	adminBase := "http://" + h.srv.AdminServer().Addr()

	for _, ep := range []struct {
		path string
		body string
	}{
		{"/healthz", "OK"},
		{"/readyz", "READY"},
	} {
		resp, err := http.Get(adminBase + ep.path)
		if err != nil {
			t.Fatalf("GET %s: %v", ep.path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s status = %d body=%s", ep.path, resp.StatusCode, body)
		}
		if string(body) != ep.body {
			t.Fatalf("%s body = %q, want %q", ep.path, body, ep.body)
		}
	}

	resp, err := http.Get(adminBase + "/admin/queues")
	if err != nil {
		t.Fatalf("GET /admin/queues: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	var out struct {
		Depths map[string]int `json:"depths"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(out.Depths) != 10 {
		t.Fatalf("depths len = %d, want 10", len(out.Depths))
	}
}

// stubEngine must satisfy the engine.Engine seam used by the dispatcher.
var _ engine.Engine = (*stubEngine)(nil)
