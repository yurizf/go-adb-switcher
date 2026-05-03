// Tests for the engine worker loop, SQL classifier, error mapping, row
// marshaling, and shutdown behavior.
//
// The "real" Executor used here is *sql.DB backed by a small in-test
// driver (testdrv below). Going through database/sql exercises the same
// code paths the production engine takes against pgx — including
// *sql.Rows, *sql.ColumnType.DatabaseTypeName, RawBytes scanning, etc.
package engine_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yurizf/adb-switcher/internal/engine"
	"github.com/yurizf/adb-switcher/internal/queue"
	"github.com/yurizf/adb-switcher/internal/task"
)

// ----------------------------------------------------------------------
// In-test database/sql driver
// ----------------------------------------------------------------------
//
// Implements just enough of database/sql/driver to let *sql.DB.QueryContext
// and *sql.DB.ExecContext drive a per-test handler. Registered exactly
// once via init().

type testHandler interface {
	query(ctx context.Context, q string, args []driver.NamedValue) (cols []string, colTypes []string, rows [][][]byte, err error)
	exec(ctx context.Context, q string, args []driver.NamedValue) (rowsAffected int64, err error)
	ping(ctx context.Context) error
}

type testDriver struct{}

var (
	registerOnce sync.Once
	handlerMu    sync.Mutex
	handlers     = map[string]testHandler{}
)

func registerHandler(t *testing.T, name string, h testHandler) {
	registerOnce.Do(func() { sql.Register("engine_test_drv", testDriver{}) })
	handlerMu.Lock()
	handlers[name] = h
	handlerMu.Unlock()
	t.Cleanup(func() {
		handlerMu.Lock()
		delete(handlers, name)
		handlerMu.Unlock()
	})
}

func (testDriver) Open(name string) (driver.Conn, error) {
	handlerMu.Lock()
	h, ok := handlers[name]
	handlerMu.Unlock()
	if !ok {
		return nil, fmt.Errorf("testdrv: no handler registered for %q", name)
	}
	return &testConn{h: h}, nil
}

type testConn struct{ h testHandler }

func (c *testConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("testdrv: Prepare unused; QueryerContext/ExecerContext are honored")
}
func (c *testConn) Close() error              { return nil }
func (c *testConn) Begin() (driver.Tx, error) { return nil, errors.New("testdrv: no transactions") }
func (c *testConn) Ping(ctx context.Context) error {
	if c.h == nil {
		return nil
	}
	return c.h.ping(ctx)
}
func (c *testConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	cols, colTypes, data, err := c.h.query(ctx, q, args)
	if err != nil {
		return nil, err
	}
	return &testRows{cols: cols, colTypes: colTypes, data: data}, nil
}
func (c *testConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	affected, err := c.h.exec(ctx, q, args)
	if err != nil {
		return nil, err
	}
	return testResult{affected: affected}, nil
}

type testResult struct{ affected int64 }

func (r testResult) LastInsertId() (int64, error) { return 0, errors.New("not supported") }
func (r testResult) RowsAffected() (int64, error) { return r.affected, nil }

type testRows struct {
	cols     []string
	colTypes []string
	data     [][][]byte
	pos      int
}

func (r *testRows) Columns() []string { return r.cols }
func (r *testRows) Close() error      { r.pos = len(r.data); return nil }
func (r *testRows) Next(dest []driver.Value) error {
	if r.pos >= len(r.data) {
		return io.EOF
	}
	row := r.data[r.pos]
	r.pos++
	for i := range row {
		if row[i] == nil {
			dest[i] = nil
		} else {
			dest[i] = row[i]
		}
	}
	return nil
}

// Optional: ColumnTypeDatabaseTypeName lets sql.ColumnTypes() report a
// type per column, exercising the BYTEA/binary base64 path.
func (r *testRows) ColumnTypeDatabaseTypeName(idx int) string {
	if idx < 0 || idx >= len(r.colTypes) {
		return ""
	}
	return r.colTypes[idx]
}

// ----------------------------------------------------------------------
// Handler helpers
// ----------------------------------------------------------------------

type fnHandler struct {
	q func(ctx context.Context, q string, args []driver.NamedValue) ([]string, []string, [][][]byte, error)
	e func(ctx context.Context, q string, args []driver.NamedValue) (int64, error)
	p func(ctx context.Context) error
}

func (h fnHandler) query(ctx context.Context, q string, args []driver.NamedValue) ([]string, []string, [][][]byte, error) {
	if h.q == nil {
		return nil, nil, nil, errors.New("query not configured")
	}
	return h.q(ctx, q, args)
}
func (h fnHandler) exec(ctx context.Context, q string, args []driver.NamedValue) (int64, error) {
	if h.e == nil {
		return 0, errors.New("exec not configured")
	}
	return h.e(ctx, q, args)
}
func (h fnHandler) ping(ctx context.Context) error {
	if h.p == nil {
		return nil
	}
	return h.p(ctx)
}

func openTestDB(t *testing.T, name string, h testHandler) *sql.DB {
	t.Helper()
	registerHandler(t, name, h)
	db, err := sql.Open("engine_test_drv", name)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// ----------------------------------------------------------------------
// Lease stub (replaces inmem for the engine unit tests; the engine
// integration test in server_test.go uses the real inmem backend).
// ----------------------------------------------------------------------

type stubLease struct {
	t   *task.Task
	mu  sync.Mutex
	res *task.Result
	err error
	ack chan struct{}
}

func newStubLease(t *task.Task) *stubLease {
	return &stubLease{t: t, ack: make(chan struct{})}
}

func (l *stubLease) Task() *task.Task                          { return l.t }
func (l *stubLease) Heartbeat(ctx context.Context) error       { return nil }
func (l *stubLease) Ack(ctx context.Context, r *task.Result) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.res != nil || l.err != nil {
		return queue.ErrLeaseLost
	}
	l.res = r
	close(l.ack)
	return nil
}
func (l *stubLease) Nack(ctx context.Context, reason string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.res != nil || l.err != nil {
		return queue.ErrLeaseLost
	}
	l.err = errors.New(reason)
	close(l.ack)
	return nil
}

func (l *stubLease) waitFor(t *testing.T, d time.Duration) (*task.Result, error) {
	t.Helper()
	select {
	case <-l.ack:
		return l.res, l.err
	case <-time.After(d):
		t.Fatalf("timed out waiting for lease completion after %s", d)
		return nil, errors.New("unreachable")
	}
}

// ----------------------------------------------------------------------
// Tests
// ----------------------------------------------------------------------

func newTask(uid, sqlText string) *task.Task {
	return &task.Task{
		QueryUID:     uid,
		CallbackURL:  "http://test/callback",
		ClientID:     "test-client",
		SQL:          sqlText,
		Priority:     5,
		DatabaseHint: "primary",
		ReceivedAt:   time.Now().Add(-2 * time.Millisecond),
	}
}

func startEngine(t *testing.T, opts engine.Options) (e *engine.Worker, stop func()) {
	t.Helper()
	w, err := engine.New(opts)
	if err != nil {
		t.Fatalf("engine.New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = w.Run(ctx)
		close(done)
	}()
	stop = func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("engine.Run did not exit within 5s of cancel")
		}
	}
	return w, stop
}

func TestExecute_QuerySuccess(t *testing.T) {
	t.Parallel()
	val := []byte("Ada Lovelace")
	id := []byte("42")
	db := openTestDB(t, t.Name(), fnHandler{
		q: func(_ context.Context, _ string, _ []driver.NamedValue) ([]string, []string, [][][]byte, error) {
			return []string{"id", "name"}, []string{"INT4", "TEXT"}, [][][]byte{{id, val}, {[]byte("7"), nil}}, nil
		},
	})
	w, stop := startEngine(t, engine.Options{
		DatabaseName: "primary",
		DB:           db,
		Workers:      1,
	})
	defer stop()

	lease := newStubLease(newTask("uid-1", "SELECT id, name FROM users"))
	if err := w.Submit(context.Background(), lease); err != nil {
		t.Fatalf("Submit: %v", err)
	}

	res, leaseErr := lease.waitFor(t, 2*time.Second)
	if leaseErr != nil {
		t.Fatalf("lease nacked: %v", leaseErr)
	}
	if res.Status != task.StatusOK {
		t.Fatalf("status = %q, want ok", res.Status)
	}
	if got, want := res.Columns, []string{"id", "name"}; !equalStrings(got, want) {
		t.Fatalf("columns = %v, want %v", got, want)
	}
	if len(res.Rows) != 2 {
		t.Fatalf("rows len = %d, want 2", len(res.Rows))
	}
	if r := res.Rows[0]; r[0] == nil || *r[0] != "42" || r[1] == nil || *r[1] != "Ada Lovelace" {
		t.Fatalf("row 0 = %v %v, want 42 Ada Lovelace", deref(r[0]), deref(r[1]))
	}
	if r := res.Rows[1]; r[0] == nil || *r[0] != "7" || r[1] != nil {
		t.Fatalf("row 1 = %v %v, want 7 <nil>", deref(r[0]), deref(r[1]))
	}
	if res.Database != "primary" {
		t.Fatalf("database = %q, want primary", res.Database)
	}
	if res.QueuedMS < 0 || res.ElapsedMS < 0 {
		t.Fatalf("expected non-negative timings, got queued=%d elapsed=%d",
			res.QueuedMS, res.ElapsedMS)
	}
}

func TestExecute_BinaryColumnBase64(t *testing.T) {
	t.Parallel()
	bin := []byte{0x00, 0x01, 0xff, 0x10}
	db := openTestDB(t, t.Name(), fnHandler{
		q: func(_ context.Context, _ string, _ []driver.NamedValue) ([]string, []string, [][][]byte, error) {
			return []string{"data"}, []string{"BYTEA"}, [][][]byte{{bin}}, nil
		},
	})
	w, stop := startEngine(t, engine.Options{DatabaseName: "primary", DB: db, Workers: 1})
	defer stop()

	lease := newStubLease(newTask("uid-bin", "SELECT data FROM blobs"))
	_ = w.Submit(context.Background(), lease)
	res, _ := lease.waitFor(t, 2*time.Second)

	if res.Status != task.StatusOK {
		t.Fatalf("status = %q", res.Status)
	}
	if got := *res.Rows[0][0]; got != "AAH/EA==" {
		t.Fatalf("base64(bin) = %q, want %q", got, "AAH/EA==")
	}
}

func TestExecute_DBError(t *testing.T) {
	t.Parallel()
	db := openTestDB(t, t.Name(), fnHandler{
		q: func(_ context.Context, _ string, _ []driver.NamedValue) ([]string, []string, [][][]byte, error) {
			return nil, nil, nil, errors.New("syntax error at or near \"FRMO\"")
		},
	})
	w, stop := startEngine(t, engine.Options{DatabaseName: "primary", DB: db, Workers: 1})
	defer stop()

	lease := newStubLease(newTask("uid-err", "SELECT * FRMO users"))
	_ = w.Submit(context.Background(), lease)
	res, _ := lease.waitFor(t, 2*time.Second)

	if res.Status != task.StatusDBError {
		t.Fatalf("status = %q, want db_error", res.Status)
	}
	if res.Error == nil || res.Error.Code != "db_error" {
		t.Fatalf("error = %+v, want code db_error", res.Error)
	}
}

func TestExecute_Timeout(t *testing.T) {
	t.Parallel()
	started := make(chan struct{})
	db := openTestDB(t, t.Name(), fnHandler{
		q: func(ctx context.Context, _ string, _ []driver.NamedValue) ([]string, []string, [][][]byte, error) {
			close(started)
			<-ctx.Done()
			return nil, nil, nil, ctx.Err()
		},
	})
	w, stop := startEngine(t, engine.Options{
		DatabaseName:     "primary",
		DB:               db,
		Workers:          1,
		StatementTimeout: 50 * time.Millisecond,
	})
	defer stop()

	lease := newStubLease(newTask("uid-timeout", "SELECT pg_sleep(60)"))
	_ = w.Submit(context.Background(), lease)
	<-started
	res, _ := lease.waitFor(t, 2*time.Second)

	if res.Status != task.StatusTimeout {
		t.Fatalf("status = %q, want timeout (err=%+v)", res.Status, res.Error)
	}
}

func TestExecute_ExecAffected(t *testing.T) {
	t.Parallel()
	db := openTestDB(t, t.Name(), fnHandler{
		e: func(_ context.Context, _ string, _ []driver.NamedValue) (int64, error) { return 3, nil },
	})
	w, stop := startEngine(t, engine.Options{DatabaseName: "primary", DB: db, Workers: 1})
	defer stop()

	lease := newStubLease(newTask("uid-exec", "DELETE FROM users WHERE inactive = true"))
	_ = w.Submit(context.Background(), lease)
	res, _ := lease.waitFor(t, 2*time.Second)

	if res.Status != task.StatusOK {
		t.Fatalf("status = %q, want ok", res.Status)
	}
	if res.RowsAffected != 3 {
		t.Fatalf("rows_affected = %d, want 3", res.RowsAffected)
	}
	if res.Rows != nil || res.Columns != nil {
		t.Fatalf("non-SELECT must not populate rows/columns; got %v / %v", res.Rows, res.Columns)
	}
}

func TestExecute_InsertReturningRoutesAsQuery(t *testing.T) {
	t.Parallel()
	queryCalled := atomic.Bool{}
	db := openTestDB(t, t.Name(), fnHandler{
		q: func(_ context.Context, _ string, _ []driver.NamedValue) ([]string, []string, [][][]byte, error) {
			queryCalled.Store(true)
			return []string{"id"}, []string{"INT4"}, [][][]byte{{[]byte("99")}}, nil
		},
		e: func(_ context.Context, _ string, _ []driver.NamedValue) (int64, error) {
			t.Fatalf("Exec called for INSERT…RETURNING; expected Query path")
			return 0, nil
		},
	})
	w, stop := startEngine(t, engine.Options{DatabaseName: "primary", DB: db, Workers: 1})
	defer stop()

	lease := newStubLease(newTask("uid-ret",
		"INSERT INTO users (name) VALUES ($1) RETURNING id"))
	_ = w.Submit(context.Background(), lease)
	res, _ := lease.waitFor(t, 2*time.Second)

	if !queryCalled.Load() {
		t.Fatal("Query not called")
	}
	if res.Status != task.StatusOK || len(res.Rows) != 1 || *res.Rows[0][0] != "99" {
		t.Fatalf("unexpected result: %+v", res)
	}
}

func TestRateLimit_BoundsThroughput(t *testing.T) {
	t.Parallel()
	db := openTestDB(t, t.Name(), fnHandler{
		q: func(_ context.Context, _ string, _ []driver.NamedValue) ([]string, []string, [][][]byte, error) {
			return []string{"x"}, []string{"INT4"}, [][][]byte{{[]byte("1")}}, nil
		},
	})
	const rps = 50
	const n = 25
	w, stop := startEngine(t, engine.Options{
		DatabaseName:    "primary",
		DB:              db,
		Workers:         8,
		RateLimitPerSec: rps,
	})
	defer stop()

	leases := make([]*stubLease, n)
	start := time.Now()
	for i := 0; i < n; i++ {
		leases[i] = newStubLease(newTask(fmt.Sprintf("uid-%d", i), "SELECT 1"))
		if err := w.Submit(context.Background(), leases[i]); err != nil {
			t.Fatalf("Submit %d: %v", i, err)
		}
	}
	for i, l := range leases {
		res, _ := l.waitFor(t, 5*time.Second)
		if res.Status != task.StatusOK {
			t.Fatalf("lease %d status = %q", i, res.Status)
		}
	}
	elapsed := time.Since(start)

	// After consuming the initial burst of `rps` tokens, the remaining
	// (n - rps) requests are throttled. With burst == rps and n <= rps
	// they all fit in the burst. Pick n > rps to actually exercise wait.
	// 25 < 50 here, so the test verifies the burst path completes
	// promptly. A separate assertion ensures the limiter is actually
	// installed by checking that throttled mode (n > rps) takes longer.
	if elapsed > time.Second {
		t.Fatalf("burst of %d at rps=%d took %s; expected sub-second", n, rps, elapsed)
	}
}

func TestRateLimit_ThrottlesWhenBurstExceeded(t *testing.T) {
	t.Parallel()
	db := openTestDB(t, t.Name(), fnHandler{
		q: func(_ context.Context, _ string, _ []driver.NamedValue) ([]string, []string, [][][]byte, error) {
			return []string{"x"}, []string{"INT4"}, nil, nil
		},
	})
	const rps = 20
	const n = 30
	w, stop := startEngine(t, engine.Options{
		DatabaseName:    "primary",
		DB:              db,
		Workers:         8,
		RateLimitPerSec: rps,
	})
	defer stop()

	leases := make([]*stubLease, n)
	start := time.Now()
	for i := 0; i < n; i++ {
		leases[i] = newStubLease(newTask(fmt.Sprintf("uid-%d", i), "SELECT 1"))
		_ = w.Submit(context.Background(), leases[i])
	}
	for _, l := range leases {
		_, _ = l.waitFor(t, 5*time.Second)
	}
	elapsed := time.Since(start)

	// (n - rps) requests must wait for the bucket to refill at rps/sec.
	// Lower bound: (30-20)/20 = 500ms. Allow 100ms slack for scheduler.
	want := time.Duration(float64(n-rps)/float64(rps)*float64(time.Second)) - 100*time.Millisecond
	if elapsed < want {
		t.Fatalf("throttled run took %s, want >= %s", elapsed, want)
	}
}

func TestSubmit_ReturnsErrShuttingDownAfterCancel(t *testing.T) {
	t.Parallel()
	db := openTestDB(t, t.Name(), fnHandler{
		q: func(_ context.Context, _ string, _ []driver.NamedValue) ([]string, []string, [][][]byte, error) {
			return nil, nil, nil, nil
		},
	})
	w, err := engine.New(engine.Options{DatabaseName: "primary", DB: db, Workers: 1, Capacity: 1})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = w.Run(ctx)
		close(done)
	}()
	cancel()
	<-done

	err = w.Submit(context.Background(), newStubLease(newTask("post-shutdown", "SELECT 1")))
	if !errors.Is(err, engine.ErrShuttingDown) {
		t.Fatalf("Submit after shutdown err = %v, want ErrShuttingDown", err)
	}
}

func TestRun_ShutdownNacksLeftovers(t *testing.T) {
	t.Parallel()
	// Block the single worker so the second submission stays in the
	// channel buffer when shutdown begins.
	release := make(chan struct{})
	db := openTestDB(t, t.Name(), fnHandler{
		q: func(_ context.Context, _ string, _ []driver.NamedValue) ([]string, []string, [][][]byte, error) {
			<-release
			return []string{"x"}, []string{"INT4"}, [][][]byte{{[]byte("1")}}, nil
		},
	})
	w, err := engine.New(engine.Options{
		DatabaseName: "primary", DB: db, Workers: 1, Capacity: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = w.Run(ctx); close(done) }()

	first := newStubLease(newTask("uid-first", "SELECT 1"))
	second := newStubLease(newTask("uid-second", "SELECT 1"))
	if err := w.Submit(context.Background(), first); err != nil {
		t.Fatal(err)
	}
	// Give the worker a moment to take "first" off the channel.
	time.Sleep(20 * time.Millisecond)
	if err := w.Submit(context.Background(), second); err != nil {
		t.Fatal(err)
	}

	cancel()
	close(release) // let "first" finish so worker can exit
	<-done

	// "first" should have completed normally before the worker exited.
	if first.res == nil {
		t.Fatal("first lease never acked")
	}
	// "second" should have been Nack'd as a leftover.
	if second.err == nil {
		t.Fatal("second lease not nack'd; expected leftover-drain Nack")
	}
}

// ----------------------------------------------------------------------
// Small helpers
// ----------------------------------------------------------------------

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func deref(p *string) string {
	if p == nil {
		return "<nil>"
	}
	return *p
}
