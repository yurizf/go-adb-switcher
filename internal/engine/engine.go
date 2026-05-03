// Package engine executes SQL against a single registered database.
//
// One engine instance per database. The engine owns the throttling
// primitives for that database (rate limiter, bounded worker pool,
// statement timeout) and is the component that converts a *sql.Rows into
// the canonical [][]*string result shape documented in
// docs/INTERFACES.md §2.
//
// Engines receive a queue.Lease (not a bare task) so they can finalize
// the queue once the work has been executed (or has been determined
// transient and should be retried via Nack).
package engine

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"

	"github.com/yurizf/adb-switcher/internal/queue"
	"github.com/yurizf/adb-switcher/internal/task"
)

// ErrShuttingDown is returned by Submit after the engine's Run loop has
// observed context cancellation. Callers (the dispatcher) treat it as a
// signal to Nack the lease so the task returns to the queue.
var ErrShuttingDown = errors.New("engine: shutting down")

// Executor is the engine's view of a database. *pool.DB satisfies this
// interface. Tests inject a stub.
type Executor interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	PingContext(ctx context.Context) error
}

// Engine is the seam internal/server uses. Concrete type is *Worker.
type Engine interface {
	// Submit hands a claimed lease to the engine for execution. Blocks
	// until a worker slot is free, ctx is cancelled, or the engine has
	// begun shutdown (ErrShuttingDown). The engine takes ownership of
	// the lease and is responsible for Ack/Nack.
	Submit(ctx context.Context, lease queue.Lease) error

	// Run starts the worker pool and blocks until ctx is cancelled. On
	// shutdown it stops accepting Submits and drains the channel by
	// Nack'ing any leases that never reached a worker.
	Run(ctx context.Context) error
}

// Options configures a Worker.
type Options struct {
	// DatabaseName is what gets stamped into Result.Database. Required.
	DatabaseName string

	// DB is the executor that owns the database/sql pool. Required.
	DB Executor

	// StatementTimeout bounds each individual SQL call. Zero disables
	// the timeout (the request still inherits parentCtx so shutdown
	// still cancels it).
	StatementTimeout time.Duration

	// RateLimitPerSec caps engine-driven query throughput against this
	// database. Zero disables rate limiting. Bursts up to RateLimitPerSec
	// are allowed (so a freshly-idle engine can issue a burst then
	// settle to the configured steady state).
	RateLimitPerSec int

	// Workers is the number of concurrent in-flight executions. Should
	// be ≤ DB.MaxOpenConns to avoid contention on the conn pool. Zero
	// defaults to 8.
	Workers int

	// Capacity is the buffered channel depth between dispatcher and the
	// worker pool. Acts as a small absorber for dispatcher bursts. Zero
	// defaults to Workers.
	Capacity int

	// Now is the clock source used for queued/elapsed timing. Defaults
	// to time.Now. Override in tests for determinism.
	Now func() time.Time
}

// Worker is the concrete Engine. One instance per registered database.
type Worker struct {
	name    string
	db      Executor
	timeout time.Duration
	rl      *rate.Limiter
	now     func() time.Time

	in chan queue.Lease

	workers int

	closed   atomic.Bool
	stopOnce sync.Once
	stopCh   chan struct{}

	wg sync.WaitGroup
}

// New constructs a Worker. Returns an error if Options is incomplete.
func New(opts Options) (*Worker, error) {
	if opts.DatabaseName == "" {
		return nil, errors.New("engine: DatabaseName required")
	}
	if opts.DB == nil {
		return nil, errors.New("engine: DB executor required")
	}
	if opts.Workers <= 0 {
		opts.Workers = 8
	}
	if opts.Capacity <= 0 {
		opts.Capacity = opts.Workers
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}

	var lim *rate.Limiter
	if opts.RateLimitPerSec > 0 {
		lim = rate.NewLimiter(rate.Limit(opts.RateLimitPerSec), opts.RateLimitPerSec)
	}

	return &Worker{
		name:    opts.DatabaseName,
		db:      opts.DB,
		timeout: opts.StatementTimeout,
		rl:      lim,
		now:     opts.Now,
		in:      make(chan queue.Lease, opts.Capacity),
		workers: opts.Workers,
		stopCh:  make(chan struct{}),
	}, nil
}

// Name reports the database name this engine targets.
func (w *Worker) Name() string { return w.name }

// Submit enqueues a lease for execution. See Engine.Submit for the
// contract.
func (w *Worker) Submit(ctx context.Context, lease queue.Lease) error {
	if w.closed.Load() {
		return ErrShuttingDown
	}
	select {
	case w.in <- lease:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-w.stopCh:
		return ErrShuttingDown
	}
}

// Run starts the worker pool and blocks until ctx is cancelled. On
// shutdown it drains any leases still buffered in the input channel and
// Nacks them so they return to the queue for the next process.
func (w *Worker) Run(ctx context.Context) error {
	for i := 0; i < w.workers; i++ {
		w.wg.Add(1)
		go w.runWorker(ctx)
	}

	<-ctx.Done()
	w.closed.Store(true)
	w.stopOnce.Do(func() { close(w.stopCh) })
	w.wg.Wait()

	close(w.in)
	for lease := range w.in {
		w.nackLeftover(lease, "engine shutting down")
	}
	return nil
}

func (w *Worker) runWorker(parentCtx context.Context) {
	defer w.wg.Done()
	for {
		select {
		case <-w.stopCh:
			return
		case lease, ok := <-w.in:
			if !ok {
				return
			}
			// Re-check after the select. Go's select picks pseudo-randomly
			// when multiple arms are ready, so we may have grabbed a lease
			// in the same scheduler tick that stopCh closed. Treat that
			// case as a leftover so the lease still goes back to the
			// queue (matches what Run.drain does for items it sees).
			if w.closed.Load() {
				w.nackLeftover(lease, "engine shutting down")
				return
			}
			w.handle(parentCtx, lease)
		}
	}
}

func (w *Worker) handle(parentCtx context.Context, lease queue.Lease) {
	t := lease.Task()
	queuedFor := w.now().Sub(t.ReceivedAt)

	if w.rl != nil {
		if err := w.rl.Wait(parentCtx); err != nil {
			res := &task.Result{
				QueryUID: t.QueryUID,
				Status:   task.StatusCancelled,
				Database: w.name,
				QueuedMS: queuedFor.Milliseconds(),
				Labels:   t.Labels,
				Error:    &task.ResultError{Code: "cancelled", Message: err.Error()},
			}
			w.ackLeftover(lease, res)
			return
		}
	}

	execCtx := parentCtx
	cancel := func() {}
	if w.timeout > 0 {
		execCtx, cancel = context.WithTimeout(parentCtx, w.timeout)
	}
	defer cancel()

	started := w.now()
	res := w.execute(execCtx, t)
	res.QueuedMS = queuedFor.Milliseconds()
	res.ElapsedMS = w.now().Sub(started).Milliseconds()
	w.ackLeftover(lease, res)
}

// ackLeftover acks a result using a background context so the result still
// reaches the outbox even if parentCtx was cancelled mid-flight. We do
// not propagate Ack errors: the inmem backend treats double-Ack as
// ErrLeaseLost (already done) and the PG backend will treat it as
// "row already moved" — both safe to swallow at this layer.
func (w *Worker) ackLeftover(lease queue.Lease, res *task.Result) {
	_ = lease.Ack(context.Background(), res)
}

func (w *Worker) nackLeftover(lease queue.Lease, reason string) {
	_ = lease.Nack(context.Background(), reason)
}

// execute runs a single statement, classifies the outcome, and returns
// a fully-populated Result (minus the timing fields, which the caller
// stamps).
func (w *Worker) execute(ctx context.Context, t *task.Task) *task.Result {
	res := &task.Result{
		QueryUID: t.QueryUID,
		Database: w.name,
		Labels:   t.Labels,
	}

	if isQuery(t.SQL) {
		rows, err := w.db.QueryContext(ctx, t.SQL, t.Args...)
		if err != nil {
			return classifyError(res, err)
		}
		defer rows.Close()
		cols, data, scanErr := scanRows(rows)
		if scanErr != nil {
			return classifyError(res, scanErr)
		}
		res.Status = task.StatusOK
		res.Columns = cols
		res.Rows = data
		return res
	}

	r, err := w.db.ExecContext(ctx, t.SQL, t.Args...)
	if err != nil {
		return classifyError(res, err)
	}
	if r != nil {
		if affected, affErr := r.RowsAffected(); affErr == nil {
			res.RowsAffected = affected
		}
	}
	res.Status = task.StatusOK
	return res
}

// classifyError maps a database/sql error onto a Result.Status per
// docs/INTERFACES.md §2.
func classifyError(res *task.Result, err error) *task.Result {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		res.Status = task.StatusTimeout
		res.Error = &task.ResultError{Code: "timeout", Message: err.Error()}
	case errors.Is(err, context.Canceled):
		res.Status = task.StatusCancelled
		res.Error = &task.ResultError{Code: "cancelled", Message: err.Error()}
	case errors.Is(err, sql.ErrConnDone), errors.Is(err, driver.ErrBadConn):
		res.Status = task.StatusDBUnavailable
		res.Error = &task.ResultError{Code: "db_unavailable", Message: err.Error()}
	default:
		res.Status = task.StatusDBError
		res.Error = &task.ResultError{Code: "db_error", Message: err.Error()}
	}
	return res
}

// returningRE matches a top-level RETURNING clause so we can route
// INSERT/UPDATE/DELETE … RETURNING through QueryContext. It's a
// best-effort heuristic — embedded in a string literal it could
// false-positive, but Validate already rejects multi-statement SQL and
// callers control the queries they submit.
var returningRE = regexp.MustCompile(`(?i)\breturning\b`)

// isQuery decides whether t.SQL should go through QueryContext (returns
// rows) or ExecContext (returns affected count). Heuristic by first
// keyword, with an additional check for RETURNING on writes.
func isQuery(sqlText string) bool {
	trimmed := strings.TrimLeft(sqlText, " \t\r\n")
	upper := strings.ToUpper(trimmed)
	switch firstWord(upper) {
	case "SELECT", "WITH", "VALUES", "TABLE", "SHOW", "EXPLAIN", "DESCRIBE", "DESC":
		return true
	case "INSERT", "UPDATE", "DELETE", "MERGE":
		return returningRE.MatchString(sqlText)
	default:
		return false
	}
}

func firstWord(s string) string {
	for i, r := range s {
		if r == ' ' || r == '\t' || r == '\r' || r == '\n' || r == '(' {
			return s[:i]
		}
	}
	return s
}

// scanRows materializes *sql.Rows into the Result.Columns / Result.Rows
// shape. Every cell is *string (nil = SQL NULL).
func scanRows(rows *sql.Rows) ([]string, [][]*string, error) {
	cols, err := rows.Columns()
	if err != nil {
		return nil, nil, fmt.Errorf("engine: rows.Columns: %w", err)
	}
	colTypes, _ := rows.ColumnTypes() // optional; ignore driver errors

	out := make([][]*string, 0, 16)
	for rows.Next() {
		raw := make([]sql.RawBytes, len(cols))
		ptrs := make([]any, len(cols))
		for i := range raw {
			ptrs[i] = &raw[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, nil, fmt.Errorf("engine: rows.Scan: %w", err)
		}
		out = append(out, convertRow(raw, colTypes))
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("engine: rows iteration: %w", err)
	}
	return cols, out, nil
}

// convertRow converts a single scanned row to the canonical [*string]
// representation. SQL NULL becomes a nil pointer; binary BYTEA is
// base64-encoded; everything else is treated as a UTF-8 byte string.
func convertRow(raw []sql.RawBytes, colTypes []*sql.ColumnType) []*string {
	cells := make([]*string, len(raw))
	for i, b := range raw {
		if b == nil {
			cells[i] = nil
			continue
		}
		var s string
		if colTypes != nil && i < len(colTypes) && isBinaryType(colTypes[i].DatabaseTypeName()) {
			s = base64.StdEncoding.EncodeToString(b)
		} else {
			s = string(b)
		}
		cells[i] = &s
	}
	return cells
}

func isBinaryType(name string) bool {
	switch strings.ToUpper(name) {
	case "BYTEA", "BLOB", "VARBINARY", "BINARY":
		return true
	}
	return false
}

// Compile-time interface check.
var _ Engine = (*Worker)(nil)
