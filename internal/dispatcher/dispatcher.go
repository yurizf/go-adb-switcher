// Package dispatcher pulls tasks from the priority queue, resolves their
// destination database against the registry, and hands them to the
// matching engine. It is the only component that owns the routing
// decision.
//
// The dispatcher claims a Lease from the queue; the lease is then handed
// to the engine, which is responsible for Ack/Nack-ing it once the SQL
// has finished executing (or failing). On routing failure the dispatcher
// itself acks the lease with a synthetic "routing_failed" result; the
// callback sender then delivers it from the outbox like any other result
// (ADR-014).
package dispatcher

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/yurizf/adb-switcher/internal/queue"
	"github.com/yurizf/adb-switcher/internal/task"
)

// Engine is the subset of internal/engine.Engine the dispatcher calls.
// Declared locally to avoid an import cycle and to keep the dispatcher's
// dependencies minimal.
type Engine interface {
	// Submit hands the lease to the engine. Blocks until the engine has
	// space, ctx is cancelled, or the engine is shutting down. The
	// engine takes ownership of the lease and is responsible for
	// Ack/Nack on success/failure.
	Submit(ctx context.Context, lease queue.Lease) error
}

// EngineLookup resolves a database name to its engine. The dispatcher
// consults this on every task; implementations should be O(1).
type EngineLookup interface {
	EngineFor(name string) (Engine, bool)
}

// Dispatcher is the running goroutine that drains the queue.
type Dispatcher struct {
	workerID string
	q        queue.Queue
	engines  EngineLookup
	log      *slog.Logger
}

// New constructs a Dispatcher.
func New(workerID string, q queue.Queue, engines EngineLookup, log *slog.Logger) *Dispatcher {
	if log == nil {
		log = slog.Default()
	}
	return &Dispatcher{
		workerID: workerID,
		q:        q,
		engines:  engines,
		log:      log,
	}
}

// Run blocks until ctx is cancelled or the queue returns ErrClosed.
// Invoked from a goroutine launched by internal/server.
func (d *Dispatcher) Run(ctx context.Context) error {
	for {
		lease, err := d.q.Claim(ctx, d.workerID)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, queue.ErrClosed) {
				return nil
			}
			return fmt.Errorf("dispatcher: claim: %w", err)
		}
		t := lease.Task()
		eng, ok := d.engines.EngineFor(t.DatabaseHint)
		if !ok {
			d.routeFailed(ctx, lease)
			continue
		}
		if err := eng.Submit(ctx, lease); err != nil {
			// Engine refused (shutting down or ctx cancelled). Return
			// the lease to the queue; the next dispatch — possibly on
			// a different process — will pick it up.
			d.log.Warn("dispatcher: engine submit failed; nacking",
				"query_uid", t.QueryUID,
				"database_hint", t.DatabaseHint,
				"error", err.Error())
			_ = lease.Nack(context.Background(), "engine_submit_failed: "+err.Error())
			if errors.Is(err, context.Canceled) {
				return nil
			}
		}
	}
}

// routeFailed handles a task whose database_hint does not match any
// currently-registered database. It synthesizes a routing_failed result
// and acks the lease with it; the inmem/PG backend writes the result to
// the outbox, and the callback sender then delivers it like any other.
func (d *Dispatcher) routeFailed(_ context.Context, lease queue.Lease) {
	t := lease.Task()
	d.log.Warn("dispatcher: routing_failed",
		"query_uid", t.QueryUID,
		"database_hint", t.DatabaseHint)
	r := &task.Result{
		QueryUID: t.QueryUID,
		Status:   task.StatusRoutingFailed,
		Database: t.DatabaseHint,
		Labels:   t.Labels,
		Error: &task.ResultError{
			Code:    "unknown_database",
			Message: "no registered database matches database_hint",
		},
	}
	_ = lease.Ack(context.Background(), r)
}
