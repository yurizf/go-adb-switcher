// Package queue defines the priority-aware queue that sits between the
// ingress server and the dispatcher.
//
// The Queue and Lease interfaces are the seam through which an in-memory
// implementation (default for dev/test) can be swapped for a durable
// backend without touching the dispatcher or the engine. The production
// backend is PostgreSQL — see docs/QUEUE.md for its schema and the
// claim/ack/nack protocol that motivated the interface shape below.
package queue

import (
	"context"
	"errors"

	"github.com/yurizf/adb-switcher/internal/task"
)

// Errors returned by Queue implementations. Callers should compare with
// errors.Is.
var (
	// ErrFull is returned by Push when the queue for the task's priority
	// has reached its configured capacity. Ingress translates this to
	// HTTP 429 queue_full.
	ErrFull = errors.New("queue: full")

	// ErrDuplicate is returned by Push when a task with the same
	// query_uid already exists in the queue. Ingress translates this to
	// HTTP 409 duplicate.
	ErrDuplicate = errors.New("queue: duplicate query_uid")

	// ErrClosed is returned by Push and Claim after Close has been
	// called.
	ErrClosed = errors.New("queue: closed")

	// ErrLeaseLost is returned by Lease.Heartbeat / Ack / Nack when the
	// lease has already been reclaimed by the sweeper. The worker should
	// abandon the in-flight task; another worker will pick it up.
	ErrLeaseLost = errors.New("queue: lease lost")
)

// Queue is the contract between ingress, dispatcher, and any backend
// implementation. See docs/INTERFACES.md §4 for the wire-stable summary.
type Queue interface {
	// Push inserts a task at its declared priority. Returns ErrFull on
	// per-priority backpressure, ErrDuplicate on query_uid collision, or
	// ErrClosed after shutdown.
	Push(ctx context.Context, t *task.Task) error

	// Claim blocks until a task is available whose ClientID has no
	// currently-claimed task elsewhere in the system. The returned Lease
	// is owned by the caller until Ack or Nack is called (or the lease
	// expires and the sweeper reclaims it).
	//
	// workerID identifies the calling process; it is recorded as
	// claimed_by in the PG backend so operators can trace tasks to the
	// switcher instance executing them.
	Claim(ctx context.Context, workerID string) (Lease, error)

	// Depths returns a snapshot of the per-priority queued depth. Used
	// by /admin/queues and exported as a Prometheus gauge.
	Depths() map[task.Priority]int

	// EnsureSchema is an idempotent, one-shot setup hook. It is a no-op
	// for the in-memory backend; for PG it runs CREATE TABLE / CREATE
	// INDEX statements. Called once during server startup.
	EnsureSchema(ctx context.Context) error

	// Close releases any resources held by the queue. Subsequent Push
	// and Claim calls return ErrClosed. In-flight Leases remain valid
	// until their normal Ack/Nack/expiry path completes.
	Close() error
}

// Lease is the handle a worker holds for a claimed task. Exactly one of
// Ack or Nack must be called for each Lease (or the sweeper will
// eventually reclaim it after the lease window).
//
// All Lease methods may return ErrLeaseLost if the lease has already
// been reclaimed (e.g. the worker took longer than the lease window
// without calling Heartbeat). The caller should treat ErrLeaseLost as a
// terminal signal: cancel the underlying work and discard the Lease.
type Lease interface {
	// Task returns the task this lease grants execution rights to. The
	// returned pointer is owned by the lease; callers must not mutate it.
	Task() *task.Task

	// Heartbeat extends the lease by the queue's configured lease window.
	// In v1 most engines do not need to call this — they set the lease
	// window to statement_timeout + buffer at claim time. Long-running
	// queries that opt in to lease extension call Heartbeat periodically.
	Heartbeat(ctx context.Context) error

	// Ack finalizes the task with the given result. The result is what
	// the callback sender will deliver to the client. Passing nil is
	// allowed for routing_failed or cancellation paths where there is no
	// result body to deliver.
	Ack(ctx context.Context, result *task.Result) error

	// Nack returns the task to the queue for retry. If attempts have been
	// exhausted, the queue moves the task to a terminal "dead" state and
	// emits a dead-letter callback. reason is recorded as last_error.
	Nack(ctx context.Context, reason string) error
}
