// Package outbox is the contract between executors (which produce
// callback-delivery work) and senders (which consume it).
//
// The production backend is PostgreSQL — see docs/QUEUE.md §1.2 for the
// adb_results schema and §10 for the sender claim/delivery loop. The
// in-memory backend (internal/inmem) implements the same interface for
// unit tests and the --role=all developer mode.
//
// Note that the executor side does NOT call into this package directly.
// Result hand-off from executor to outbox is part of the queue.Lease.Ack
// contract: in PG it is a single transaction (DELETE adb_tasks + INSERT
// adb_results); in the in-memory backend it is an in-process append.
// The Outbox interface here only exposes the *consumer* (sender) side.
package outbox

import (
	"context"
	"errors"

	"github.com/yurizf/adb-switcher/internal/task"
)

// Errors returned by Outbox implementations. Callers should compare with
// errors.Is.
var (
	// ErrClosed is returned by Claim after Close has been called.
	ErrClosed = errors.New("outbox: closed")

	// ErrLeaseLost is returned by DeliveryLease.Heartbeat / Ack / Nack
	// when the lease has already been reclaimed (sweeper, double-Ack,
	// or backend reset). The sender should drop the in-flight delivery;
	// another sender will pick the row up.
	ErrLeaseLost = errors.New("outbox: lease lost")
)

// Outbox is the sender-side view of the result-delivery store.
type Outbox interface {
	// Claim blocks until a pending result is available for delivery, or
	// ctx is cancelled, or the outbox is closed. The returned lease is
	// owned by the caller until Ack or Nack is called (or the lease
	// expires and the sweeper reclaims it).
	//
	// workerID identifies the calling sender process; it is recorded as
	// claimed_by on the underlying row so operators can trace deliveries
	// back to the sender pod that handled them.
	Claim(ctx context.Context, workerID string) (DeliveryLease, error)

	// Depth returns the total number of outbox rows that have not yet
	// been successfully delivered (pending + currently in-flight).
	// This is the value graceful shutdown waits to reach zero before
	// cancelling sender workers, and it is what /admin dashboards
	// surface as "results still owing a callback".
	Depth() int

	// EnsureSchema is an idempotent setup hook. No-op for in-memory; for
	// PG it runs CREATE TABLE / CREATE INDEX. Called once during sender
	// startup.
	EnsureSchema(ctx context.Context) error

	// Close releases any resources held by the outbox. Subsequent Claim
	// calls return ErrClosed. In-flight DeliveryLeases remain valid
	// until their Ack/Nack/expiry path completes.
	Close() error
}

// DeliveryLease grants the holder the right (and obligation) to deliver
// one outbox row to its target callback URL.
//
// All DeliveryLease methods may return ErrLeaseLost if the lease has
// already been reclaimed. The caller treats ErrLeaseLost as a terminal
// signal: cancel any in-flight HTTP request and discard the lease.
type DeliveryLease interface {
	// Result is the payload to POST to the callback URL.
	Result() *task.Result

	// CallbackURL is the destination URL. Echoed from the original task
	// envelope at executor Ack time so senders never need a join.
	CallbackURL() string

	// Heartbeat extends the lease window. In v1 most senders do not
	// need to call this — they set the lease window to
	// request_timeout_seconds + buffer at claim time and either Ack or
	// Nack before that elapses.
	Heartbeat(ctx context.Context) error

	// Ack finalizes the delivery as successful. Backend deletes the
	// underlying outbox row.
	Ack(ctx context.Context) error

	// Nack returns the delivery to the outbox for retry. If attempts
	// are exhausted, the backend moves the row to a terminal "dead"
	// state. reason is recorded as last_error.
	Nack(ctx context.Context, reason string) error
}
