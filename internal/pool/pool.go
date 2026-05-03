// Package pool wraps database/sql.DB with the per-database knobs the
// switcher cares about: connection cap, idle policy, rate limiter, and
// statement timeout. One *DB instance == one logical database in the
// registry.
package pool

import (
	"context"
	"database/sql"
	"sync/atomic"
	"time"

	"github.com/yurizf/adb-switcher/internal/config"
)

// Status reports a database's reachability as observed by the health probe.
type Status string

const (
	StatusHealthy   Status = "healthy"
	StatusUnhealthy Status = "unhealthy"
	StatusDraining  Status = "draining"
)

// DB is the switcher's view of one registered database.
type DB struct {
	Spec config.DatabaseSpec
	sql  *sql.DB

	status     atomic.Value // Status
	lastPingMS atomic.Int64
	addedAt    time.Time
	inFlight   atomic.Int64
	// rate limiter (golang.org/x/time/rate.Limiter) will live here once
	// the engine milestone wires it in.
}

// Open dials the DSN, applies pool knobs, and runs an initial ping. It is
// the only way to construct a *DB; the registry calls this on Add.
func Open(ctx context.Context, spec config.DatabaseSpec) (*DB, error) {
	_ = ctx
	_ = spec
	// Implementation lands with the pool/engine milestone.
	return nil, errNotImplemented
}

// Name is a convenience for callers that just need the registered name.
func (d *DB) Name() string { return d.Spec.Name }

// Status returns the most recently observed health state.
func (d *DB) Status() Status {
	if v := d.status.Load(); v != nil {
		return v.(Status)
	}
	return StatusUnhealthy
}

// InFlight returns the current number of queries the engine has in flight
// against this DB. Used by /admin/databases and the
// adbswitcher_db_in_flight gauge.
func (d *DB) InFlight() int64 { return d.inFlight.Load() }

// Close terminates the underlying *sql.DB and releases any resources held
// by this pool entry. After Close, calls to Exec/Query will fail.
func (d *DB) Close() error {
	if d.sql == nil {
		return nil
	}
	return d.sql.Close()
}

// QueryContext, ExecContext, and PingContext let *DB satisfy the engine's
// Executor interface (engine.Executor) without engine importing pool.
// They also bracket each call with the in-flight gauge so /admin/databases
// reports an honest count even before we wire the rate limiter.
//
// Calling these on a *DB whose sql field is nil (i.e. the placeholder
// constructor that ships with the M1 skeleton) returns sql.ErrConnDone so
// callers can classify it as db_unavailable rather than panicking.
func (d *DB) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if d == nil || d.sql == nil {
		return nil, sql.ErrConnDone
	}
	d.inFlight.Add(1)
	defer d.inFlight.Add(-1)
	return d.sql.QueryContext(ctx, query, args...)
}

func (d *DB) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if d == nil || d.sql == nil {
		return nil, sql.ErrConnDone
	}
	d.inFlight.Add(1)
	defer d.inFlight.Add(-1)
	return d.sql.ExecContext(ctx, query, args...)
}

func (d *DB) PingContext(ctx context.Context) error {
	if d == nil || d.sql == nil {
		return sql.ErrConnDone
	}
	return d.sql.PingContext(ctx)
}

// errNotImplemented is the placeholder error returned by stub methods so
// callers don't accidentally treat a successful return as the contract.
var errNotImplemented = errPlaceholder("pool: not implemented")

type errPlaceholder string

func (e errPlaceholder) Error() string { return string(e) }
