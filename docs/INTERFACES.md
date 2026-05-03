# Interface specification

All wire formats are **HTTP + JSON**. UTF-8. Content-Type
`application/json` on every request and response body.

There are three distinct HTTP surfaces:

| Surface  | Default port | Purpose                                                          |
|----------|--------------|------------------------------------------------------------------|
| Ingress  | `:8080`      | Clients submit tasks here.                                       |
| Callback | client-supplied | Switcher POSTs results to a URL the client provided in each task. |
| Admin    | `:8081`      | Admin/operations: dynamic DB membership, health, metrics.        |

Ingress and admin run on **different ports** so the admin surface can be
firewalled away from end clients.

---

## 1. Ingress API

### 1.1 `POST /v1/tasks` — submit a task

#### Request body

```json
{
  "query_uid":      "8a3b...-uuid",          // required, client-generated, unique
  "callback_url":   "http://10.0.0.5:9090/results",
                                              // required, where the switcher
                                              // will POST the result JSON
  "client_id":      "billing-service-pod-7",  // optional but recommended; the
                                              // queue uses it to enforce
                                              // per-client FIFO (ADR-012). If
                                              // omitted, switcher derives it
                                              // from callback_url's host:port.
  "sql":            "SELECT id, name FROM users WHERE id = $1",
                                              // required, single statement
  "args":           ["42"],                   // optional, parameterized query
                                              // arguments. Values are accepted
                                              // as JSON strings/numbers/bools/null
                                              // and passed through to the driver.
  "priority":       7,                        // required, 1..10, 10 = highest
  "database_hint":  "primary",                // required in v1 — name of the
                                              // registered database to target
  "deadline_ms":    30000,                    // optional, total budget end-to-end
                                              // (queue + execute + callback);
                                              // 0 or absent = use server default
  "labels": {                                 // optional, opaque key/value pairs
    "trace_id": "abc-123",                    // copied verbatim into the result
    "tenant":   "acme"                        // useful for tracing & dashboards
  }
}
```

#### Ordering semantics

- The switcher guarantees that two tasks sharing the **same** `client_id`
  execute in the order they were submitted. At most one task per
  `client_id` is in flight at any moment.
- Priority orders tasks **across** different `client_id` values, never
  **within** one. A high-priority task from client X queued behind X's
  low-priority in-flight task waits.
- A client that wants different priorities of its own work to preempt
  one another should use distinct `client_id` values, e.g.
  `"billing:reads"` and `"billing:writes"`.
- See [`DECISIONS.md` ADR-012](DECISIONS.md) for the full rationale.

#### Validation rules

| Field           | Rule                                                                |
|-----------------|---------------------------------------------------------------------|
| `query_uid`     | non-empty string ≤ 128 chars, must be unique within de-dup window   |
| `callback_url`  | valid http(s) URL, scheme `http` or `https`                         |
| `sql`           | non-empty, ≤ 64 KiB, single statement (no `;` separators in v1)     |
| `args`          | optional array of scalars                                           |
| `priority`      | integer 1..10 (inclusive)                                           |
| `database_hint` | name of a database currently in the registry                        |
| `deadline_ms`   | integer ≥ 0; clamped to `min(deadline_ms, queue_max_wait+timeout)`  |
| `labels`        | up to 16 entries, key & value ≤ 128 chars each                      |
| `client_id`     | optional, ≤ 256 chars; if omitted, defaults to `"url:<scheme>://<host>"` derived from `callback_url` |

#### Synchronous responses

| HTTP | Meaning              | Body                                                      |
|------|----------------------|-----------------------------------------------------------|
| 202  | Accepted, queued     | `{"query_uid":"...","status":"queued"}`                   |
| 400  | Bad envelope         | `{"error":{"code":"bad_request","message":"..."}}`        |
| 404  | Unknown DB hint      | `{"error":{"code":"unknown_database","message":"..."}}`   |
| 409  | Duplicate query_uid  | `{"error":{"code":"duplicate","message":"..."}}` (window) |
| 413  | SQL too large        | `{"error":{"code":"too_large","message":"..."}}`          |
| 429  | Queue full at prio   | `{"error":{"code":"queue_full","message":"..."}}`         |
| 503  | Switcher draining    | `{"error":{"code":"draining","message":"..."}}`           |

A 2xx response means the task is **owned by the switcher** — the client must
expect a result on its callback URL (success or failure) unless the
switcher process crashes (see ARCHITECTURE.md §6).

A non-2xx response means the task was **rejected** — the client owns retry.

---

## 2. Callback API (switcher → client)

The switcher POSTs result JSON to the URL the client supplied in
`callback_url`. The client is expected to accept any 2xx response; the
switcher treats anything else as a failure and retries per
`callback.max_retries`.

### 2.1 `POST {callback_url}` — result delivery

#### Request body

```json
{
  "query_uid":     "8a3b...-uuid",            // copied from the task
  "status":        "ok",                      // see status enum below
  "database":      "primary",                 // which DB executed it
  "elapsed_ms":    42,                        // wall-clock time in the engine
  "queued_ms":     7,                         // wall-clock time in the queue
  "columns":       ["id", "name"],            // null/omitted for non-SELECT
  "rows":          [["42","Ada Lovelace"]],   // see "All-string rule" below
  "rows_affected": 0,                         // for INSERT/UPDATE/DELETE
  "error": {                                  // null/omitted on success
    "code":    "db_error",
    "message": "duplicate key value violates unique constraint \"users_pkey\""
  },
  "labels": {                                 // copied verbatim from the task
    "trace_id": "abc-123",
    "tenant":   "acme"
  }
}
```

#### Status enum

| value             | meaning                                                          |
|-------------------|------------------------------------------------------------------|
| `ok`              | Query executed; rows / rows_affected populated.                  |
| `db_unavailable`  | DB was registered but not reachable at execution time.           |
| `db_error`        | DB returned an error (syntax, constraint, etc.). See `error`.    |
| `timeout`         | `statement_timeout_seconds` exceeded.                            |
| `routing_failed`  | DB hint pointed to a DB removed between submit and dispatch.     |
| `cancelled`       | Switcher was draining; task aborted before execution.            |

#### All-string rule

Every cell in `rows` is a JSON **string**, regardless of the column's SQL
type. This is a deliberate simplification:

- Avoids JSON's lossy number representation (large `int64`, `numeric`).
- Avoids ambiguity about `NULL` vs. zero values — `NULL` is encoded as
  the JSON literal `null`, not the empty string.
- Keeps multi-language client decoding trivial.

The switcher uses `database/sql`'s `RawBytes` / `[]byte` scanning and then
casts to string per column. Binary BYTEA values are base64-encoded.

#### Duplicate-delivery semantics — your callback handler must be idempotent

Callbacks are delivered **at-least-once**. The same `query_uid` may be
POSTed to your callback URL more than once. This is unavoidable in any
crash-recoverable system that does not require two-phase commit on the
client side, and we deliberately chose lost > duplicate (ADR-013, ADR-014).

The duplication window is small. A duplicate delivery requires all of:

1. A sender claims an outbox row.
2. POSTs the payload, gets a 2xx from the client.
3. **Crashes before completing the row's DELETE.**

If the sender survives long enough, it always either DELETEs (success) or
Nacks (failure) before its lease expires. The race window is the
millisecond range between "client returned 2xx" and "DELETE committed in
the switcher PG."

**What you must do.** Your callback handler keys off `query_uid` and
treats a second arrival of the same `query_uid` as a no-op. The Go and
Python client libraries (`clients/`) do this for you: they maintain a
pending-callback table keyed by `query_uid` and invoke your user-supplied
callback exactly once per `query_uid` they have not yet seen. If you
implement your own client, replicate that pattern.

**What you must not do.** Do not assume that a callback received implies
"this is the first time the switcher told me about this result." If your
processing has side effects (e.g. credit a user's account, mutate
external state), wrap them in your own idempotency layer keyed off
`query_uid`.

This is not a workaround for an unfinished feature; it is the cost of
the durability guarantee we chose. The same applies to every modern
at-least-once message bus.

#### Client expected response

| HTTP    | Switcher behavior                                              |
|---------|----------------------------------------------------------------|
| 2xx     | Delivery successful; metric incremented; nothing more to do.   |
| 408     | Treated as transient; retried.                                 |
| 429     | Treated as transient; retried with extra backoff.              |
| 5xx     | Treated as transient; retried.                                 |
| 4xx     | Treated as **permanent**; logged + dead-letter metric; no retry. |
| no resp | Treated as transient; retried.                                 |

---

## 3. Admin API

### 3.1 `GET /admin/databases` — list

```json
{
  "databases": [
    {
      "name":   "primary",
      "driver": "pgx",
      "status": "healthy",         // healthy | unhealthy | draining
      "max_open_conns":   16,
      "in_flight_queries": 3,
      "rate_limit_per_second": 200,
      "last_ping_ms":     12,
      "added_at":         "2026-05-02T19:42:11Z"
    }
  ]
}
```

### 3.2 `POST /admin/databases` — add

```json
{
  "name":   "reporting",
  "driver": "pgx",
  "dsn":    "postgres://...",
  "max_open_conns":   4,
  "max_idle_conns":   2,
  "conn_max_lifetime_seconds": 1800,
  "rate_limit_per_second": 20,
  "statement_timeout_seconds": 120
}
```

| HTTP | Meaning                                                           |
|------|-------------------------------------------------------------------|
| 201  | Added; ping succeeded.                                            |
| 200  | Already exists with identical spec (idempotent).                  |
| 400  | Spec invalid.                                                     |
| 409  | Name in use with **different** spec.                              |
| 502  | Unable to ping the DB; not added.                                 |

### 3.3 `DELETE /admin/databases/{name}` — drain & remove

Optional query parameter: `?drain_timeout_seconds=60` (default 30).

| HTTP | Meaning                                                           |
|------|-------------------------------------------------------------------|
| 202  | Drain initiated; final completion via metric / next list call.    |
| 200  | Drain complete; pool closed.                                      |
| 404  | No such DB.                                                       |
| 504  | Drain timeout exceeded; pool force-closed and in-flight aborted.  |

### 3.4 `GET /admin/queues` — depths

```json
{
  "depths": {
    "1": 0, "2": 0, "3": 12, "4": 0, "5": 88,
    "6": 0, "7": 4, "8": 0, "9": 0, "10": 1
  },
  "oldest_age_ms": {
    "5": 1340, "10": 30
  }
}
```

### 3.5 `GET /admin/stats` — aggregate counters

```json
{
  "uptime_seconds": 13298,
  "tasks_submitted":   12345,
  "tasks_executed":    12200,
  "tasks_rejected":    87,
  "tasks_failed":      58,
  "callbacks_sent":    12200,
  "callbacks_failed":  3,
  "callbacks_dead":    1
}
```

### 3.6 `GET /healthz` — liveness

200 with body `OK` while the process is up. Never depends on databases.

### 3.7 `GET /readyz` — readiness

200 with body `READY` if the ingress server is listening **and** at least
one registered database is healthy. 503 otherwise. Use this for the load
balancer's "remove from rotation" check.

### 3.8 `GET /metrics` — Prometheus

Standard `/metrics` exposition. Headline metrics:

| Metric                                          | Type       | Labels                |
|-------------------------------------------------|------------|-----------------------|
| `adbswitcher_tasks_submitted_total`             | counter    | `priority`            |
| `adbswitcher_tasks_rejected_total`              | counter    | `priority`, `reason`  |
| `adbswitcher_tasks_executed_total`              | counter    | `database`, `kind`    |
| `adbswitcher_task_queue_depth`                  | gauge      | `priority`            |
| `adbswitcher_task_queue_wait_seconds`           | histogram  | `priority`            |
| `adbswitcher_db_in_flight`                      | gauge      | `database`            |
| `adbswitcher_db_query_seconds`                  | histogram  | `database`, `kind`    |
| `adbswitcher_db_rate_limit_throttled_total`     | counter    | `database`            |
| `adbswitcher_callback_attempts_total`           | counter    | `outcome`             |
| `adbswitcher_callback_seconds`                  | histogram  | —                     |
| `adbswitcher_callback_dead_letters_total`       | counter    | —                     |

`kind` ∈ `{read, write}`.

---

## 4. Internal Go interfaces (stable)

The following Go interfaces are part of the **internal contract** and will
be honored across milestones. Concrete types may evolve.

```go
// internal/queue
type Queue interface {
    // Push inserts a task. Returns ErrFull on per-priority backpressure,
    // ErrDuplicate if query_uid already exists, ErrClosed after shutdown.
    Push(ctx context.Context, t *task.Task) error

    // Claim blocks until a task is available whose client_id has no
    // currently-claimed task. The returned Lease is owned by the caller
    // until Ack or Nack is called (or the lease expires).
    Claim(ctx context.Context, workerID string) (Lease, error)

    // Depths returns per-priority queued counts for /admin/queues.
    Depths() map[task.Priority]int

    // EnsureSchema is a one-shot idempotent setup hook. No-op for
    // in-memory; runs CREATE TABLE / CREATE INDEX for PG.
    EnsureSchema(ctx context.Context) error

    Close() error
}

// Lease is the handle a worker holds for a claimed task. Exactly one of
// Ack / Nack must be called for each Lease (or the sweeper will reclaim
// after the lease expires). See docs/QUEUE.md §4 for the full protocol.
type Lease interface {
    Task() *task.Task

    // Heartbeat extends the lease by the queue's configured lease window.
    // Returns an error if the lease was already lost.
    Heartbeat(ctx context.Context) error

    // Ack finalizes the task with the given result. The result is
    // delivered to the client via callback. Passing nil is allowed for
    // routing_failed or cancellation paths where no result body exists.
    //
    // Implementation contract: a non-nil result MUST end up in the
    // outbox before Ack returns. In PG this is a single transaction
    // (DELETE adb_tasks + INSERT adb_results + INSERT adb_query_uid_log).
    // In the in-memory backend it is an append under the same mutex.
    Ack(ctx context.Context, result *task.Result) error

    // Nack returns the task to the queue for retry (or to the dead-letter
    // state if attempts are exhausted). reason is recorded as last_error.
    Nack(ctx context.Context, reason string) error
}

// internal/outbox — sender-side contract over result delivery
type Outbox interface {
    Claim(ctx context.Context, workerID string) (DeliveryLease, error)
    Depth() int
    EnsureSchema(ctx context.Context) error
    Close() error
}

type DeliveryLease interface {
    Result() *task.Result
    CallbackURL() string
    Heartbeat(ctx context.Context) error
    Ack(ctx context.Context) error                          // delivered → DELETE row
    Nack(ctx context.Context, reason string) error          // failed → backoff + retry
}

// internal/registry
type Registry interface {
    Add(ctx context.Context, spec config.DatabaseSpec) error
    Remove(ctx context.Context, name string, drainTimeout time.Duration) error
    Get(name string) (*pool.DB, bool)
    List() []*pool.DB
    SubscribeChanges() <-chan ChangeEvent
    Close(ctx context.Context) error
}

// internal/engine
//
// One Engine per registered database. The Engine is constructed by the
// composition root from a *pool.DB (which satisfies engine.Executor via
// QueryContext / ExecContext / PingContext). The dispatcher hands it
// *queue.Lease values, not bare tasks: the engine is responsible for
// finalizing the lease (Ack on success/expected failure, Nack on
// transient failure or graceful shutdown leftover).
type Engine interface {
    // Submit blocks until a worker slot is free, ctx is cancelled, or
    // the engine has begun shutdown (returns ErrShuttingDown so the
    // dispatcher can Nack the lease back into the queue).
    Submit(ctx context.Context, lease queue.Lease) error

    // Run starts the worker pool and blocks until ctx is cancelled.
    // On shutdown it stops accepting Submits and Nacks any leases that
    // remained in the input channel.
    Run(ctx context.Context) error
}

// Executor is the engine's narrow view of a database. Decoupling it
// from *sql.DB / *pool.DB lets the engine be unit-tested against an
// in-test driver without standing up a real Postgres.
type Executor interface {
    QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
    ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
    PingContext(ctx context.Context) error
}

// internal/callback
//
// The callback Sender is the consumer side of the outbox. It runs a
// fixed-size worker pool that loops Claim → POST → Ack/Nack. Result
// classification follows §2.1 of this document: 2xx → Ack, 408/429/5xx
// → Nack (transient retry via the outbox), other 4xx → Ack (permanent
// dead-letter).
//
// In v1 the only call site is internal/server.Run. There is no
// per-result Send method; even routing_failed results flow through the
// outbox so there is exactly one delivery code path.
type Sender interface {
    Run(ctx context.Context, ob outbox.Outbox) error
}
```

#### Why dispatcher.routing_failed flows through the outbox

In an earlier draft the dispatcher invoked the callback sender directly
when a task's `database_hint` did not match any registered database.
That created two delivery code paths (one synchronous, one outbox-driven)
and made it possible to double-deliver during graceful shutdown. ADR-014
collapses the two: the dispatcher now `lease.Ack`'s the lease with a
synthetic `routing_failed` result, the inmem/PG backend appends it to
the outbox under the same atomic step it normally does, and the sender
picks it up on its next `Claim`. There is exactly one delivery path for
every result.

---

## 5. Open questions

- **Auth.** The current spec has no auth on any of the three surfaces. For
  v1 we assume network-level isolation (private VPC, mTLS sidecar, etc.).
  When/whether to add HMAC-signed task envelopes or bearer tokens is
  undecided.
- **Idempotent submissions.** `query_uid` could anchor a server-side
  dedup window so retried submissions don't double-execute. Not in v1.
- **Result-set size cap.** No limit today; we need one. Likely a
  byte-size cap with a distinct status `result_too_large` and an
  optional offset/limit hint in the task envelope.
- **Callback signature.** A `X-ADBSwitcher-Signature` HMAC header would
  let clients reject spoofed callbacks. Defer until auth story is set.
