# Architecture

> Audience: engineers building or operating the ADB Switcher.
> Read [`INTERFACES.md`](INTERFACES.md) for the wire formats and
> [`DECISIONS.md`](DECISIONS.md) for the rationale behind each choice.

## 1. Goals & non-goals

### Goals
1. **Decouple clients from databases.** Clients send SQL + a callback URL and
   forget about it. The switcher takes responsibility for queueing,
   throttling, executing, and pushing back results.
2. **Prevent the database from being pegged.** Every registered database has
   a hard cap on simultaneous queries and an optional rate limit. When the
   load exceeds capacity, work backs up in the switcher's own priority
   queues — never in the database connection pool.
3. **Honor priority.** Tasks carry an integer priority 1–10 (10 = highest).
   The dispatcher serves higher priorities preferentially while guaranteeing
   that low priorities still make forward progress.
4. **Async by design.** Submission is fire-and-forget from the HTTP client's
   perspective. Results arrive on the client's own HTTP endpoint.
5. **Dynamic database membership.** Databases can be added and removed at
   runtime without restarting the switcher.

### Non-goals (for v1)
- Multi-statement transactions (single auto-commit statements only).
- Cross-database joins / federated queries.
- Result-set streaming or pagination (full result sets returned in one
   callback POST; large results are an explicit out-of-scope risk — see
   "Open questions" below).
- Multi-tenant authn/authz (assumed to live in front of the switcher for v1).
- Persistent durable queues (in-memory only — see [`DECISIONS.md` ADR-003](DECISIONS.md)).

## 2. System diagram

```
                            Client                                   Database fleet
                              │                                           │
        (1) POST /v1/tasks    │                                           │
        ────────────────────▶ │                                           │
                              │                                           │
                ┌─────────────▼──────────────┐                            │
                │  Ingress HTTP server       │                            │
                │  - validates envelope      │                            │
                │  - assigns to priority Q   │                            │
                └─────────────┬──────────────┘                            │
                              │                                           │
                ┌─────────────▼──────────────┐                            │
                │  Priority queues (1..10)   │  ◀─── backpressure         │
                │  (in-memory, bounded)      │       (queue full → 429)   │
                └─────────────┬──────────────┘                            │
                              │                                           │
                ┌─────────────▼──────────────┐                            │
                │  Dispatcher                │                            │
                │  - weighted priority pick  │                            │
                │  - resolves database_hint  │                            │
                │  - dispatches to DB pool   │                            │
                └─────────────┬──────────────┘                            │
                              │                                           │
                ┌─────────────▼──────────────┐                            │
                │  Engine (per DB)           │                            │
                │  - rate limiter (tokens)   │                            │
                │  - semaphore = MaxOpenConns│   (4) execute SQL          │
                │  - statement timeout       │  ─────────────────────────▶│
                │  - workers grab conns      │                            │
                │                            │   (5) result rows          │
                │                            │  ◀─────────────────────────│
                └─────────────┬──────────────┘                            │
                              │                                           │
                ┌─────────────▼──────────────┐                            │
                │  Callback sender           │                            │
                │  - stringifies all values  │                            │
                │  - POSTs JSON to           │                            │
                │    client.callback_url     │  (6) POST result JSON      │
                │  - bounded retries         │  ─────────────────────────────────────▶ Client
                └────────────────────────────┘
```

## 3. Components

### 3.1 Ingress (`internal/ingress`)
Single-purpose HTTP server. Validates the task envelope, assigns a server-side
receive timestamp, and enqueues into the priority queue corresponding to the
task's `priority`. Responds 202 (queued) or 429 (queue full) — see
[`INTERFACES.md`](INTERFACES.md) for full status table.

### 3.2 Priority queue (`internal/queue`)
Defined as an interface (`Queue` + `Lease`) so multiple backends can plug
in without touching the dispatcher or the engine. Two backends:

- **`internal/queue/inmem`** — N FIFO ring buffers, one per priority.
  Default for unit tests and developer workflows. Does not survive
  process restart.
- **`internal/queue/pg`** — PostgreSQL-backed (single table, `SELECT
  ... FOR UPDATE SKIP LOCKED`, `LISTEN/NOTIFY`). The **production
  backend** (see [`QUEUE.md`](QUEUE.md) and ADR-013).

Both implementations honor the per-client ordering invariant from
ADR-012: at most one in-flight task per `client_id`, and same-client
tasks execute in submission order regardless of priority.

The interface uses a `Claim`/`Lease` shape (rather than a bare `Pop`
returning a task) so the queue can track in-flight work, enforce
lease expiration, and cleanly model Ack/Nack semantics — see
[`INTERFACES.md` §4](INTERFACES.md) for the wire-stable signature.

### 3.3 Dispatcher (`internal/dispatcher`)
Single goroutine per `Queue`. On each iteration it `Claim`s the next
ready task from the queue, resolves the destination database via the
registry (`task.DatabaseHint`), and hands the resulting `Lease` to the
matching engine. The engine takes ownership of the lease and is
responsible for `Ack`/`Nack`-ing it.

If `database_hint` does not match any registered database, the
dispatcher synthesizes a `routing_failed` result, hands it to the
callback sender, and `Ack`s the lease itself so the queue does not
retry.

Priority scheduling depends on the backend:
- **In-memory backend:** weighted lottery over priorities (see
  `dispatcher_weights` in config). Anti-starvation is structural —
  even priority 1 has non-zero weight.
- **PG backend:** strict descending priority, FIFO within priority,
  via `ORDER BY priority DESC, enqueued_at` in the claim query. If
  low-priority starvation becomes a problem in production, we add an
  outer scheduler that injects weighted hints into the claim. See
  [`SCALING.md`](SCALING.md).

### 3.4 Registry (`internal/registry`)
Concurrent-safe map of `name → *pool.DB`. Exposes:

```go
type Registry interface {
    Add(ctx context.Context, spec config.DatabaseSpec) error  // idempotent
    Remove(ctx context.Context, name string) error            // drains then closes
    Get(name string) (*pool.DB, bool)
    List() []*pool.DB
    SubscribeChanges() <-chan ChangeEvent                     // for dispatcher cache
}
```

`Remove` enters a **drain** state: stops accepting new dispatches for that DB,
waits for in-flight queries to finish (bounded by a configurable timeout),
then closes the underlying `*sql.DB`.

### 3.5 Database pool (`internal/pool`)
Thin wrapper around `database/sql.DB`. Owns the per-DB throttle primitives:

- `MaxOpenConns` on the `*sql.DB` itself — this is the real concurrency cap.
- A `golang.org/x/time/rate.Limiter` token bucket — optional second-order
  rate limit (queries / second).
- Per-statement context timeout (`statement_timeout_seconds`).
- Health probe goroutine (periodic `Ping`) that updates a `Healthy()` flag
  surfaced via metrics.

### 3.6 Engine (`internal/engine`)
The execution loop. One engine instance per registered database. It:

1. Pulls tasks from the dispatcher's outbound channel for that DB.
2. Acquires a rate-limit token (blocks if rate-limited).
3. Calls `pool.Exec` or `pool.Query` depending on the SQL classification.
4. Materializes the result set into the canonical
   `[]string` × `[]string` shape (see [`INTERFACES.md`](INTERFACES.md)).
5. Hands `(task, result)` to the callback sender.

Read/write classification for v1 is a simple prefix check on the first
non-comment SQL token (`SELECT|WITH|SHOW|EXPLAIN` → read; everything else →
write). This is enough for routing decisions and for metrics labelling.
A real SQL parser can replace it later.

### 3.7 Callback sender (`internal/callback`) — outbox worker
The sender role is a worker pool that drains the `adb_results` outbox
(populated by executors as part of their Ack transaction; see
[`QUEUE.md`](QUEUE.md) §4 and §10). Each sender worker:

1. `Claim`s an outbox row via `SELECT … FOR UPDATE SKIP LOCKED`.
2. POSTs the row's `payload` JSON to its `callback_url` using a
   long-lived `http.Client` with a tuned `Transport`.
3. On 2xx, `DELETE`s the outbox row.
4. On 408 / 429 / 5xx / no response, `Nack`s with exponential backoff;
   the sweeper / next claim retries it.
5. On other 4xx, `Nack`s with `attempts := max_attempts` so the row
   moves straight to `state='dead'` (the client said "no").

There is **no in-process queue between executor and sender**. The
outbox is the queue. This means slow clients only back up against
the outbox depth, never against the executor or the target DB.

See [`DECISIONS.md` ADR-014](DECISIONS.md) for the rationale and
[`QUEUE.md`](QUEUE.md) §10 for the exact SQL.

### 3.8 Admin (`internal/admin`)
Separate HTTP listener on its own port (so it can be firewalled away from
clients). Exposes:

- `POST   /admin/databases`        — add a database at runtime
- `DELETE /admin/databases/{name}` — drain + remove
- `GET    /admin/databases`        — list with status & throttle stats
- `GET    /admin/queues`           — per-priority depths
- `GET    /admin/stats`            — aggregate counters
- `GET    /healthz`                — liveness (process is up)
- `GET    /readyz`                 — readiness (≥1 healthy DB + ingress up)
- `GET    /metrics`                — Prometheus exposition

### 3.9 Composition root (`internal/server`)
Constructs and wires every component, enforces shutdown order:
ingress → dispatcher → engines → callbacks → registry → metrics. This is the
*only* place where concrete types are bound to interfaces.

## 4. Concurrency model

| Goroutine                     | Count                       | Owned state                    |
|-------------------------------|-----------------------------|--------------------------------|
| Ingress HTTP handlers         | net/http default             | per-request                   |
| Admin HTTP handlers           | net/http default             | per-request                   |
| Dispatcher                    | 1 per `Queue`                | weighted-lottery state        |
| Engine workers                | `MaxOpenConns` per DB        | one task at a time            |
| Callback senders              | `max_concurrent_deliveries`  | one delivery at a time        |
| Registry health probes        | 1 per DB                     | last-ping timestamp           |

State sharing rules:
- **Queue state** is owned by the queue; everyone else uses Push/Pop.
- **Registry** is the only thing that mutates the DB set.
- **Pools** are immutable after Add; `*sql.DB` handles its own internal sync.
- **Metrics** uses `prometheus.Collector` which is concurrency-safe.

No global mutable state. No `sync.Once`-hidden singletons.

## 5. Data flow (happy path)

1. Client `POST /v1/tasks` with envelope.
2. Ingress validates → `Queue.Push(task)`.
3. Ingress responds 202 with `{query_uid, status: "queued"}`.
4. Dispatcher pops task → looks up `Registry.Get(task.DatabaseHint)`.
5. Engine for that DB acquires rate-limit token + a connection.
6. Engine executes SQL with statement timeout.
7. Engine materializes rows to `[][]string`, builds `Result`.
8. Callback sender POSTs result JSON to `task.CallbackURL`.
9. Client's HTTP server receives JSON → invokes the user-supplied callback.

## 6. Data flow (error paths)

| Failure                          | Where caught                | Result delivered to client?       |
|----------------------------------|-----------------------------|-----------------------------------|
| Malformed envelope               | Ingress validation          | No — synchronous 400 to submitter |
| Queue full at submitter's prio   | Ingress / Queue.Push        | No — synchronous 429              |
| Unknown `database_hint`          | Dispatcher                  | Yes — `status: "routing_failed"`  |
| DB unhealthy at dispatch time    | Dispatcher / Engine         | Yes — `status: "db_unavailable"`  |
| SQL error (syntax, FK, etc.)     | Engine                      | Yes — `status: "db_error"`        |
| Statement timeout                | Engine                      | Yes — `status: "timeout"`         |
| Callback URL unreachable         | Callback sender             | After retries: dead-letter + log  |
| Switcher process crash           | —                           | PG backend: lease expires, sweeper re-queues, another worker re-runs (at-least-once). In-memory backend: tasks lost. |

## 7. Open questions / decisions to revisit

- **Result sender as a separate process?** Currently in-process. If
  callback latency is dominated by slow clients, a sidecar reading from a
  local Redis/NATS queue isolates that blast radius. Trigger to revisit:
  P95 callback latency > 1s, *or* callback worker pool saturating.
- **Result sizing.** All-string materialization is simple but inflates
  memory and bandwidth. A row count or byte-size cap per result is a
  near-term necessity; behavior on overflow (`status: "result_too_large"`?
  truncation? streaming?) is undecided.
- **Outbox pattern for callbacks.** Today the engine hands the result
  directly to the callback sender. Persisting results to an outbox
  table would give callbacks the same at-least-once durability as
  tasks. Worth doing if callback dead-letters become an ops concern.
  (Resolved for tasks themselves by ADR-013.)
- **Multi-statement / transactional sessions.** Likely a separate "session"
  abstraction layered on top, not a v1 concern.
- **SQL classification.** Prefix-based for v1; a proper parser
  (`pg_query_go`, etc.) becomes worthwhile if we move to read/write
  routing or row-count estimation.
- **Cooperative throttling across multiple switcher instances.** v1 splits
  the per-DB budget statically (operator gives each instance its share).
  A coordinator (Redis token bucket, etc.) is a future-work item.
