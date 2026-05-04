# Scaling & throttling

This document covers two related but distinct topics:

1. **Throttling** — keeping a single database from being pegged by an
   uncoordinated flood of clients. This is the primary value proposition
   of the switcher.
2. **Scaling** — adding capacity to the switcher itself, vertically and
   horizontally.

## 1. Throttling layers

Each task passes through three throttling layers before it touches a DB:

```
client ──▶ ingress (admission) ──▶ priority queue (backpressure)
        ──▶ rate limiter (per-DB tokens) ──▶ semaphore (= MaxOpenConns) ──▶ DB
```

### 1.1 Admission control (ingress)

- Per-priority queue depth caps in `queue.max_depth_per_priority`.
- When a queue is full, ingress returns **429 queue_full** synchronously.
  The client owns the retry decision (they may downgrade priority, back
  off, or surface the failure to their own caller).
- The submitter knowing immediately that they were rejected — instead of
  the work disappearing into a slow queue — is more valuable than any
  buffering we could add.

### 1.2 Priority queue (backpressure)

- Bounded ring buffers per priority. No single priority can exhaust
  another's headroom.
- Lower priorities have *smaller* default caps because slow background
  jobs should not consume gigabytes of RAM holding pending SQL.
- Queue depth is exported as `adbswitcher_task_queue_depth{priority=...}`,
  which is the recommended HPA signal.

### 1.3 Rate limiter (per-DB token bucket)

- `golang.org/x/time/rate` token bucket per registered database.
- `rate_limit_per_second: 0` disables (default for high-throughput OLTP).
- Useful when the DB has external SLAs (e.g. a managed warehouse with
  query-per-minute pricing) or when a single noisy DB is shared with
  non-switcher consumers.
- Tokens are acquired *after* the dispatcher selects a DB but *before*
  the engine acquires a connection. Throttling waits show up as
  `adbswitcher_db_rate_limit_throttled_total`.

### 1.4 Connection semaphore (`MaxOpenConns`)

- The hard upper bound on simultaneous queries against one DB.
- Implemented for free by `database/sql`'s connection pool: when all
  connections are checked out, additional `Query`/`Exec` calls block
  until one is returned (or the context cancels).
- This is the primary "do not peg the DB" knob. The other layers are
  there to prevent unbounded queueing *behind* the semaphore.

### 1.5 Statement timeout

- Per-DB `statement_timeout_seconds` is enforced via
  `context.WithTimeout` around each `Query`/`Exec`.
- For Postgres, we additionally `SET LOCAL statement_timeout` so the
  server kills the query if our context cancellation race-loses.
- Timed-out tasks are reported to the client as `status: "timeout"`.

### 1.6 What we deliberately do NOT do in v1

- **No adaptive concurrency.** We don't AIMD the connection cap based on
  observed latency. This is a tempting next step (e.g.
  `vitess/discoveryservice` or Netflix's concurrency-limits algorithm),
  but it adds a control loop that is hard to reason about. Operators
  pick a fixed cap and observe.
- **No per-tenant fairness.** A single client can exhaust a priority
  queue. Multi-tenant fairness needs separate queues keyed off tenant —
  out of scope until we have a tenant abstraction.
- **No query cost estimation.** Heavy and trivial queries count the same
  against the rate limiter. A future hook can wrap `EXPLAIN` output to
  weight tokens.

## 2. Vertical scaling (one switcher, more capacity)

Levers, in order of "most likely to help":

| Lever                                    | What it changes                                | Watch                            |
|------------------------------------------|------------------------------------------------|----------------------------------|
| `databases[].max_open_conns`             | Max parallel queries per DB                    | DB CPU, lock contention          |
| `databases[].rate_limit_per_second`      | Smooths bursts                                 | `db_rate_limit_throttled_total`  |
| `callback.max_concurrent_deliveries`     | Parallel POSTs to clients                      | callback latency P95             |
| `queue.max_depth_per_priority`           | How much to absorb before rejecting            | RAM, queue wait P95              |
| `queue.dispatcher_weights`               | Relative service rate per priority             | per-priority wait time           |
| GOMAXPROCS / container CPU               | Scheduler parallelism                          | CPU steal, GC pause              |

Rule of thumb for sizing one switcher:
- Engine workers ≈ `Σ MaxOpenConns` across DBs. Each worker is cheap
  (one goroutine + one conn handle) — typically thousands fit in <1 GiB.
- Callback worker pool ≈ `2 × callback.max_concurrent_deliveries`.
- Queue memory ≈ `Σ priority_caps × avg_envelope_bytes`. With 30 KiB
  envelopes and the default caps, ≈ 1.2 GiB worst case.

If GC pauses become a problem, the result-set materialization is the
likely culprit. Stream rows instead of materializing — a v2 task.

## 3. Horizontal scaling (more switchers)

The switcher is **stateless across instances** in v1. Multiple replicas
behind a TCP / HTTP load balancer Just Work, with two caveats:

### 3.1 Per-DB throttle budget must be split

`MaxOpenConns` and `rate_limit_per_second` are *per process*. With N
switcher replicas, the actual DB-side concurrency is up to
`N × MaxOpenConns`. Two options:

- **Static split (v1):** operator sets `MaxOpenConns = total_budget / N`
  in each replica's config. Simple, works, requires re-tuning when N
  changes (or templating via Helm/Kustomize).
- **Cooperative throttling (future):** a shared token bucket in Redis or
  a dedicated coordinator. Adds latency and a SPOF unless designed
  carefully.

Until we ship cooperative throttling, **avoid HPAs that scale switchers
out without re-templating per-DB caps.** Prefer scaling out by adding
DBs (which the dispatcher will use) over adding switchers behind a
single DB.

### 3.2 Queue is not shared

A task lands on whichever switcher the LB picks. If that switcher
crashes before the task is dispatched, the task is gone. The client
will not receive a callback. Mitigations:

- **Clients implement bounded retry**, keyed off the `query_uid` they
  generated, so they can detect "no callback within T seconds" and
  re-submit.
- **v2: external durable queue** (Redis Streams or Kafka) behind the
  `Queue` interface. The in-memory implementation becomes a dev/test
  default.

### 3.3 Sticky sessions

Not required and not recommended. Tasks are independent units of work;
spreading them uniformly is a feature.

## 4. Capacity planning checklist

Before turning on a new database:

- [ ] What's its sustained QPS budget?  → set `rate_limit_per_second`.
- [ ] What's its concurrent-query budget? → set `max_open_conns`.
- [ ] What's the longest tolerable single query? → set `statement_timeout_seconds`.
- [ ] At what queue wait does this workload stop being useful? → tune
      `max_depth_per_priority` for the priorities that target this DB.
- [ ] Is the result set size predictable? Until we ship a result-size
      cap, very large `SELECT *` queries can OOM the switcher.

## 5. Failure modes & their throttle interactions

| Scenario                                | Switcher behavior                              | Recovery                          |
|-----------------------------------------|------------------------------------------------|-----------------------------------|
| DB latency doubles                      | Engine workers occupied longer; queue grows; eventually 429s. | DB-side fix; switcher self-recovers. |
| DB returns errors fast                  | Engine churns; rate limiter unaffected; clients see `db_error` callbacks. | Application error; switcher healthy. |
| One client floods one priority          | That priority's queue fills first; **other priorities unaffected** (this is the design).  | Client back-off (per 429).        |
| Callback URL hangs (slow client)        | One callback worker blocks for `request_timeout_seconds`. With many such clients, callback pool saturates while engines idle. | Trigger to split out callback sender (DEPLOYMENT.md §1.2). |
| Cosmic event: all DBs gone              | Readiness flips; LB drains; existing queue tasks fail with `db_unavailable` callbacks. | DB recovery.                      |

## 6. Open questions

- **HPA signal.** `task_queue_depth` is intuitive; `task_queue_wait_seconds`
  P95 is more behavior-aligned. Pick one default for the Helm chart.
- **Cooperative throttle.** Worth building before multi-switcher
  deployments become routine.
- **Adaptive concurrency.** Worth prototyping when the operator burden
  of fixed-cap tuning becomes visible.
- **Result streaming.** A `result_chunk_callback_url` for paged delivery
  would let large queries bypass the in-memory cap.
