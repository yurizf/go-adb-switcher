# Architecture Decision Records

Each ADR captures **context**, **decision**, and **consequences** for one
non-trivial choice. ADRs are append-only; if a decision is reversed, add a
new ADR that supersedes the old one rather than editing history.

Format: `ADR-NNN: short title — Status (Accepted | Superseded by ADR-MMM)`.

---

## ADR-001: HTTP+JSON over gRPC for all wire formats — Accepted

**Context.** We need wire formats for three surfaces: client → switcher
ingress, switcher → client callbacks, and operator → switcher admin. The
client-supplied callback delivery is intended to be implemented in
multiple languages (Python asyncio, Go, eventually others).

**Decision.** Use HTTP/1.1 + JSON for all three. No gRPC, no Protobuf,
no custom TCP framing in v1.

**Consequences.**
- ✅ Trivial to implement clients in any language with an HTTP server.
- ✅ Easy to debug with `curl`, browser, Postman.
- ✅ No code generation step in the build.
- ❌ Higher per-request CPU vs. binary protocols (acceptable: DB
  query latency dominates).
- ❌ JSON's lossy number representation forces the all-string row
  encoding (see ADR-004).
- A future ADR may introduce gRPC for high-throughput intra-DC clients
  while keeping HTTP+JSON for everyone else.

---

## ADR-002: Single-process monolith for v1 — Superseded by ADR-014

**Context.** The patent's design has multiple distinct logical
components (ingress, queue, message processing libraries, DB pools,
result correlator). Splitting them into separate processes is one
option; running them as goroutines in one process is another.

**Decision.** One Go process, `adbswitcher`, hosting every component as
goroutines coordinated by channels and shared in-memory state.

**Consequences.**
- ✅ Zero serialization overhead between components.
- ✅ Single binary, single config file, single set of metrics.
- ✅ Easy to reason about lifecycle.
- ❌ Cannot independently scale callback delivery vs. SQL execution.
  Mitigation: defined the `callback.Sender` interface so a sidecar can
  later replace the in-process implementation.
- ❌ Crash blast radius is the whole switcher. Mitigation: stateless
  across instances; horizontal scaling is the HA story.

Trigger to revisit: any of the conditions in DEPLOYMENT.md §1.2.

**Update.** ADR-014 supersedes this decision. Production now ships as
**three** Kubernetes Deployments (receiver / executor / sender) of the
same binary, decoupled by PG tables (queue + outbox). The monolith
remains as a developer mode (`--role=all`).

---

## ADR-003: In-memory bounded queues for v1 — Superseded in part by ADR-013

**Context.** Queues can be in-memory (fast, lossy on crash) or backed
by a durable store (Redis Streams, Kafka, disk WAL).

**Decision.** Bounded in-memory ring buffers per priority. Define
`queue.Queue` as an interface so a durable backend can drop in later.

**Consequences.**
- ✅ Lowest possible latency.
- ✅ No external dependency for v1.
- ❌ Tasks in the queue are lost on crash. Documented in
  ARCHITECTURE.md §6 and SCALING.md §3.2.
- ❌ Clients must own retry. We document this expectation in
  INTERFACES.md.
- A v2 ADR will choose between Redis Streams and Kafka for the durable
  backend based on operator preference.

**Update.** ADR-013 chose **PostgreSQL** as the production queue backend.
The in-memory implementation remains for unit tests and developer
workflows but is no longer the production story.

---

## ADR-004: All result-row values encoded as JSON strings — Accepted

**Context.** SQL result sets contain heterogeneous types: integers,
floats, decimals, dates, BYTEAs, nulls. JSON's number type cannot
losslessly carry `int64` ≥ 2^53 or arbitrary-precision `numeric`. The
target consumers are scripts in multiple languages where the
caller-side type ergonomics differ.

**Decision.** Every cell in the `rows` array is a JSON string.
`NULL` is encoded as the JSON literal `null`. Binary data is
base64-encoded. Column type metadata is *not* sent in v1.

**Consequences.**
- ✅ Lossless across all SQL types.
- ✅ Trivial to parse in any language: `[][]string`-equivalent.
- ❌ Clients lose type information. A `column_types` array could be
  added later if requested.
- ❌ Slightly larger payloads vs. native typing.

---

## ADR-005: Client supplies callback URL per-task — Accepted

**Context.** The patent's "ip:port" callback. We have to choose
between (a) static client registration ("client X always uses URL Y"),
(b) per-task URL, (c) bidirectional channel (WebSocket).

**Decision.** Per-task `callback_url` in the envelope.

**Consequences.**
- ✅ Stateless on the switcher side — no client registry to maintain.
- ✅ A single client can fan out to multiple receiver endpoints.
- ✅ Maps cleanly onto Go's HTTP server in a goroutine and Python's
  aiohttp app.
- ❌ Each task envelope carries the URL (a few extra bytes).
- ❌ Switcher must dial the client URL — networking must allow that
  direction. Operators are expected to design their network for it.

---

## ADR-006: PostgreSQL only for v1 — Accepted

**Context.** The patent envisions any RDBMS. Real systems usually
target one engine first.

**Decision.** PostgreSQL only, via `jackc/pgx/v5/stdlib` driver.
Other engines (`database/sql` is engine-agnostic so it's mostly a
matter of registering drivers) can be added with build tags later.

**Consequences.**
- ✅ One DSN format to validate.
- ✅ One SQL dialect to test against.
- ✅ Postgres-specific knobs (e.g. `SET LOCAL statement_timeout`) are
  fair game.
- ❌ Multi-engine routing decisions deferred.

---

## ADR-007: Routing by `database_hint` only in v1 — Accepted

**Context.** The patent uses message processing libraries that can
inspect the request and select a database. We can do the same, or
something simpler.

**Decision.** Each task envelope carries a `database_hint` naming the
target DB. The switcher routes by exact name. SQL parsing-based or
rule-based routing are deferred.

**Consequences.**
- ✅ Simple, explicit, easy to test.
- ✅ Clients have full control over which DB sees which query.
- ❌ Clients must know the topology — partial loss of the patent's
  "transparent partitioning" benefit.
- The `internal/dispatcher` router is implemented behind a small
  interface so smarter routers can replace it without API churn.

---

## ADR-008: Per-priority FIFO with weighted-lottery dispatcher — Accepted

**Context.** Pure priority order causes starvation of low priorities.
Pure round-robin ignores priority. Weighted fair queueing is a
well-understood compromise.

**Decision.** N independent FIFO queues (one per priority 1..10).
Dispatcher picks the next priority via a weighted lottery using
`queue.dispatcher_weights`.

**Consequences.**
- ✅ Anti-starvation is structural, not bolted on.
- ✅ Operators can tune priority service rates without code changes.
- ✅ FIFO within a priority preserves submission order.
- ❌ Doesn't yet support per-tenant fairness — separate concern.

---

## ADR-009: Throttling = `MaxOpenConns` + token bucket + statement timeout — Accepted

**Context.** "Don't peg the database" is the project's core promise.
Many techniques exist: connection caps, query rate limits, adaptive
concurrency, query cost estimation, prioritized cancellation, etc.

**Decision.** Three layers per database, all configurable, all simple:
1. Hard concurrency cap via `database/sql`'s `MaxOpenConns`.
2. Optional token-bucket QPS limit (`rate_limit_per_second`).
3. Per-statement context timeout (`statement_timeout_seconds`).
Adaptive concurrency and cost-aware scheduling are deferred.

**Consequences.**
- ✅ Each layer is independently understandable.
- ✅ Operators can disable any one of them by setting it to 0.
- ❌ A query that lies about its cost (e.g. unexpected seq-scan) can
  still hold a connection for `statement_timeout_seconds`. Documented.

---

## ADR-010: Two HTTP listeners (ingress and admin on different ports) — Accepted

**Context.** Some traffic is from end clients; some is from operators.
They have different security profiles, rate-limit needs, and
observability needs.

**Decision.** Two separate `net/http.Server` instances on configurable
addresses (defaults `:8080` and `:8081`). Health and `/metrics` live on
admin.

**Consequences.**
- ✅ Operators can firewall admin to internal CIDR only.
- ✅ Different middleware stacks (auth, rate-limit) per listener.
- ✅ Metrics scraper does not contend with client traffic.
- ❌ Slightly more wiring code. Trivial cost.

---

## ADR-011: `log/slog` + Prometheus + opt-in OTel — Accepted

**Context.** Observability stack choice.

**Decision.**
- Logging: standard library `log/slog` (structured, zero deps).
- Metrics: `prometheus/client_golang` (de facto standard).
- Tracing: OpenTelemetry, opt-in via env (don't pay startup cost in
  tests).

**Consequences.**
- ✅ No third-party logger dependency.
- ✅ Operators get the metrics format their existing dashboards
  consume.
- ✅ Tracing is there when wanted, invisible when not.
- ❌ `slog` is newer than `zap` / `zerolog`; some operator tooling
  may not have logfmt → JSON helpers tuned for it. Acceptable.

---

## ADR-012: Per-client FIFO is absolute; priority does not preempt within a client — Accepted

**Context.** Multiple clients submit to the same switcher, each
potentially producing many tasks rapidly. A common requirement is that
tasks from the same client execute in submission order — e.g. an INSERT
followed by a SELECT must hit the database in that order. With N parallel
engine workers reading from a shared per-priority queue, naive FIFO at
the queue does **not** guarantee FIFO at the database: workers race, and
two same-client tasks claimed in order can still hit the DB out of
order.

We considered three mechanisms:

1. **Worker affinity by client.** Hash `client_id` to a worker; that
   worker is the only one allowed to execute that client's tasks.
   Rejected: requires sticky routing, complicates scaling, and a slow
   worker stalls every client mapped to it.
2. **At-most-one-in-flight per client.** The queue's claim operation
   skips any task whose `client_id` already has a `claimed` row.
   Trivially implementable as `WHERE NOT EXISTS (...)` in SQL.
3. **Per-client sub-queues, shared workers.** Group queued tasks by
   client; workers grab a client group and process serially. More
   moving parts; not worth it until (2) proves insufficient.

The remaining question was whether **priority can preempt within a
single client's stream** (a high-priority task from client X jumping
ahead of X's queued lower-priority tasks).

**Decision.**

- Every `Task` envelope carries a `client_id` field. If absent at
  submission, ingress derives a default from the `callback_url`
  (`"url:" + scheme + "://" + host:port`) so non-ordering-sensitive
  clients still get sane behavior.
- The queue's claim operation enforces **at most one in-flight task per
  `client_id`**, regardless of which switcher process or worker holds
  it.
- **Per-client FIFO is absolute.** A client's tasks always execute in
  submission order. Priority orders tasks **across** clients, never
  **within** a single client.

**Consequences.**
- ✅ Single, easy-to-explain invariant: "your tasks happen in order;
  somebody else's priority cannot reorder yours."
- ✅ No worker affinity needed; any engine worker can serve any client.
- ✅ Maps cleanly to a SQL `WHERE NOT EXISTS` clause in the PG-backed
  queue (ADR-013) — no application-level locking required.
- ✅ A client's long-running query head-of-line-blocks **only that
  client**. Other clients are unaffected.
- ❌ A high-priority task from client X queued behind X's lower-priority
  in-flight task waits. Clients who want preemption within their own
  stream must use distinct `client_id`s (e.g. `"billing:reads"` vs
  `"billing:writes"`). Documented in `docs/INTERFACES.md`.
- ❌ A heavy client self-throttles: their throughput is bounded to
  ≈ `1 / mean_query_latency` tasks/sec. This is intentional —
  preventing unbounded queue growth from a single client is a feature.
- ❌ Cross-client ordering is not guaranteed. Clients that need
  cross-client ordering must coordinate themselves.

---

## ADR-013: PostgreSQL as the production queue backend; in-memory retained for dev/test — Accepted (supersedes ADR-003 in part)

**Context.** ADR-003 chose in-memory bounded queues for v1 and
explicitly deferred the durable-queue question. The cost was
acknowledged at the time:
- Tasks in flight die with the switcher process.
- No at-least-once delivery story.
- Horizontal scaling requires per-instance budget templating.

The system already requires PostgreSQL for query execution, so adding
PG as a queue backend introduces **zero new operational surface**. PG
also offers exactly the primitives a queue needs:
- ACID transactions for atomic claim.
- `SELECT ... FOR UPDATE SKIP LOCKED` — the canonical multi-worker
  dispatch pattern with predictable performance.
- `LISTEN` / `NOTIFY` to remove polling latency.
- A `UNIQUE (query_uid)` constraint for free dedup.
- `WHERE NOT EXISTS (...)` for the per-client invariant from ADR-012.
- `psql` visibility for ops debugging.

We considered:

| Alternative      | Why rejected |
|------------------|--------------|
| Redis Streams    | Durability is weaker than PG, HA is more operational work for a team that already runs PG. |
| Kafka            | Operational overkill for this throughput class. |
| NATS JetStream   | Lighter than Kafka but a new system to learn; ordering and dedup semantics need careful study before we'd trust them with this workload. |
| SQLite           | Process-local; eliminates horizontal scalability. |
| Embedded WAL     | Same single-node problem as in-memory. |

**Decision.**

- The production queue backend is a dedicated PostgreSQL instance (or
  schema). Schema, claim query, lease protocol, and sweeper all
  documented in [`QUEUE.md`](QUEUE.md).
- The in-memory implementation remains the default for unit tests and
  local development. Both implement the same `queue.Queue` and
  `queue.Lease` Go interfaces.
- The queue PG can physically share a node with one of the data PGs
  but is logically a separate database, so it can be moved later
  without code changes.

**Consequences.**
- ✅ Tasks survive switcher crashes (subject to lease expiration —
  see `QUEUE.md`).
- ✅ At-least-once delivery: clients receive callbacks even if a
  switcher dies mid-execution; the sweeper reclaims the lease and
  another worker re-runs the task.
- ✅ Operators get full SQL visibility into queue state.
- ✅ Per-client ordering (ADR-012) becomes a one-clause `WHERE NOT
  EXISTS` rather than an application-level data structure.
- ✅ ADR-003's "in-memory only" stance is updated: dev/test uses
  in-memory; production uses PG.
- ❌ Adds one PG round trip per claim and per ack (~1-2 ms LAN);
  negligible compared to query execution time.
- ❌ The queue PG is a SPOF for the switcher. Standard PG HA
  (streaming replication, failover) addresses this; documented as an
  ops requirement.
- ❌ At-least-once means duplicate execution is possible under crash
  conditions. Client SQL must tolerate duplicates: prefer idempotent
  writes, or the application can use `query_uid` for client-side
  dedup.

---

## ADR-014: Three-tier deployment with outbox-mediated callback delivery — Accepted (supersedes ADR-002; refines ADR-013)

**Context.** ADR-002 chose a single-process monolith for v1, with
"split later if profile demands". After working through the data flow
in detail, two pressures forced an earlier split than expected:

1. **Slow clients couple to the executor.** When a client's HTTP
   server is slow to accept a callback POST, the in-process callback
   pool back-pressures the engine that produced the result. The
   engine's worker is sitting on a target-DB connection while it
   waits on a slow socket — exactly the "DB pegging" failure mode
   the project exists to prevent, just from the back side.
2. **Receivers, executors, and senders have different scaling
   shapes.** Receivers scale on submit QPS. Executors scale on
   `adb_tasks` backlog and target-DB capacity. Senders scale on
   `adb_results` backlog and client responsiveness. Coupling them to
   one pod's replica count wastes resources or starves whichever
   tier is hot.

ADR-013 already gave us a durable PG-backed task queue. The same
logic — "we already pay for PG; let it carry the data" — applies
to result delivery between executors and senders.

A naive split puts a load balancer in front of the senders and has
executors HTTP-POST the result to that LB. We rejected that:

- Adds a synchronous network hop and a new failure mode between
  executor and sender.
- Senders are stateless workers, not request handlers — they don't
  need an LB.
- Doesn't survive sender crash mid-POST.

**Decision.**

1. **Three roles, one binary, three Kubernetes Deployments.**

   ```
   client ──▶ LB ──▶ receivers ──┐
                                 ▼
                             adb_tasks (PG)
                                 │
                                 ▼
                             executors    ──▶ target Postgres DBs
                                 │
                                 ▼
                          adb_results (PG outbox)
                                 │
                                 ▼
                             senders      ──▶ client.callback_url
   ```

   The `adbswitcher` binary takes `--role=receiver|executor|sender`
   (plus `all` for dev). Same image, three Deployments, three HPAs.

2. **Outbox pattern for callback delivery.** When an executor finishes
   a task it does, in **one PG transaction**:
   - `DELETE FROM adb_tasks WHERE id=$1 AND claimed_by=$2`
   - `INSERT INTO adb_results (...payload...)` — the entire `Result`
     JSON, plus the `callback_url` so senders don't need any other
     join.
   - `INSERT INTO adb_query_uid_log (query_uid, finished_at) ON
     CONFLICT DO NOTHING` — the dedup record (see point 5).

   This **replaces** the previous `UPDATE adb_tasks SET state='done'`
   Ack documented in earlier `QUEUE.md` §4. See updated `QUEUE.md`
   §4 for the SQL.

3. **Senders are workers, not request handlers.** **No LB in front
   of them.** They run the same `SELECT … FOR UPDATE SKIP LOCKED`
   claim against `adb_results` that executors run against
   `adb_tasks`. On 2xx callback response → `DELETE` the outbox row.
   On retry exhaustion → `UPDATE adb_results SET state='dead'`.

4. **Per-client FIFO (ADR-012) stays in the queue layer.** Any
   executor can claim any task; the per-client invariant is enforced
   by the `WHERE NOT EXISTS (SELECT 1 FROM adb_tasks t2 WHERE
   t2.state='claimed' AND t2.client_id=t.client_id)` clause inside
   the claim query. **No client-to-executor hash routing.** Hash
   routing was considered and rejected:
   - Adding/removing executors shifts hash buckets and breaks
     ordering during the resize.
   - One slow executor stalls every client mapped to it.
   - The PG `NOT EXISTS` already provides the invariant with no
     application-level coordination.

5. **`query_uid` dedup window** is preserved via a small
   `adb_query_uid_log (query_uid PK, finished_at)` table written in
   the executor's terminal transaction (above) and pruned by the
   retention janitor (default 7 days). Receivers consult both the
   live `adb_tasks` UNIQUE constraint and the dedup log on insert,
   returning HTTP 409 for either hit.

6. **One PG, three tables.** `adb_tasks`, `adb_results`,
   `adb_query_uid_log` live in the same switcher PG schema. Splitting
   into multiple PG instances is a future config change — no code
   change.

**Consequences.**

- ✅ **Slow-client back-pressure is contained inside the sender
  tier.** Executors finish a task the moment their COMMIT lands;
  they never wait on a callback POST.
- ✅ **Each tier scales on its own signal.** Receivers on submit
  QPS. Executors on `adb_tasks` backlog (queue depth gauge).
  Senders on `adb_results` backlog (outbox depth gauge).
- ✅ **Crash-safe end-to-end.** Task survives executor crash (lease
  expiry → reclaim, ADR-013). Result survives sender crash (outbox
  row stays, sweeper reclaims its lease). Same operational story
  throughout.
- ✅ **`adb_tasks` hot index stays tiny forever.** Done tasks are
  `DELETE`d, not soft-marked. The "ready" partial index only ever
  covers in-flight work.
- ✅ **Senders are fungible.** No callback-URL-to-sender affinity;
  any sender can deliver any client's results.
- ✅ **Single binary, single image.** Operators don't manage three
  artifacts.
- ❌ **More moving parts than the monolith.** Three Deployments,
  three HPAs. Justified by the scaling shapes above.
- ❌ **Two tables on the data path instead of one.** Justified by
  the decoupling above.
- ❌ **Receivers must consult `adb_query_uid_log` on every Push.**
  PK lookup on a small, retention-bounded table — sub-millisecond.
- ❌ **Result is gone forever once delivered.** Operators wanting
  an audit trail set `persist_results_audit: true`, which keeps the
  outbox row in `state='delivered'` instead of DELETE. Off by
  default.

**Supersession & follow-ups.**

- Supersedes ADR-002. Monolith remains as the dev mode `--role=all`.
- Refines ADR-013: tasks live in `adb_tasks`; this ADR adds
  `adb_results` and `adb_query_uid_log` to the same switcher PG.
- `DEPLOYMENT.md` §1 is updated to describe three Deployments as
  the production default; ARCHITECTURE.md §3.7 is updated to
  describe senders as outbox workers; `QUEUE.md` §4 (Ack) and §5
  (sweeper) are rewritten and a new §10 documents the outbox
  table + sender claim/delivery loop.
- Role-aware configuration shape (which YAML keys each role reads)
  is an implementation concern for the next milestone, not this
  ADR.
