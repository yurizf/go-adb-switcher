# Queue: PostgreSQL backend

This document specifies the production queue backend chosen in
[`DECISIONS.md` ADR-013](DECISIONS.md), refined by
[ADR-014](DECISIONS.md): a single PostgreSQL schema with **three**
tables that together back task submission, execution coordination,
and durable callback delivery.

| Table                 | Owner role | Purpose                                              |
|-----------------------|------------|------------------------------------------------------|
| `adb_tasks`           | receiver writes; executor claims and DELETEs | the work queue |
| `adb_results`         | executor INSERTs; sender claims and DELETEs   | the outbox     |
| `adb_query_uid_log`   | executor INSERTs; receiver reads; janitor prunes | dedup window  |

The per-client ordering invariant from
[`DECISIONS.md` ADR-012](DECISIONS.md) is enforced at the SQL level
inside the claim query. No application-side locking is required.

The in-memory backend (`internal/queue/inmem`) implements the same
`queue.Queue` / `queue.Lease` Go interfaces for unit tests and local
development. The dev mode (`--role=all`) wires all three loops in one
process against either backend.

## 1. Schema

All three tables live in the same switcher PG schema. Names are
prefixed with `adb_` so the schema can share a database with unrelated
work without colliding.

### 1.1 `adb_tasks` — the work queue

`adb_tasks` only ever holds rows that are **in motion**: `queued` (not
yet picked up), `claimed` (being executed), or `dead` (gave up after
exhausting retries). **Successful completion deletes the row** as part
of the executor's terminal transaction (ADR-014, §4 below).

```sql
CREATE TABLE adb_tasks (
    id               BIGSERIAL    PRIMARY KEY,

    query_uid        TEXT         NOT NULL UNIQUE,
    client_id        TEXT         NOT NULL,
    callback_url     TEXT         NOT NULL,
    sql              TEXT         NOT NULL,
    args             JSONB,
    priority         SMALLINT     NOT NULL CHECK (priority BETWEEN 1 AND 10),
    database_hint    TEXT         NOT NULL,
    deadline_at      TIMESTAMPTZ,
    labels           JSONB,

    state            TEXT         NOT NULL DEFAULT 'queued'
                                   CHECK (state IN ('queued','claimed','dead')),
    claimed_by       TEXT,
    claimed_at       TIMESTAMPTZ,
    lease_expires_at TIMESTAMPTZ,
    visible_after    TIMESTAMPTZ  NOT NULL DEFAULT now(),

    attempts         INT          NOT NULL DEFAULT 0,
    max_attempts     INT          NOT NULL DEFAULT 3,

    enqueued_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    last_error       TEXT
);

-- Hot path index: only `queued` rows that are visible right now.
CREATE INDEX adb_tasks_ready_idx
    ON adb_tasks (priority DESC, enqueued_at)
    WHERE state = 'queued';

-- Per-client in-flight check: keep this small (only `claimed` rows).
CREATE INDEX adb_tasks_inflight_by_client_idx
    ON adb_tasks (client_id)
    WHERE state = 'claimed';

-- Lease sweeper index: order claimed rows by expiration.
CREATE INDEX adb_tasks_lease_expiry_idx
    ON adb_tasks (lease_expires_at)
    WHERE state = 'claimed';
```

State machine:

```
              Push                  Claim
   (none) ───────────▶ queued ───────────▶ claimed
                         ▲                   │
                         │ Nack              │ Ack(success or expected failure)
                         │ (attempts < max)  │
                         │                   ▼
                         │              (DELETE; row gone — see §4)
                         │                   ▲
                         └───────────────────┘
                          (Nack on attempts ≥ max
                           or sweeper times out)
                                              ▼
                                            dead
```

### 1.2 `adb_results` — the outbox

Populated by executors; drained by senders. Each row represents one
callback POST that is owed to a client. Successful delivery deletes
the row; permanent failure flips it to `state='dead'` for ops triage.

```sql
CREATE TABLE adb_results (
    id               BIGSERIAL    PRIMARY KEY,

    query_uid        TEXT         NOT NULL,
    callback_url     TEXT         NOT NULL,
    payload          JSONB        NOT NULL,   -- the entire Result envelope

    state            TEXT         NOT NULL DEFAULT 'pending'
                                   CHECK (state IN ('pending','sending','dead')),
    claimed_by       TEXT,
    claimed_at       TIMESTAMPTZ,
    lease_expires_at TIMESTAMPTZ,
    visible_after    TIMESTAMPTZ  NOT NULL DEFAULT now(),

    attempts         INT          NOT NULL DEFAULT 0,
    max_attempts     INT          NOT NULL DEFAULT 5,

    enqueued_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    last_error       TEXT
);

CREATE INDEX adb_results_ready_idx
    ON adb_results (enqueued_at)
    WHERE state = 'pending';

CREATE INDEX adb_results_lease_expiry_idx
    ON adb_results (lease_expires_at)
    WHERE state = 'sending';
```

Note: the outbox does **not** carry `priority` or `client_id`. By the
time a result reaches the outbox, ordering and priority concerns are
done — clients receive callbacks in the order results land, which
matches the order tasks executed (ADR-012's invariant guarantees that
within a `client_id`).

### 1.3 `adb_query_uid_log` — the dedup window

Tiny table, written by executors as part of their terminal
transaction, read by receivers on every Push, pruned by the retention
janitor.

```sql
CREATE TABLE adb_query_uid_log (
    query_uid    TEXT         PRIMARY KEY,
    finished_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE INDEX adb_query_uid_log_finished_at_idx
    ON adb_query_uid_log (finished_at);
```

This exists because `adb_tasks` no longer carries `done` rows, so the
`UNIQUE (query_uid)` constraint on `adb_tasks` only catches retries
that arrive **while the task is still queued or claimed**. The dedup
log catches retries that arrive **after** completion, up to the
retention window.

## 2. Claim query (the heart of the queue)

This is the only query workers run on the dispatch hot path. It
combines:
- skip-locked work selection
- per-client at-most-one-in-flight enforcement
- lease establishment (`claimed_by`, `claimed_at`, `lease_expires_at`)
- attempt accounting

```sql
-- :worker_id  TEXT — caller's identity, e.g. "<host>-<pid>-disp0"
-- :lease_secs INT  — how long this claim is valid

WITH candidate AS (
    SELECT t.id
    FROM adb_tasks t
    WHERE t.state = 'queued'
      AND t.visible_after <= now()
      -- (a) per-client at-most-one-in-flight (ADR-012)
      AND NOT EXISTS (
          SELECT 1 FROM adb_tasks t2
          WHERE t2.state = 'claimed'
            AND t2.client_id = t.client_id
      )
      -- (b) per-client absolute FIFO across priorities (ADR-012):
      -- skip this row if the same client has an OLDER queued row.
      AND NOT EXISTS (
          SELECT 1 FROM adb_tasks t3
          WHERE t3.state = 'queued'
            AND t3.client_id  = t.client_id
            AND t3.enqueued_at < t.enqueued_at
      )
    ORDER BY t.priority DESC, t.enqueued_at
    LIMIT 1
    FOR UPDATE SKIP LOCKED
)
UPDATE adb_tasks
   SET state            = 'claimed',
       claimed_by       = :worker_id,
       claimed_at       = now(),
       lease_expires_at = now() + make_interval(secs => :lease_secs),
       attempts         = attempts + 1
  FROM candidate
 WHERE adb_tasks.id = candidate.id
RETURNING adb_tasks.*;
```

A few notes:

- `FOR UPDATE SKIP LOCKED` is on the **inner** select, so concurrent
  claimers from N workers on N CPU cores don't serialize.
- The two `NOT EXISTS` clauses are the **only** things enforcing the
  ADR-012 invariants:
  - Clause (a) prevents two workers from holding the same client's
    work simultaneously.
  - Clause (b) prevents a higher-priority task from a client jumping
    ahead of that client's older lower-priority task — "per-client
    FIFO is absolute." Without this clause, ADR-012's promise is
    silently broken whenever a client uses multiple priorities.
- Both `NOT EXISTS` queries run against partial indexes
  (`adb_tasks_inflight_by_client_idx` and `adb_tasks_ready_idx`) and
  stay cheap.
- Priority ordering is strict descending; FIFO within priority is by
  `enqueued_at`. **No weighted lottery for v1** — if low priorities
  starve in practice, we add an outer scheduler (likely two queries:
  weighted pick of a priority, then claim within it).
- `lease_secs` is set by the engine at claim time to
  `statement_timeout_seconds + buffer` so engines that finish before
  their statement timeout don't need to heartbeat. Engines that need
  longer leases call `Heartbeat` (§4) to extend.

> The in-memory backend (`internal/inmem`) implements the same two
> invariants directly — see `popEligibleFromPriorityLocked` and
> `hasOlderQueuedForClientLocked`. The unit test
> `TestClaim_PerClientFIFO_HighPriorityDoesNotPreempt` is the
> regression guard.

## 3. Push

Insertion happens in the **receiver** tier. There are two dedup
checks, both of which must pass:

1. `adb_tasks.query_uid UNIQUE` — catches retries that arrive while
   the task is still in flight (queued or claimed).
2. `adb_query_uid_log.query_uid` PK — catches retries that arrive
   after the task has already completed (and was DELETEd from
   `adb_tasks`).

A single SQL statement does both:

```sql
INSERT INTO adb_tasks
    (query_uid, client_id, callback_url, sql, args, priority,
     database_hint, deadline_at, labels)
SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9
 WHERE NOT EXISTS (
        SELECT 1 FROM adb_query_uid_log WHERE query_uid = $1
       )
RETURNING id;
```

Outcome handling in the receiver:

| Result                               | Receiver returns        |
|--------------------------------------|-------------------------|
| Returns 1 row                        | HTTP 202 `queued`       |
| Returns 0 rows (dedup log hit)       | HTTP 409 `duplicate`    |
| Raises UNIQUE violation on `query_uid` | HTTP 409 `duplicate`  |
| Foreign DB error / connection lost   | HTTP 500 / 503 (retry safely — Push is idempotent) |

After a successful insert, the receiver calls
`SELECT pg_notify('adb_tasks_ready', priority::text)` (§6) so
executors wake without polling.

## 4. Ack / Nack / Heartbeat (the `Lease` API)

The Go `queue.Lease` interface maps onto these SQL operations:

### Ack

`Ack(ctx, result)` finalizes a claimed task. The engine calls this
after a query succeeds **or** after it produces a terminal failure
result (e.g. `db_error`, `timeout`, `routing_failed`).

Ack is a **single PG transaction** that does three things atomically:

```sql
BEGIN;

WITH deleted AS (
    DELETE FROM adb_tasks
     WHERE id         = $1
       AND claimed_by = $2
    RETURNING id, query_uid
),
outboxed AS (
    INSERT INTO adb_results (query_uid, callback_url, payload)
    SELECT d.query_uid, $3, $4::jsonb
      FROM deleted d
    RETURNING query_uid
)
INSERT INTO adb_query_uid_log (query_uid, finished_at)
SELECT query_uid, now() FROM outboxed
ON CONFLICT (query_uid) DO NOTHING;

COMMIT;
```

Parameter binding:
- `$1` task id
- `$2` worker id (the lease holder; protects against ghost Acks
  after a sweeper reclamation)
- `$3` callback URL (echoed from the task into the outbox so senders
  do not need a join)
- `$4` Result payload (the JSON body the sender will POST)

Outcome handling:

| Final-INSERT row count | Meaning                          | Engine action                           |
|------------------------|----------------------------------|-----------------------------------------|
| 1                      | Ack succeeded                    | Drop the lease; move on.                |
| 0                      | Lease was lost (sweeper reclaimed) | Log + drop the lease. Another worker will re-execute; the callback for *this* attempt is suppressed because no row reached the outbox. |

Then `NOTIFY adb_results_ready` so an idle sender wakes immediately
(§6).

After this transaction commits:
- `adb_tasks` no longer contains the row. The hot index stays small.
- `adb_results` has exactly one new pending row for the sender to
  pick up.
- `adb_query_uid_log` has one new entry that prevents future
  resubmissions of the same `query_uid` until retention prunes it.

If `persist_results_audit: true` is set in config, the executor
additionally INSERTs into a separate audit table; out of scope for
the default v1 deployment.

### Nack

`Nack(ctx, reason)` says "I cannot complete this task right now;
please retry it." Used when the engine encountered a transient failure
(connection lost mid-query, DB unreachable, switcher draining).

```sql
UPDATE adb_tasks
   SET state            = CASE
                            WHEN attempts >= max_attempts THEN 'dead'
                            ELSE 'queued'
                          END,
       claimed_by       = NULL,
       claimed_at       = NULL,
       lease_expires_at = NULL,
       visible_after    = now() + make_interval(secs => $2),  -- backoff
       last_error       = $3
 WHERE id               = $1
   AND claimed_by       = $4;
```

`$2` is the backoff in seconds, computed by the engine using
exponential backoff (e.g. `min(2^attempts, 60)`).

When a task moves to `dead`, the queue emits a `dead_letter` callback
(status `db_unavailable` or whatever the last `last_error` was) and
exports a `adbswitcher_queue_dead_letters_total` metric.

### Heartbeat

For engines that legitimately need longer than the initial lease
(e.g. a long analytical query the operator decided to allow), the
engine calls `Heartbeat(ctx)` periodically to extend the lease:

```sql
UPDATE adb_tasks
   SET lease_expires_at = now() + make_interval(secs => $2)
 WHERE id               = $1
   AND claimed_by       = $3
   AND state            = 'claimed';
```

Returning 0 rows means the lease was lost. The engine should cancel
its query and bail.

In the v1 default (lease = `statement_timeout_seconds + buffer`),
engines never need to heartbeat. The interface is defined so the
queue-vs-engine contract doesn't change later when long-running
queries become a feature.

## 5. The sweeper

A single goroutine **per role pod** (executors sweep `adb_tasks`;
senders sweep `adb_results`; either tier can run the dedup-log
janitor — operators usually configure the executor to do it). Each
sweep runs every `sweeper_interval_seconds` (default 5).

### 5.1 Reclaim expired task leases

```sql
UPDATE adb_tasks
   SET state            = CASE
                            WHEN attempts >= max_attempts THEN 'dead'
                            ELSE 'queued'
                          END,
       claimed_by       = NULL,
       claimed_at       = NULL,
       lease_expires_at = NULL,
       visible_after    = now() + LEAST(
                              make_interval(secs => 1 << LEAST(attempts, 6)),
                              interval '60 seconds'
                          ),
       last_error       = COALESCE(last_error, 'lease_expired')
 WHERE state             = 'claimed'
   AND lease_expires_at < now()
RETURNING id, query_uid, callback_url, state;
```

For each row that moved to `dead`, the sweeper INSERTs an
`adb_results` row with a `db_unavailable` payload **and** an
`adb_query_uid_log` entry so the client always learns about lost
work and the dedup window stays consistent.

### 5.2 Reclaim expired outbox leases

Symmetric. A sender that crashed mid-POST leaves a `sending` row
with an expired lease.

```sql
UPDATE adb_results
   SET state            = CASE
                            WHEN attempts >= max_attempts THEN 'dead'
                            ELSE 'pending'
                          END,
       claimed_by       = NULL,
       claimed_at       = NULL,
       lease_expires_at = NULL,
       visible_after    = now() + LEAST(
                              make_interval(secs => 1 << LEAST(attempts, 6)),
                              interval '60 seconds'
                          ),
       last_error       = COALESCE(last_error, 'sender_lease_expired')
 WHERE state             = 'sending'
   AND lease_expires_at < now();
```

### 5.3 Dedup-log retention

Cheapest of the three. Drops entries older than the configured
window (default 7 days).

```sql
DELETE FROM adb_query_uid_log
 WHERE finished_at < now() - make_interval(secs => :retention_secs);
```

After this DELETE, a client retrying a `query_uid` whose
`finished_at` was older than the window will get its retry accepted
and re-executed (because both dedup checks now miss). That is the
**deliberate** trade-off: idempotency is guaranteed for a window,
not forever.

### 5.4 Dead-row retention

`adb_tasks` and `adb_results` may accumulate `dead` rows for ops
triage. A separate, slower-cadence janitor prunes them on a longer
window (default 30 days) — operators are expected to grep these
before deletion.

```sql
DELETE FROM adb_tasks
 WHERE state = 'dead'
   AND COALESCE(claimed_at, enqueued_at) < now() - interval '30 days';

DELETE FROM adb_results
 WHERE state = 'dead'
   AND enqueued_at < now() - interval '30 days';
```

## 6. LISTEN / NOTIFY

Polling against the partial indexes works but burns CPU. Two
notification channels eliminate the polling tax:

| Channel              | Sent by                                | Listened by |
|----------------------|----------------------------------------|-------------|
| `adb_tasks_ready`    | receiver after Push; sweeper after re-queue | executors   |
| `adb_results_ready`  | executor after Ack; sweeper after re-queue   | senders     |

- Executors / senders open a long-lived connection, run `LISTEN
  adb_tasks_ready` (or `adb_results_ready`), and block on
  `WaitForNotification` (`pgx.Conn.WaitForNotification`).
- On notification, the worker attempts a Claim. If the claim returns
  no row (lost the race to another worker, or the per-client guard
  rejected this priority's head, or the outbox row has been beaten
  to the SKIP LOCKED), it goes back to listening.
- A 1-second fallback `time.After` ensures forward progress even if
  notifications are dropped (which can happen on connection resets).

The notification payload for `adb_tasks_ready` carries the priority
so listeners can filter. For v1 we ignore the payload — Claim
figures it out.

## 7. In-memory backend (`internal/queue/inmem`)

The in-memory backend is the dev/test default. It honors the same
`Queue` / `Lease` contract and additionally provides an in-process
analogue of the outbox so a single `--role=all` process can run the
full pipeline without PG:

- `Push`: append to a per-priority FIFO ring buffer + check an
  in-process `query_uid` set for dedup.
- `Claim`: weighted-lottery pick across priorities (in PG it is
  strict-priority for index reasons; in-memory has no such constraint
  and uses the `dispatcher_weights` knob), skipping any task whose
  `client_id` is already in the in-process "in-flight" set.
- `Ack`: drop the in-flight entry and push the result onto the
  in-process outbox channel that the sender goroutine drains.
- `Nack`: drop the in-flight entry and re-push the task at the
  priority head (after backoff).
- `Heartbeat`: no-op (no lease expiration in-memory).
- `EnsureSchema`: no-op.

Tasks, results, and dedup state in this backend do **not** survive
process restart. That is **intentional**: the in-memory backend
exists for tests and developer laptops. Production deployments must
use the PG backend (ADR-013, ADR-014).

## 8. Operational notes

### 8.1 Sizing the queue PG

The queue PG sees:
- 1 INSERT + 1 NOTIFY per task on Push.
- 1 SELECT FOR UPDATE + 1 UPDATE per task on Claim.
- 1 UPDATE per task on Ack or Nack.
- 1 SELECT (sweeper) every `sweeper_interval_seconds`, returning O(few).
- 1 DELETE (retention) every `retention_interval_seconds`.

That's ≈ 4 queries per task end-to-end. Even a small PG node handles
several thousand tasks/sec with this workload.

### 8.2 Backups

Standard PG backups (`pg_dump`, WAL-G, etc.) — no special handling.
Restore semantics: any task that was `claimed` at backup time will
appear `claimed` after restore, with a stale `lease_expires_at`. The
sweeper re-queues it on first run. **Provided the original switcher
process did not commit an Ack between backup and restore**, this is
correct at-least-once behavior.

### 8.3 Useful ad-hoc queries

```sql
-- Per-priority backlog of tasks waiting for an executor.
SELECT priority, COUNT(*) AS depth
  FROM adb_tasks
 WHERE state = 'queued'
 GROUP BY priority
 ORDER BY priority DESC;

-- Tasks currently in flight (held by an executor).
SELECT priority, COUNT(*)
  FROM adb_tasks
 WHERE state = 'claimed'
 GROUP BY priority;

-- In-flight tasks blocking a specific client.
SELECT id, query_uid, claimed_by, age(now(), claimed_at) AS in_flight
  FROM adb_tasks
 WHERE state = 'claimed'
   AND client_id = 'billing-service-pod-7';

-- Outbox backlog (results waiting for a sender).
SELECT COUNT(*) AS pending,
       COUNT(*) FILTER (WHERE state = 'sending') AS in_flight,
       COUNT(*) FILTER (WHERE state = 'dead')    AS dead
  FROM adb_results;

-- Recent dead-letters in either tier.
SELECT 'task'   AS tier, id, query_uid, attempts, last_error
  FROM adb_tasks   WHERE state = 'dead'
UNION ALL
SELECT 'result' AS tier, id, query_uid, attempts, last_error
  FROM adb_results WHERE state = 'dead'
 ORDER BY id DESC
 LIMIT 50;
```

### 8.4 Migration to a different queue backend

Because every component depends only on the `queue.Queue` and
`queue.Lease` Go interfaces (see [`INTERFACES.md` §4](INTERFACES.md)),
swapping in Redis Streams, Kafka, or NATS later is a matter of
implementing two interfaces. No callers change.

## 9. Open questions

- **Multi-region.** The current design assumes one switcher PG.
  Multi-region deployments need either per-region switcher PGs with
  a routing layer or PG logical replication. Not a v1 problem.
- **Result size cap.** Large result sets bloat the outbox payload
  column. Need a byte cap and an overflow-to-object-storage pattern.
  Defer until painful.
- **Audit retention.** The `persist_results_audit: true` config is
  documented but not yet specified in detail. When operators turn it
  on, do delivered outbox rows go to a separate `adb_results_audit`
  table or stay in `adb_results` with `state='delivered'`? Decide
  when an operator actually asks for it.

## 10. Outbox: sender claim and delivery loop

The sender role runs the same shape of worker loop as the executor
role, just against `adb_results` instead of `adb_tasks`.

### 10.1 Claim

```sql
WITH candidate AS (
    SELECT id
      FROM adb_results
     WHERE state         = 'pending'
       AND visible_after <= now()
     ORDER BY enqueued_at
     LIMIT 1
     FOR UPDATE SKIP LOCKED
)
UPDATE adb_results
   SET state            = 'sending',
       claimed_by       = $1,                     -- "<host>-<pid>-send0"
       claimed_at       = now(),
       lease_expires_at = now() + make_interval(secs => $2),
       attempts         = attempts + 1
  FROM candidate
 WHERE adb_results.id   = candidate.id
RETURNING adb_results.*;
```

Notes:
- No per-client `NOT EXISTS` clause — outbox ordering does not
  matter the way task ordering does. ADR-012 is enforced upstream;
  by the time results land in the outbox, all sequencing has
  already happened.
- `$2` lease seconds is set to `request_timeout_seconds + buffer`
  so a sender that hits its HTTP timeout has time to update state
  before the sweeper reclaims.

### 10.2 Deliver-then-Ack

After the sender POSTs the payload to `callback_url`:

| HTTP response from client | Sender action |
|---------------------------|---------------|
| 2xx                       | `DELETE FROM adb_results WHERE id=$1 AND claimed_by=$2;` |
| 408 / 429 / 5xx / no resp | `Nack` with backoff (see §10.3); will retry |
| Other 4xx                 | `Nack` with `attempts := max_attempts` (do not retry; treat as permanent) |

The DELETE row count tells the sender whether its lease was still
valid. 0 rows ⇒ lease was lost; another sender already started this
delivery; the current sender drops the result and does not double-POST.

### 10.3 Nack (retry / dead-letter)

```sql
UPDATE adb_results
   SET state            = CASE
                            WHEN attempts >= max_attempts THEN 'dead'
                            ELSE 'pending'
                          END,
       claimed_by       = NULL,
       claimed_at       = NULL,
       lease_expires_at = NULL,
       visible_after    = now() + make_interval(secs => $2),
       last_error       = $3
 WHERE id               = $1
   AND claimed_by       = $4;
```

When a row moves to `dead`, the sender increments
`adbswitcher_callback_dead_letters_total`. Operators triage via the
ad-hoc query in §8.3. There is no further automatic action — the
client may have permanently gone away.

### 10.4 Why no per-callback-URL serialization?

A potential surprise: the outbox does not enforce "at most one
in-flight callback per `callback_url`". If a slow client has 50
results queued, all 50 could be in flight from different senders
simultaneously, and the client receives them in indeterminate
order.

This is **deliberate**:
- The per-client ordering invariant (ADR-012) is about
  **execution** order, not callback delivery order. Once results
  exist, their existence is the proof of execution order.
- Clients that need callback-arrival order to match
  callback-execution order can serialize on their side using the
  `query_uid`s they minted, which they already track in the
  pending-callback table (see `clients/README.md`).
- Forcing per-URL serialization in the sender tier would block one
  flaky client's stream behind its own slowness — exactly the
  back-pressure failure mode the three-tier split was designed to
  prevent.

If a real client appears who genuinely needs strict callback-arrival
order, we add an opt-in `serial_callback: true` envelope flag and
the sender claim grows a `WHERE NOT EXISTS (SELECT 1 FROM
adb_results r2 WHERE r2.state='sending' AND r2.callback_url =
adb_results.callback_url)` clause. Defer until asked.
