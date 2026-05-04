# Deployment

## 1. Process layout

### 1.1 Production — three-tier (ADR-014)

The `adbswitcher` binary takes a `--role` flag and runs as one of
three roles. All three connect to the same switcher PG (queue +
outbox + dedup log; see [`QUEUE.md`](QUEUE.md)).

```
                   ┌──────────────────────────────────────────────────┐
                   │  Switcher PG                                     │
                   │   adb_tasks   adb_results   adb_query_uid_log    │
                   └────────┬─────────────┬───────────────────────────┘
                            │             │
                ┌───────────┴───┐      ┌──┴───────────┐
client ──▶ LB ─▶│  receivers    │      │   senders    │──▶ client.callback_url
                │  (--role=     │      │   (--role=   │
                │   receiver)   │      │    sender)   │
                │  N replicas   │      │   M replicas │
                └───────┬───────┘      └──────┬───────┘
                        ▼                     ▲
                ┌──────────────────────────────┴───────┐
                │  executors (--role=executor)         │
                │  K replicas; each holds              │
                │  MaxOpenConns connections per        │
                │  registered target DB                │
                └──────────┬───────────────────────────┘
                           ▼
                   ┌──────────────────┐
                   │  target Postgres │  ← the data DBs the SQL runs against
                   │      DBs         │     (registered dynamically per ADR-007)
                   └──────────────────┘
```

| Role       | What it does                                                  | Scales on |
|------------|---------------------------------------------------------------|-----------|
| receiver   | HTTP ingress; validates envelope; INSERTs into `adb_tasks`     | submit QPS |
| executor   | Claims `adb_tasks` rows; runs SQL against target DBs; in one transaction DELETE task + INSERT outbox + INSERT dedup log | `adb_tasks` ready depth and target-DB capacity |
| sender     | Claims `adb_results` rows; POSTs payload to `callback_url`; DELETE on success / Nack on failure | `adb_results` ready depth |

Why three roles instead of one process:
- Slow clients that delay callback POSTs no longer back-pressure
  the executor (and thus the target DBs). The sender tier absorbs
  client slowness; executors keep eating tasks.
- Each tier scales on its own signal. Receivers on submit QPS,
  executors on backlog + DB capacity, senders on outbox depth +
  client responsiveness.
- Each tier is stateless across instances; horizontal scaling is
  the HA story.
- Crash safety: tasks survive executor crashes (lease expiry +
  sweeper re-queue, ADR-013); results survive sender crashes (same
  pattern in the outbox, see [`QUEUE.md`](QUEUE.md) §10).

Every role still exposes the admin HTTP server (port 8081 by
default) for `/healthz`, `/readyz`, `/metrics`, and the
role-relevant subset of `/admin/*`. Only the receiver role binds
the ingress listener (port 8080).

### 1.2 Developer mode — `--role=all`

For laptop testing and unit/integration tests, `--role=all` runs all
three loops in one process, against either the in-memory or PG
backend. This is the only deployment in which the in-memory backend
is acceptable — production must use PG (ADR-013).

### 1.3 Per-role replica count (rule of thumb)

| Role     | Start with | Scale by                                         |
|----------|------------|--------------------------------------------------|
| receiver | 2          | HPA on submit QPS or P95 ingress latency        |
| executor | 2          | HPA on `adbswitcher_task_queue_depth` (sum) or P95 `task_queue_wait_seconds` |
| sender   | 2          | HPA on `adbswitcher_outbox_depth` or P95 `callback_seconds` |

When scaling **executors**, remember the per-DB `MaxOpenConns`
templating caveat from [`SCALING.md` §3.1](SCALING.md): with K
executors, total simultaneous queries against one DB is up to
`K × MaxOpenConns`. Either re-template per-executor caps, or accept
the higher upper bound.

### 1.4 Out-of-scope sidecars (operator's choice)

These run alongside the switcher but are not built by us:

- **Reverse proxy / TLS terminator** (Envoy, nginx) in front of the
  receiver ingress.
- **Prometheus scraper / Grafana** for metrics.
- **OpenTelemetry collector** if tracing is enabled.
- **PG connection pooler** (PgBouncer) in front of the switcher PG
  if the receiver fleet grows large enough that connection counts
  matter.

## 2. Configuration sources

Precedence (later overrides earlier):

1. **Built-in defaults** in `internal/config`.
2. **YAML file** at `--config` (default `configs/example.yaml`).
3. **Environment variables** prefixed `ADB_` (e.g. `ADB_INGRESS_ADDR`).
4. **Admin API mutations** for things that can change at runtime
   (databases, log level — *not* listener ports or queue sizes).

Mutations made via the admin API are **not** persisted back to the YAML file
in v1. Operators wishing to survive restarts must update the YAML out-of-band
or wait for the future "config reconciliation" feature.

## 3. Lifecycle

### 3.1 Startup order
1. Load config; fail fast on schema errors.
2. Initialize logger and metrics registry.
3. Build registry; for each `databases[]` entry: open pool, ping, register.
   Per-DB registration failures are non-fatal (logged, retried by health
   probe) **unless** zero databases came up — then the process exits 1.
4. Build queue.
5. Build dispatcher; bind it to queue + registry.
6. Start engine per registered DB.
7. Start callback sender pool.
8. Start admin HTTP listener.
9. Start ingress HTTP listener — this is the moment the switcher begins
   accepting traffic.

### 3.2 Shutdown order (on SIGTERM/SIGINT)

A bounded grace period (`server.shutdown_grace_seconds`, default 30s):

1. Ingress server stops accepting new submissions; in-flight submission
   handlers finish their `Push`.
2. Dispatcher stops popping; queues are frozen.
3. Engines drain (finish in-flight queries; statement timeout still applies).
4. Callback sender drains its outbound queue.
5. Registry closes all pools.
6. Admin server stops.
7. Process exits 0.

If grace expires:
- In-flight queries are cancelled via context.
- Undelivered callbacks are logged with task envelopes (operator can
  manually replay if desired).
- Process exits 1 to signal a non-clean shutdown.

### 3.3 Health checks (Kubernetes-friendly)

- **liveness:** `GET /healthz` on the admin port. Returns 200 as long as
  the runtime is up. Failure ⇒ pod restart.
- **readiness:** `GET /readyz` on the admin port. Returns 200 only when
  the ingress server is bound *and* at least one DB is healthy. Failure ⇒
  remove from load-balancer rotation but do not restart.

## 4. Distribution & runtime

### 4.1 Binary
Single static Go binary per architecture (`linux/amd64`, `linux/arm64`).
Built with `CGO_ENABLED=0` so it's portable across glibc versions.

### 4.2 Container image
Distroless base (`gcr.io/distroless/static-debian12`). The image contains
only `/adbswitcher` and `/etc/adbswitcher/config.yaml` (mounted in by the
operator). No shell.

```Dockerfile
# Builder stage
FROM golang:1.23 AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -ldflags='-s -w' -o /out/adbswitcher ./cmd/adbswitcher

# Runtime stage
FROM gcr.io/distroless/static-debian12
COPY --from=build /out/adbswitcher /adbswitcher
EXPOSE 8080 8081
ENTRYPOINT ["/adbswitcher"]
CMD ["--config", "/etc/adbswitcher/config.yaml"]
```

### 4.3 Kubernetes shape (illustrative)

- **Deployment** with `replicas: N` (see SCALING.md for picking N).
- **Service** with two ports: 8080 (ingress) and 8081 (admin).
- **HorizontalPodAutoscaler** keyed off
  `adbswitcher_task_queue_depth` (sum across priorities) or P95 of
  `adbswitcher_task_queue_wait_seconds`.
- **PodDisruptionBudget** with `minAvailable: max(1, N-1)`.
- Per-DB credentials mounted as Secrets and referenced from
  `databases[].dsn` — no DSN literals in the YAML in production.

## 5. Failure & recovery

| Failure                              | What happens                                                       | Recovery                                  |
|--------------------------------------|--------------------------------------------------------------------|-------------------------------------------|
| One DB becomes unreachable           | Health probe flips it to `unhealthy`; dispatcher returns `db_unavailable` for tasks targeted at it. | Probe re-detects and re-enables.          |
| One DB is slow                       | Engine workers for that DB block on conns; queue depth grows.      | Backpressure protects other DBs.          |
| Switcher pod crashes                 | In-flight tasks **lost** (in-memory queue).                        | Client-driven retry. **v2:** durable queue. |
| Network partition switcher↔client    | Callbacks fail; bounded retries; dead-letter on exhaustion.        | Client polls a sibling endpoint **(future)**. |
| All DBs unhealthy                    | Readiness drops; LB removes pod; clients see 503/timeouts.         | DB recovery; readiness flips back.        |

## 6. Open questions

- **Cross-AZ deployment.** Should the switcher prefer same-AZ DB
  connections? `database/sql` has no AZ awareness; we'd need a custom
  resolver or per-AZ instance fleets.
- **Hot reload of `databases[]` from YAML.** A SIGHUP handler that
  re-reads the file and diffs against the registry would be friendlier
  than admin-API-only changes. Defer until operator demand is real.
- **Persistent dead-letter store.** Disk file? Object storage? Operator
  preference TBD.
