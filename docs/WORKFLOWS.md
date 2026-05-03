# Workflows

This document enumerates every data and activity flow currently
implemented in the ADB Switcher (M2 / `m2-engine-and-sender` branch,
in-memory backend). For each flow it shows the call sequence, the
file:line of the call sites, and the actual code fragments that
implement the step.

The PG backend (M3) will substitute the same interfaces with durable
storage; the workflows below are the contract those substitutions must
honor.

---

## 0. Component map

```
                   ┌─────────────────────┐
   client POST ───▶│ ingress.Server      │   POST /v1/tasks
                   └─────────┬───────────┘
                             │ Push(task)
                             ▼
                   ┌─────────────────────┐    ┌────────────────────┐
                   │ inmem.Backend       │◀──▶│ outbox.Outbox view │
                   │  (queue.Queue view) │    └────────┬───────────┘
                   └─────────┬───────────┘             │
                             │ Claim → Lease           │ Claim → DeliveryLease
                             ▼                         ▼
                   ┌─────────────────────┐    ┌────────────────────┐
                   │ dispatcher          │    │ callback sender    │
                   │  .Run / routeFailed │    │  .Run / .deliver   │
                   └─────────┬───────────┘    └────────┬───────────┘
                             │ Submit(lease)           │ HTTP POST
                             ▼                         ▼
                   ┌─────────────────────┐         client callback URL
                   │ engine.Worker       │
                   │  per database       │
                   │  → Executor (DB)    │
                   └─────────────────────┘
                             ▲
                             │ Lease.Ack(result)  ───▶ outbox row appended
                             │ Lease.Nack(reason) ───▶ task re-queued at head
```

Composition root that wires everything: `internal/server/server.go`.

---

## 1. Workflow index

| #  | Flow                                  | Entry point                               | Terminal action                                  |
|----|---------------------------------------|-------------------------------------------|--------------------------------------------------|
| 1  | Startup                               | `server.New` → `server.Run`               | All goroutines running, `ready=true`             |
| 2  | Task ingestion                        | `POST /v1/tasks`                          | Task in queue, 202 to client                     |
| 3  | Task dispatch                         | `dispatcher.Run` (loop)                   | `engine.Submit(lease)` — engine owns the lease   |
| 4  | SQL execution + result production     | `engine.runWorker` → `engine.handle`      | `lease.Ack(result)` → result in outbox           |
| 5  | Result delivery                       | `callback.runWorker` → `deliver`          | HTTP 2xx received → `lease.Ack()` (row removed)  |
| 6  | Routing failure (`unknown_database`)  | `dispatcher.routeFailed`                  | Synthetic result Ack'd → delivered like any other |
| 7  | Per-client FIFO + priority eligibility | `inmem.findEligibleLocked`                | Eligible task chosen for `Claim`                 |
| 8  | Duplicate / full / closed rejection   | `inmem.Push` (validation branches)        | `409 / 429 / 503` to client                      |
| 9  | Engine retry on transient failure     | `engine.classifyError` + `Lease.Nack`     | Task back at queue head for next dispatch        |
| 10 | Sender retry on transient failure     | `httpSender.deliver` (Nack branch)        | Outbox row stays; next sender claims it          |
| 11 | Sender dead-letter on permanent 4xx   | `httpSender.deliver` (Ack on 4xx)         | Outbox row removed; logged                       |
| 12 | Graceful shutdown                     | `parentCtx.Done()` in `server.Run`        | All goroutines exited, outbox drained            |
| 13 | Admin: `/healthz`, `/readyz`, queues  | `admin.Server` handlers                   | JSON / plain-text response                       |

---

## 2. Workflow details

### 2.1 Startup

| # | What happens                                        | Where                          | Snippet                                             |
|---|-----------------------------------------------------|--------------------------------|-----------------------------------------------------|
| 1 | `cmd/adbswitcher` loads YAML config                 | `cmd/adbswitcher/main.go:30`   | `cfg, err := config.Load(*configPath)`              |
| 2 | Build server (no I/O yet)                            | `cmd/adbswitcher/main.go:36`   | `srv, err := server.New(cfg, server.Hooks{...})`    |
| 3 | Install signal handler → ctx cancels on SIGINT/TERM | `cmd/adbswitcher/main.go:42`   | `ctx, cancel := signal.NotifyContext(...)`          |
| 4 | Backend (queue + outbox) constructed                | `internal/server/server.go:81` | `backend, err := inmem.New(inmem.Options{...})`     |
| 5 | Sender, dispatcher, ingress, admin constructed      | `internal/server/server.go:90–113` | `s.dispatch = dispatcher.New(...)` etc.         |
| 6 | `server.Run` → schema hooks (no-op for inmem)       | `internal/server/server.go:122–126` | `s.queue.EnsureSchema(parentCtx)`              |
| 7 | For each `cfg.Databases`: open pool + build engine  | `internal/server/server.go:129–134` | `s.bringUpDatabase(parentCtx, spec)`           |
| 8 | Goroutines started: per-engine, dispatcher, sender, ingress, admin | `internal/server/server.go:145–187` | `go func() { eng.Run(engineCtx) ... }()`  |
| 9 | `ready=true`; block on `parentCtx.Done()`           | `internal/server/server.go:189–195` | `s.ready.Store(true) ... <-parentCtx.Done()`   |

```260:272:internal/server/server.go
func (s *Server) bringUpDatabase(ctx context.Context, spec config.DatabaseSpec) error {
	if err := s.registry.Add(ctx, spec); err != nil {
		return fmt.Errorf("registry.Add: %w", err)
	}
	eng, err := s.newEngine(ctx, spec)
	if err != nil {
		return fmt.Errorf("engine factory: %w", err)
	}
	s.enginesMu.Lock()
	s.engines[spec.Name] = eng
	s.enginesMu.Unlock()
	return nil
}
```

```276:292:internal/server/server.go
func (s *Server) defaultNewEngine(_ context.Context, spec config.DatabaseSpec) (engine.Engine, error) {
	db, ok := s.registry.Get(spec.Name)
	if !ok {
		return nil, fmt.Errorf("server: database %q not in registry", spec.Name)
	}
	workers := spec.MaxOpenConns
	if workers <= 0 {
		workers = 8
	}
	return engine.New(engine.Options{
		DatabaseName:     spec.Name,
		DB:               db,
		StatementTimeout: time.Duration(spec.StatementTimeoutSeconds) * time.Second,
		RateLimitPerSec:  spec.RateLimitPerSecond,
		Workers:          workers,
	})
}
```

> **M2 caveat.** `pool.Open` and `registry.Add` are still stubs; the
> default engine factory therefore produces an engine bound to a `*pool.DB`
> whose `*sql.DB` is `nil`. M3 fills these in. Tests bypass the default
> via `Hooks.NewEngine` or `Server.RegisterEngine`.

---

### 2.2 Task ingestion (`POST /v1/tasks`)

| # | What happens                                              | Where                          | Snippet                                                            |
|---|-----------------------------------------------------------|--------------------------------|--------------------------------------------------------------------|
| 1 | HTTP request hits `POST /v1/tasks`                        | `internal/ingress/http.go:57`  | `mux.HandleFunc("POST /v1/tasks", s.handleSubmit)`                  |
| 2 | JSON-decode body into `task.Task`                         | `internal/ingress/http.go:91`  | `json.NewDecoder(r.Body).Decode(&t)`                               |
| 3 | Validate envelope                                         | `internal/ingress/http.go:95`  | `t.Validate()`                                                     |
| 4 | Fill `ClientID` if absent (`url:<scheme>://<host>`)        | `internal/ingress/http.go:99`  | `t.ApplyDefaults()`                                                |
| 5 | Stamp receive time (used for `queued_ms` later)           | `internal/ingress/http.go:100` | `t.ReceivedAt = time.Now().UTC()`                                  |
| 6 | Push onto the priority queue                              | `internal/ingress/http.go:102` | `s.q.Push(r.Context(), &t)`                                        |
| 7a | OK → 202 with `{query_uid, status:"queued"}`              | `internal/ingress/http.go:103–107` | `writeJSON(w, http.StatusAccepted, ...)`                       |
| 7b | `ErrDuplicate` → 409                                     | `internal/ingress/http.go:108` | `writeError(w, http.StatusConflict, "duplicate", ...)`              |
| 7c | `ErrFull` → 429                                          | `internal/ingress/http.go:110` | `writeError(w, http.StatusTooManyRequests, "queue_full", ...)`      |
| 7d | `ErrClosed` → 503                                        | `internal/ingress/http.go:112` | `writeError(w, http.StatusServiceUnavailable, "draining", ...)`     |

```88:117:internal/ingress/http.go
func (s *Server) handleSubmit(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	var t task.Task
	if err := json.NewDecoder(r.Body).Decode(&t); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	if err := t.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	t.ApplyDefaults()
	t.ReceivedAt = time.Now().UTC()

	switch err := s.q.Push(r.Context(), &t); {
	case err == nil:
		writeJSON(w, http.StatusAccepted, map[string]string{
			"query_uid": t.QueryUID,
			"status":    "queued",
		})
	case errors.Is(err, queue.ErrDuplicate):
		writeError(w, http.StatusConflict, "duplicate", err.Error())
	case errors.Is(err, queue.ErrFull):
		writeError(w, http.StatusTooManyRequests, "queue_full", err.Error())
	case errors.Is(err, queue.ErrClosed):
		writeError(w, http.StatusServiceUnavailable, "draining", err.Error())
	default:
		writeError(w, http.StatusInternalServerError, "internal", err.Error())
	}
}
```

`Push` itself enforces validation, dedup, capacity, then assigns a
monotonic `seq` (used by §2.7) and signals waiters:

```181:221:internal/inmem/inmem.go
func (b *Backend) Push(ctx context.Context, t *task.Task) error {
	if t == nil {
		return errors.New("inmem: nil task")
	}
	if !t.Priority.Valid() {
		return fmt.Errorf("inmem: invalid priority %d", t.Priority)
	}
	if t.QueryUID == "" {
		return errors.New("inmem: query_uid required")
	}
	if t.ClientID == "" {
		return errors.New("inmem: client_id required (call task.ApplyDefaults before Push)")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed {
		return queue.ErrClosed
	}

	b.gcSeenLocked()
	if _, exists := b.seen[t.QueryUID]; exists {
		return queue.ErrDuplicate
	}

	idx := int(t.Priority) - 1
	if b.queues[idx].Len() >= b.capacities[idx] {
		return queue.ErrFull
	}

	b.nextSeq++
	entry := &taskEntry{seq: b.nextSeq, task: t, enqueuedAt: b.now()}
	b.queues[idx].PushBack(entry)
	b.seen[t.QueryUID] = b.now()
	b.signalLocked()
	return nil
}
```

---

### 2.3 Task dispatch

| # | What happens                                              | Where                                  | Snippet                                                               |
|---|-----------------------------------------------------------|----------------------------------------|-----------------------------------------------------------------------|
| 1 | Dispatcher loop starts (one goroutine)                    | `internal/server/server.go:158–164`    | `go func() { s.dispatch.Run(dispatcherCtx) ... }()`                    |
| 2 | Block on `queue.Claim` until an eligible task exists      | `internal/dispatcher/dispatcher.go:66` | `lease, err := d.q.Claim(ctx, d.workerID)`                            |
| 3 | Translate ctx-cancel / closed into clean exit             | `internal/dispatcher/dispatcher.go:67–72` | `if errors.Is(err, context.Canceled) ... return nil`               |
| 4 | Look up the engine for `task.DatabaseHint`                | `internal/dispatcher/dispatcher.go:73–74` | `eng, ok := d.engines.EngineFor(t.DatabaseHint)`                   |
| 5a | Hit → submit lease to engine                             | `internal/dispatcher/dispatcher.go:79` | `eng.Submit(ctx, lease)`                                              |
| 5b | Miss → §2.6 routing failure                              | `internal/dispatcher/dispatcher.go:75–78` | `d.routeFailed(ctx, lease)`                                       |
| 6 | If `engine.Submit` returned `ErrShuttingDown`, `Nack` and reclaim later | `internal/dispatcher/dispatcher.go:79–91` | `_ = lease.Nack(context.Background(), "engine_submit_failed: ...")` |

```64:93:internal/dispatcher/dispatcher.go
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
```

`engine.Submit` is a blocking send onto the worker pool's input channel
that yields to ctx-cancel and to engine shutdown:

```153:165:internal/engine/engine.go
func (w *Worker) Submit(ctx context.Context, lease queue.Lease) error {
	if w.closed.Load() {
		return ErrShuttingDown
	}
	select {
	case w.in <- lease:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-w.stopCh:
		return ErrShuttingDown
	}
}
```

---

### 2.4 SQL execution + result production

| # | What happens                                        | Where                                | Snippet                                                                    |
|---|-----------------------------------------------------|--------------------------------------|----------------------------------------------------------------------------|
| 1 | Worker pool drains the input channel                | `internal/engine/engine.go:188–210`  | `case lease, ok := <-w.in:` … `w.handle(parentCtx, lease)`                  |
| 2 | Compute `queued_ms` = now − `task.ReceivedAt`       | `internal/engine/engine.go:213–214`  | `queuedFor := w.now().Sub(t.ReceivedAt)`                                   |
| 3 | Apply token-bucket rate limit (per-DB QPS cap)      | `internal/engine/engine.go:216–229`  | `w.rl.Wait(parentCtx)`                                                     |
| 4 | Build per-task ctx with `statement_timeout`         | `internal/engine/engine.go:231–236`  | `execCtx, cancel = context.WithTimeout(parentCtx, w.timeout)`               |
| 5 | Execute SQL — Query vs Exec via classifier          | `internal/engine/engine.go:261–295`  | `if isQuery(t.SQL) { rows, err := w.db.QueryContext(...) } ...`             |
| 6 | Marshal `*sql.Rows` → `[][]*string` (NULL/BYTEA-aware) | `internal/engine/engine.go:351–395` | `for rows.Next() { rows.Scan(ptrs...); convertRow(raw, colTypes) }`         |
| 7 | Classify error path → `db_error`/`timeout`/`db_unavailable`/`cancelled` | `internal/engine/engine.go:299–315` | `case errors.Is(err, context.DeadlineExceeded): res.Status = task.StatusTimeout` |
| 8 | Stamp `elapsed_ms`                                   | `internal/engine/engine.go:240–242`  | `res.ElapsedMS = w.now().Sub(started).Milliseconds()`                       |
| 9 | `Ack` the lease → atomically removes from queue + appends to outbox | `internal/engine/engine.go:250–252` | `_ = lease.Ack(context.Background(), res)`                                  |

The Ack uses `context.Background()` so a parent-ctx cancellation
mid-execution doesn't lose the result; classification is responsible for
turning ctx errors into the right `Status`.

```212:243:internal/engine/engine.go
func (w *Worker) handle(parentCtx context.Context, lease queue.Lease) {
	t := lease.Task()
	queuedFor := w.now().Sub(t.ReceivedAt)

	if w.rl != nil {
		if err := w.rl.Wait(parentCtx); err != nil {
			res := &task.Result{
				QueryUID: t.QueryUID,
				Status:   task.StatusCancelled,
				Database: w.name,
				QueuedMS: queuedFor.Milliseconds(),
				Labels:   t.Labels,
				Error:    &task.ResultError{Code: "cancelled", Message: err.Error()},
			}
			w.ackLeftover(lease, res)
			return
		}
	}

	execCtx := parentCtx
	cancel := func() {}
	if w.timeout > 0 {
		execCtx, cancel = context.WithTimeout(parentCtx, w.timeout)
	}
	defer cancel()

	started := w.now()
	res := w.execute(execCtx, t)
	res.QueuedMS = queuedFor.Milliseconds()
	res.ElapsedMS = w.now().Sub(started).Milliseconds()
	w.ackLeftover(lease, res)
}
```

```261:295:internal/engine/engine.go
func (w *Worker) execute(ctx context.Context, t *task.Task) *task.Result {
	res := &task.Result{
		QueryUID: t.QueryUID,
		Database: w.name,
		Labels:   t.Labels,
	}

	if isQuery(t.SQL) {
		rows, err := w.db.QueryContext(ctx, t.SQL, t.Args...)
		if err != nil {
			return classifyError(res, err)
		}
		defer rows.Close()
		cols, data, scanErr := scanRows(rows)
		if scanErr != nil {
			return classifyError(res, scanErr)
		}
		res.Status = task.StatusOK
		res.Columns = cols
		res.Rows = data
		return res
	}

	r, err := w.db.ExecContext(ctx, t.SQL, t.Args...)
	if err != nil {
		return classifyError(res, err)
	}
	if r != nil {
		if affected, affErr := r.RowsAffected(); affErr == nil {
			res.RowsAffected = affected
		}
	}
	res.Status = task.StatusOK
	return res
}
```

The Ack itself is the critical "atomic queue→outbox" step:

```489:518:internal/inmem/inmem.go
func (l *leaseImpl) Ack(ctx context.Context, result *task.Result) error {
	l.mu.Lock()
	if l.done {
		l.mu.Unlock()
		return queue.ErrLeaseLost
	}
	l.done = true
	l.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}

	l.b.mu.Lock()
	defer l.b.mu.Unlock()

	delete(l.b.inFlight, l.entry.task.ClientID)

	if result != nil {
		entry := &outboxEntry{
			id:          l.b.outboxNext.Add(1),
			result:      result,
			callbackURL: l.entry.task.CallbackURL,
			enqueuedAt:  l.b.now(),
		}
		l.b.outbox.PushBack(entry)
	}
	l.b.signalLocked()
	return nil
}
```

---

### 2.5 Result delivery (callback sender)

| # | What happens                                   | Where                                | Snippet                                                                     |
|---|------------------------------------------------|--------------------------------------|-----------------------------------------------------------------------------|
| 1 | Sender starts N workers (`MaxConcurrentDeliveries`) | `internal/callback/callback.go:107–115` | `for i := 0; i < s.workers; i++ { go s.runWorker(ctx, ob, idx) }`        |
| 2 | Worker blocks on `outbox.Claim`                 | `internal/callback/callback.go:122`  | `lease, err := ob.Claim(ctx, workerID)`                                     |
| 3 | Marshal `*task.Result` to JSON                  | `internal/callback/callback.go:153`  | `payload, err := json.Marshal(res)`                                         |
| 4 | Build POST request bound to senderCtx           | `internal/callback/callback.go:163`  | `http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))` |
| 5 | POST with per-attempt timeout                   | `internal/callback/callback.go:172`  | `resp, err := s.http.Do(req)`                                               |
| 6 | Classify response per `INTERFACES.md` §2.1     | `internal/callback/callback.go:212–224` | `case status >= 200 && status < 300: return outcomeOK ...`               |
| 7a | 2xx → `Ack` (row removed from outbox)          | `internal/callback/callback.go:182–183` | `_ = lease.Ack(context.Background())`                                    |
| 7b | 408 / 429 / 5xx → `Nack` (row stays for retry) | `internal/callback/callback.go:184–188` | `_ = lease.Nack(context.Background(), fmt.Sprintf("http_%d", ...))`      |
| 7c | Other 4xx → dead-letter Ack (row removed, logged) | `internal/callback/callback.go:189–197` | `s.log.Warn("callback: permanent 4xx; dead-lettering", ...) ; _ = lease.Ack(...)` |
| 7d | Transport error / timeout → Nack               | `internal/callback/callback.go:172–177` | `_ = lease.Nack(context.Background(), "transport: "+err.Error())`        |

```119:141:internal/callback/callback.go
func (s *httpSender) runWorker(ctx context.Context, ob outbox.Outbox, idx int) {
	workerID := fmt.Sprintf("%s-%d", s.workerID, idx)
	for {
		lease, err := ob.Claim(ctx, workerID)
		if err != nil {
			if errors.Is(err, context.Canceled) ||
				errors.Is(err, context.DeadlineExceeded) ||
				errors.Is(err, outbox.ErrClosed) {
				return
			}
			s.log.Warn("callback: claim error; backing off",
				"worker", workerID, "error", err.Error())
			select {
			case <-ctx.Done():
				return
			case <-time.After(250 * time.Millisecond):
			}
			continue
		}

		s.deliver(ctx, lease)
	}
}
```

```145:198:internal/callback/callback.go
func (s *httpSender) deliver(ctx context.Context, lease outbox.DeliveryLease) {
	res := lease.Result()
	url := lease.CallbackURL()
	queryUID := ""
	if res != nil {
		queryUID = res.QueryUID
	}

	payload, err := json.Marshal(res)
	if err != nil {
		s.log.Error("callback: marshal failed; dropping",
			"query_uid", queryUID, "url", url, "error", err.Error())
		_ = lease.Ack(context.Background())
		return
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		s.log.Warn("callback: request build failed; nacking",
			"query_uid", queryUID, "url", url, "error", err.Error())
		_ = lease.Nack(context.Background(), "request_build: "+err.Error())
		return
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := s.http.Do(req)
	if err != nil {
		s.log.Warn("callback: transport error; nacking",
			"query_uid", queryUID, "url", url, "error", err.Error())
		_ = lease.Nack(context.Background(), "transport: "+err.Error())
		return
	}
	defer resp.Body.Close()

	switch outcome := classifyResponse(resp.StatusCode); outcome {
	case outcomeOK:
		_ = lease.Ack(context.Background())
	case outcomeTransient:
		s.log.Info("callback: transient HTTP status; nacking",
			"query_uid", queryUID, "url", url, "status", resp.StatusCode)
		_ = lease.Nack(context.Background(),
			fmt.Sprintf("http_%d", resp.StatusCode))
	case outcomePermanent:
		s.log.Warn("callback: permanent 4xx; dead-lettering",
			"query_uid", queryUID, "url", url, "status", resp.StatusCode)
		_ = lease.Ack(context.Background())
	}
}
```

`outbox.Claim` is the dual of `queue.Claim` over the same `inmem.Backend`:

```387:412:internal/inmem/inmem.go
func (b *Backend) ClaimDelivery(ctx context.Context, workerID string) (outbox.DeliveryLease, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			return nil, outbox.ErrClosed
		}
		if entry := b.findEligibleOutboxLocked(); entry != nil {
			entry.leaseHolder = workerID
			entry.attempts++
			b.outboxIF[entry.id] = entry
			b.mu.Unlock()
			return &deliveryLeaseImpl{b: b, entry: entry}, nil
		}
		wakeup := b.wakeup
		b.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-wakeup:
		}
	}
}
```

`DeliveryLease.Ack` removes the row outright; `Nack` only releases the
in-flight marker so the next sender (in the same process or a peer in
PG mode) can pick it up:

```568:617:internal/inmem/inmem.go
func (l *deliveryLeaseImpl) Ack(ctx context.Context) error {
	l.mu.Lock()
	if l.done {
		l.mu.Unlock()
		return outbox.ErrLeaseLost
	}
	l.done = true
	l.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}

	l.b.mu.Lock()
	defer l.b.mu.Unlock()

	delete(l.b.outboxIF, l.entry.id)
	for e := l.b.outbox.Front(); e != nil; e = e.Next() {
		if e.Value.(*outboxEntry).id == l.entry.id {
			l.b.outbox.Remove(e)
			break
		}
	}
	l.b.signalLocked()
	return nil
}

func (l *deliveryLeaseImpl) Nack(ctx context.Context, _ string) error {
	l.mu.Lock()
	if l.done {
		l.mu.Unlock()
		return outbox.ErrLeaseLost
	}
	l.done = true
	l.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}

	l.b.mu.Lock()
	defer l.b.mu.Unlock()

	delete(l.b.outboxIF, l.entry.id)
	l.b.signalLocked()
	return nil
}
```

---

### 2.6 Routing failure (`unknown_database`)

ADR-014 collapses every result delivery onto the outbox path, including
the synthetic `routing_failed` result the dispatcher creates when the
task's `database_hint` does not match any registered engine.

| # | What happens                                       | Where                                  | Snippet                                                                              |
|---|----------------------------------------------------|----------------------------------------|--------------------------------------------------------------------------------------|
| 1 | Dispatcher fails the lookup                         | `internal/dispatcher/dispatcher.go:74–78` | `eng, ok := d.engines.EngineFor(t.DatabaseHint); if !ok { d.routeFailed(ctx, lease) }` |
| 2 | Synthesize a `routing_failed` result               | `internal/dispatcher/dispatcher.go:104–113` | `r := &task.Result{Status: task.StatusRoutingFailed, Error: &task.ResultError{Code: "unknown_database", ...}}` |
| 3 | `Ack` the lease with that result                    | `internal/dispatcher/dispatcher.go:114` | `_ = lease.Ack(context.Background(), r)`                                              |
| 4 | inmem `Ack` removes from queue + appends to outbox | `internal/inmem/inmem.go:489–518`      | (see §2.4)                                                                           |
| 5 | Sender picks it up like any other result            | §2.5                                   | —                                                                                    |

```99:115:internal/dispatcher/dispatcher.go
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
```

> **Why one path, not two.** Earlier drafts had the dispatcher invoke
> the callback sender directly for `routing_failed`. That created two
> delivery code paths and made double-delivery possible during
> shutdown (synchronous send then outbox send). With the single-path
> design every result has exactly the same lifecycle.

---

### 2.7 Per-client FIFO + priority eligibility

Every `Push` assigns a monotonic `seq` (§2.2). `Claim` uses that `seq`
to enforce ADR-012:

> Per-client FIFO is absolute. Priority orders work **across** clients
> only, never **within** a single `client_id`'s stream.

| # | What happens                                                                       | Where                                  | Snippet                                                                  |
|---|------------------------------------------------------------------------------------|----------------------------------------|--------------------------------------------------------------------------|
| 1 | Pick a priority by weighted lottery                                                | `internal/inmem/inmem.go:333–345`      | `r := b.rand.Intn(b.weightSum); for idx, w := range b.weights ...`        |
| 2 | Scan that priority's FIFO for the first eligible entry                             | `internal/inmem/inmem.go:293–306`      | `for e := q.Front(); ...` (skip if blocked or older-pending)              |
| 3 | An entry is *blocked* if its `client_id` is currently held by another worker       | `internal/inmem/inmem.go:296–299`      | `if _, blocked := b.inFlight[entry.task.ClientID]; blocked { continue }`  |
| 4 | An entry is also blocked if any **older** task (`seq` smaller) for the same client exists in any priority queue | `internal/inmem/inmem.go:300–302`, `:318–328` | `if b.hasOlderQueuedForClientLocked(entry.task.ClientID, entry.seq) { continue }` |
| 5 | Fallback: descend through remaining priorities                                     | `internal/inmem/inmem.go:265–278`      | `for p := task.MaxPriority; p >= task.MinPriority; p-- { ... }`           |
| 6 | On hit, remove from queue + record per-client in-flight + return Lease             | `internal/inmem/inmem.go:241–246`      | `b.inFlight[entry.task.ClientID] = entry; return &leaseImpl{...}`         |

```265:307:internal/inmem/inmem.go
func (b *Backend) findEligibleLocked() *taskEntry {
	picked := b.pickPriorityLocked()
	if entry := b.popEligibleFromPriorityLocked(picked); entry != nil {
		return entry
	}
	for p := task.MaxPriority; p >= task.MinPriority; p-- {
		if p == picked {
			continue
		}
		if entry := b.popEligibleFromPriorityLocked(p); entry != nil {
			return entry
		}
	}
	return nil
}

func (b *Backend) popEligibleFromPriorityLocked(p task.Priority) *taskEntry {
	q := b.queues[p-1]
	for e := q.Front(); e != nil; e = e.Next() {
		entry := e.Value.(*taskEntry)
		if _, blocked := b.inFlight[entry.task.ClientID]; blocked {
			continue
		}
		if b.hasOlderQueuedForClientLocked(entry.task.ClientID, entry.seq) {
			continue
		}
		q.Remove(e)
		return entry
	}
	return nil
}
```

End-to-end test that verifies this against a real ingress + dispatcher
+ engine: `TestEndToEnd_PerClientFIFO` in
`internal/server/server_test.go` — submits a low-priority task then a
high-priority task with the same `client_id` and asserts the low one
runs first.

---

### 2.8 Backpressure / rejection on `Push`

| Caller-visible outcome | Trigger                                              | inmem return         | Ingress mapping                                              |
|------------------------|------------------------------------------------------|----------------------|--------------------------------------------------------------|
| HTTP 400 `bad_request` | `Validate` failure                                   | n/a                  | `internal/ingress/http.go:95–98`                              |
| HTTP 409 `duplicate`   | `query_uid` seen within retention window             | `queue.ErrDuplicate` | `internal/ingress/http.go:108–109`                            |
| HTTP 429 `queue_full`  | per-priority depth at `MaxDepthPerPriority`          | `queue.ErrFull`      | `internal/ingress/http.go:110–111`                            |
| HTTP 503 `draining`    | backend already `Closed` (process shutting down)     | `queue.ErrClosed`    | `internal/ingress/http.go:112–113`                            |
| HTTP 500 `internal`    | unexpected error from the backend                    | other                | `internal/ingress/http.go:114–115`                            |

The classification source is §2.2 above; the relevant inmem branches:

```201:213:internal/inmem/inmem.go
	if b.closed {
		return queue.ErrClosed
	}

	b.gcSeenLocked()
	if _, exists := b.seen[t.QueryUID]; exists {
		return queue.ErrDuplicate
	}

	idx := int(t.Priority) - 1
	if b.queues[idx].Len() >= b.capacities[idx] {
		return queue.ErrFull
	}
```

---

### 2.9 Engine retry on transient failure

When a result is determined **transient** (DB connection lost mid-query,
shutdown leftover) the engine `Nack`s the lease so the task goes back to
the head of its priority FIFO; the next dispatcher iteration claims it.

| # | What happens                                              | Where                                | Snippet                                                       |
|---|-----------------------------------------------------------|--------------------------------------|---------------------------------------------------------------|
| 1 | Worker takes a lease while shutdown has begun             | `internal/engine/engine.go:198–206`  | `if w.closed.Load() { w.nackLeftover(lease, ...); return }`    |
| 2 | Run loop drains channel after workers exit                | `internal/engine/engine.go:181–185`  | `close(w.in); for lease := range w.in { w.nackLeftover(...) }` |
| 3 | `Nack` re-queues at the **front** of the priority FIFO    | `internal/inmem/inmem.go:523–544`    | `l.b.queues[idx].PushFront(l.entry)`                           |

> **No backoff in inmem v1.** PG backend will add `available_at`-based
> backoff per `docs/QUEUE.md` §4. The interface signature
> (`Nack(ctx, reason)`) already accommodates it.

---

### 2.10 Sender retry on transient failure

The contract from `INTERFACES.md` §2.1 is:

| HTTP from client | Sender action |
|------------------|---------------|
| 2xx              | `Ack`         |
| 408, 429, 5xx    | `Nack`        |
| Other 4xx        | `Ack` + dead-letter log |
| Transport error / timeout | `Nack` |

```212:224:internal/callback/callback.go
func classifyResponse(status int) outcome {
	switch {
	case status >= 200 && status < 300:
		return outcomeOK
	case status == http.StatusRequestTimeout, status == http.StatusTooManyRequests:
		return outcomeTransient
	case status >= 500:
		return outcomeTransient
	case status >= 400:
		return outcomePermanent
	}
	return outcomeTransient
}
```

A `Nack` only releases the in-flight marker; the row stays in
`b.outbox` and the next `ClaimDelivery` returns it (subject to the
ctx-cancel guard in `inmem.go:387–391` that prevents a hot loop on a
permanently unreachable target).

---

### 2.11 Sender dead-letter on permanent 4xx

| # | What happens                                              | Where                                | Snippet                                                                               |
|---|-----------------------------------------------------------|--------------------------------------|---------------------------------------------------------------------------------------|
| 1 | Sender sees 4xx (not 408/429)                              | `internal/callback/callback.go:220–221` | `case status >= 400: return outcomePermanent`                                       |
| 2 | Log with `status` + `query_uid` + `url`                   | `internal/callback/callback.go:189–192` | `s.log.Warn("callback: permanent 4xx; dead-lettering", "status", resp.StatusCode)` |
| 3 | `Ack` so the row leaves the outbox (no infinite retry)    | `internal/callback/callback.go:196`  | `_ = lease.Ack(context.Background())`                                                  |

> **M2 limitation.** The dead-letter audit trail is the log line + the
> (future) `adbswitcher_callback_dead_letters_total` counter. PG mode
> will mirror the row into a separate `adb_results_dead` table for
> operator review — see ADR-014.

---

### 2.12 Graceful shutdown

Triggered by SIGINT/SIGTERM at the binary or by `cancel()` in tests.

| # | Step                                          | Where                                  | Snippet                                                       |
|---|-----------------------------------------------|----------------------------------------|---------------------------------------------------------------|
| 1 | `parentCtx.Done()` unblocks `server.Run`     | `internal/server/server.go:195`        | `<-parentCtx.Done()`                                          |
| 2 | `ready` flips to false → `/readyz` 503'es    | `internal/server/server.go:197`        | `s.ready.Store(false)`                                        |
| 3 | Bounded shutdown ctx                          | `internal/server/server.go:203–204`    | `shutdownCtx, _ := context.WithTimeout(..., grace)`            |
| 4 | Stop ingress (no new tasks accepted)          | `internal/server/server.go:206–208`    | `s.ingress.Stop(shutdownCtx)`                                  |
| 5 | Cancel dispatcher (its `Claim` returns ctx.Err) | `internal/server/server.go:210`      | `dispatcherCancel()`                                           |
| 6 | Cancel engines: workers exit, leftover leases Nack'd back to queue | `internal/server/server.go:211` | `engineCancel()`                                          |
| 7 | Drain outbox: poll `outbox.Depth() == 0` or hit grace | `internal/server/server.go:213, 241–255` | `for { if s.outbox.Depth() == 0 { return }; select ... }` |
| 8 | Cancel sender                                 | `internal/server/server.go:215`        | `senderCancel()`                                               |
| 9 | Wait on the worker WaitGroup                  | `internal/server/server.go:217`        | `workers.Wait()`                                               |
| 10 | Stop admin (last so /metrics stays up while we drained) | `internal/server/server.go:219–222` | `s.admin.Stop(shutdownCtx)`                            |
| 11 | Close backend (queue + outbox views) and registry | `internal/server/server.go:224–232` | `s.queue.Close(); s.outbox.Close(); s.registry.Close(...)` |

```195:235:internal/server/server.go
	<-parentCtx.Done()
	s.log.Info("server: shutting down")
	s.ready.Store(false)

	grace := s.cfg.ShutdownGrace()
	if grace <= 0 {
		grace = 30 * time.Second
	}
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), grace)
	defer shutdownCancel()

	if err := s.ingress.Stop(shutdownCtx); err != nil {
		s.log.Warn("server: ingress stop error", "error", err.Error())
	}

	dispatcherCancel()
	engineCancel()

	s.drainOutbox(shutdownCtx)

	senderCancel()

	workers.Wait()

	if err := s.admin.Stop(shutdownCtx); err != nil {
		s.log.Warn("server: admin stop error", "error", err.Error())
	}
	httpWG.Wait()

	if err := s.queue.Close(); err != nil {
		s.log.Warn("server: queue close error", "error", err.Error())
	}
	if err := s.outbox.Close(); err != nil && !errors.Is(err, queue.ErrClosed) {
		s.log.Warn("server: outbox close error", "error", err.Error())
	}
	if err := s.registry.Close(shutdownCtx); err != nil {
		s.log.Warn("server: registry close error", "error", err.Error())
	}
```

```241:255:internal/server/server.go
func (s *Server) drainOutbox(ctx context.Context) {
	const pollInterval = 25 * time.Millisecond
	for {
		if s.outbox.Depth() == 0 {
			return
		}
		select {
		case <-ctx.Done():
			s.log.Warn("server: outbox drain timed out",
				"remaining", s.outbox.Depth())
			return
		case <-time.After(pollInterval):
		}
	}
}
```

> **Drain semantics.** Anything that was already in the outbox at SIGTERM
> time is delivered before exit (within `shutdown_grace_seconds`). Tasks
> that were still in the queue at SIGTERM are *not* delivered: in PG
> mode they get re-claimed by another executor; in the inmem dev mode
> they are lost (dev mode is not a durability boundary). End-to-end
> assertion: `TestEndToEnd_ShutdownDrainsOutbox` in
> `internal/server/server_test.go`.

---

### 2.13 Admin / observability

| Endpoint                       | Handler                                     | Source                                       |
|--------------------------------|---------------------------------------------|----------------------------------------------|
| `GET /healthz`                 | always 200 / `OK`                           | `internal/admin/admin.go:89–92`              |
| `GET /readyz`                  | 200 / `READY` if `ready==true`, else 503    | `internal/admin/admin.go:94–101`             |
| `GET /admin/queues`            | `{depths: {priority: count}}` from `q.Depths()` | `internal/admin/admin.go:103–105`        |
| `GET /admin/databases`         | enumerates `registry.List()`                | `internal/admin/admin.go:107–118`            |
| `POST /admin/databases`        | M3 — currently 501                          | `internal/admin/admin.go:120–123`            |
| `DELETE /admin/databases/{name}` | M3 — currently 501                        | `internal/admin/admin.go:125–127`            |
| `GET /admin/stats`             | placeholder JSON                            | `internal/admin/admin.go:129–131`            |
| `GET /metrics`                 | Prometheus exposition (M2 stub)             | `internal/metrics/metrics.go`                |

```94:105:internal/admin/admin.go
func (s *Server) handleReadyz(w http.ResponseWriter, _ *http.Request) {
	if s.ready != nil && s.ready() {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("READY"))
		return
	}
	http.Error(w, "not ready", http.StatusServiceUnavailable)
}

func (s *Server) handleQueues(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"depths": s.q.Depths()})
}
```

---

## 3. Cross-cutting invariants

These are properties every workflow above must preserve. Each links to
the test that pins it.

| Invariant                                                                                  | Pinning test                                                                  |
|--------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------|
| Per-client absolute FIFO across priorities (ADR-012)                                       | `TestClaim_PerClientFIFO_HighPriorityDoesNotPreempt`, `TestEndToEnd_PerClientFIFO` |
| At most one in-flight task per `client_id`                                                 | `TestConcurrent_PerClientInvariantHolds`                                      |
| Same-`client_id` tasks complete in submission order under contention                       | `TestConcurrent_PerClientOrderPreserved`                                       |
| Duplicate `query_uid` rejected as 409 within the dedup window                              | `TestEndToEnd_DuplicateRejected409`                                            |
| `routing_failed` results reach the client via the same callback path as success            | `TestEndToEnd_RoutingFailed_StillCallsBack`                                    |
| Outbox rows present at SIGTERM are delivered (within grace)                                | `TestEndToEnd_ShutdownDrainsOutbox`                                            |
| Engine `Submit` after shutdown returns `ErrShuttingDown`                                   | `TestSubmit_ReturnsErrShuttingDownAfterCancel`                                 |
| Engine shutdown Nacks any leases buffered in its input channel                             | `TestRun_ShutdownNacksLeftovers`                                               |
| HTTP response classification matches `INTERFACES.md` §2.1                                  | `TestSender_NacksOn5xx`, `TestSender_NacksOn429And408`, `TestSender_DeadLettersOnPermanent4xx` |
| Sender exits promptly on ctx-cancel even with a permanently failing target                 | `TestSender_NacksOnTransportError`, drain test (above)                         |

---

## 4. PG-backend mapping (forward reference, M3)

The interfaces above are deliberately small enough that the PG backend
re-implements the same shapes. The mapping (already specified in
`docs/QUEUE.md`) is:

| In-memory operation                 | PG-backend equivalent                                                |
|-------------------------------------|----------------------------------------------------------------------|
| `Push` (§2.2)                        | `INSERT INTO adb_tasks ... + check adb_query_uid_log`                 |
| `Claim` (§2.3, §2.7)                 | `SELECT ... FROM adb_tasks WHERE NOT EXISTS (in_flight client_id) AND NOT EXISTS (older queued for client) FOR UPDATE SKIP LOCKED` |
| `Lease.Ack(result)` (§2.4)           | `BEGIN; DELETE adb_tasks; INSERT adb_results; INSERT adb_query_uid_log; COMMIT;` |
| `Lease.Nack` (§2.9)                  | `UPDATE adb_tasks SET available_at = now() + backoff, attempts++` |
| `outbox.Claim` (§2.5)                | `SELECT ... FROM adb_results FOR UPDATE SKIP LOCKED`                  |
| `DeliveryLease.Ack` (§2.5)           | `DELETE FROM adb_results WHERE id = ...`                              |
| `DeliveryLease.Nack` (§2.10)         | `UPDATE adb_results SET available_at = now() + backoff, attempts++` |
| Wakeup channel (`signalLocked`)      | `LISTEN adb_tasks_ready` / `LISTEN adb_results_ready`                 |
| `closed` flag                        | Pool close + drain                                                    |
