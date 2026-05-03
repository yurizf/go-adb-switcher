# Bugbot-style review of `go-adb-switcher`

**Scope:** entire repo at `initial-commit` (commit `057321e`). 18 Go files, ~2,850 LOC.

**Tooling baseline:**
- `go build ./...` — clean
- `go vet ./...` — clean
- `go test -race -count=1 ./...` — all 4 test packages pass (callback, engine, inmem, server)
- `staticcheck ./...` — 2 unused-field warnings
- `gosec ./...` — 2 findings (1 weak-RNG, 1 file-inclusion-via-variable)
- `golangci-lint` — not installed, skipped

**Caveat:** the README labels this a "design / skeleton phase" repo. Several findings flag stubbed code that's *intentionally* incomplete (`registry.Add`/`Remove`, `pool.Open`, `metrics.Init`, admin DB endpoints). I'm calling those out anyway because the function signatures don't make the stub status discoverable to a caller.

---

## CRITICAL

None — there are no findings that would crash the working test surface or compromise data integrity in the currently-implemented paths.

---

## HIGH

### H1. Ingress accepts unbounded request bodies — DoS surface
`internal/ingress/http.go:88-99`

```go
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
```

`Task.Validate` enforces `len(t.SQL) > 64*1024` *after* the JSON decoder has already buffered the entire body in memory. A client (or attacker) can POST a multi-GB body that gets fully decoded before we reject it. The ingress port is documented in `docs/ARCHITECTURE.md` as the public-facing surface.

**Fix:** wrap `r.Body` with `http.MaxBytesReader(w, r.Body, N)` before decoding (e.g. 256KiB — strictly larger than the validated 64KiB SQL ceiling plus headroom for envelope/labels/args). Also consider `decoder.DisallowUnknownFields()` so typos in the wire envelope don't silently land as zero-valued fields.

### H2. `engine.Worker` shutdown can panic on `send on closed channel`
`internal/engine/engine.go:153-186`

```go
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
...
func (w *Worker) Run(ctx context.Context) error {
	for i := 0; i < w.workers; i++ {
		w.wg.Add(1)
		go w.runWorker(ctx)
	}

	<-ctx.Done()
	w.closed.Store(true)
	w.stopOnce.Do(func() { close(w.stopCh) })
	w.wg.Wait()

	close(w.in)
	for lease := range w.in {
		w.nackLeftover(lease, "engine shutting down")
	}
	return nil
}
```

Race: a goroutine inside `Submit` can read `closed.Load() == false`, then get descheduled. `Run` proceeds: sets `closed=true`, closes `stopCh`, `wg.Wait()` returns, then `close(w.in)`. The descheduled `Submit` resumes and enters its `select`. Both `case w.in <- lease` (a send to a closed channel — *ready and panics*) and `case <-w.stopCh` are runnable; Go's select chooses pseudo-randomly. If it picks the send case → `panic: send on closed channel` taking the whole process down.

The window is small but real: it widens whenever `wg.Wait()` takes nonzero time (i.e., always — workers may be mid-query under their own context.Background-rooted Ack). Reproducing requires a flood of concurrent `Submit` calls during shutdown, which is exactly what the dispatcher does.

**Fix options:**
- Don't `close(w.in)` at all. Drain via `for { select { case l := <-w.in: nack(l); default: return } }`.
- Or guard `Submit` and `close(w.in)` with a `sync.RWMutex` (Submit takes RLock, close takes Lock).

The integration test `TestRun_ShutdownNacksLeftovers` doesn't exercise this race because it uses a single Submit before cancel.

---

## MEDIUM

### M1. `registry.SubscribeChanges` is wired but never publishes — subscribers block forever and leak
`internal/registry/registry.go:60-101`

```go
func (r *registry) Add(ctx context.Context, spec config.DatabaseSpec) error {
	_ = ctx
	_ = spec
	return errors.New("registry.Add: not implemented")
}

func (r *registry) Remove(ctx context.Context, name string, drainTimeout time.Duration) error {
	_ = ctx
	_ = name
	_ = drainTimeout
	return errors.New("registry.Remove: not implemented")
}
...
func (r *registry) SubscribeChanges() <-chan ChangeEvent {
	ch := make(chan ChangeEvent, 16)
	r.mu.Lock()
	r.subscribers = append(r.subscribers, ch)
	r.mu.Unlock()
	return ch
}
```

Three problems compounded:

1. `Add` and `Remove` return "not implemented" — but `server.Run` calls `bringUpDatabase` for every DB in config and only logs a warning on failure, so the production daemon comes up with **zero engines registered**, while the README and tests imply the wiring is real. Anyone running `make run` against the example config will get a daemon that 202-accepts every task and route-fails 100% of them. (`TestEndToEnd_HappyPath` only works because it uses `RegisterEngine` via the `Hooks.NewEngine` test path, bypassing `registry.Add` entirely.)
2. `SubscribeChanges` returns a channel that no code ever publishes to. A subscriber will park indefinitely.
3. `subscribers` is appended to but never drained, never closed, and there is no unsubscribe API. Channels and the slice grow without bound.

**Fix:** at minimum, make `Add`/`Remove` actually open the pool and emit `ChangeEvent`s, or remove `SubscribeChanges` from the public interface until M3 lands. Either way, `Close(ctx)` should iterate `subscribers` and `close(ch)` so receivers don't deadlock at shutdown.

### M2. Callback sender doesn't drain HTTP response bodies — defeats keep-alive
`internal/callback/callback.go:172-198`

```go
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
```

`net/http`'s docs: for the underlying connection to be reused, the body must be read to EOF *and* closed. With `MaxIdleConnsPerHost: 8` configured, every undelivered-body response forces a new TCP+TLS handshake on the next call. At `MaxConcurrentDeliveries: 64` against a slow client, this reduces effective delivery throughput substantially.

**Fix:**

```go
defer func() {
    _, _ = io.Copy(io.Discard, resp.Body)
    resp.Body.Close()
}()
```

Or read into a small `LimitReader(resp.Body, 4<<10)` — keeps malicious responses from filling memory while still enabling keep-alive.

### M3. `pool.DB.Open` is a stub returning an error — so config-driven DB registration silently skips every database
`internal/pool/pool.go:40-45` and `internal/server/server.go:260-272`

```go
func Open(ctx context.Context, spec config.DatabaseSpec) (*DB, error) {
	_ = ctx
	_ = spec
	// Implementation lands with the pool/engine milestone.
	return nil, errNotImplemented
}
```

```go
func (s *Server) bringUpDatabase(ctx context.Context, spec config.DatabaseSpec) error {
	if err := s.registry.Add(ctx, spec); err != nil {
		return fmt.Errorf("registry.Add: %w", err)
	}
	eng, err := s.newEngine(ctx, spec)
	if err != nil {
		return fmt.Errorf("engine factory: %w", err)
	}
```

`server.Run` loops over `cfg.Databases` calling `bringUpDatabase`, swallowing errors with `s.log.Warn(...)` and continuing. With `pool.Open` returning a stub error and `registry.Add` returning "not implemented", **every** database in `configs/example.yaml` triggers a warn log and the daemon comes up with no engines. README acknowledges "no end-to-end execution path is wired up yet"; the issue is that the *daemon still starts and accepts tasks*, returning `routing_failed` for all of them. Either hard-fail on bring-up failure when running in production mode, or document this much more loudly.

### M4. `inmem.Backend.gcSeenLocked` is O(N) per Push — throughput degrades over time
`internal/inmem/inmem.go:164-174`, called from `Push` line 205

```go
func (b *Backend) gcSeenLocked() {
	if b.seenRetention <= 0 {
		return
	}
	cutoff := b.now().Add(-b.seenRetention)
	for k, t := range b.seen {
		if t.Before(cutoff) {
			delete(b.seen, k)
		}
	}
}
```

Default retention is 7 days. A workload pushing 1k unique `query_uid`s/sec accrues ~600M map entries before any GC fires. Push holds `b.mu` exclusively, so all Claims, Acks, Nacks, and Depths queries also stall while gc walks the map. Throughput collapses long before 600M.

The doc-comment notes "fine for a dev/test backend" — agreed, but the same `Backend` is what `server.New` instantiates as the production runtime today. Either:

- run gc on a separate goroutine with a ticker, OR
- store seen entries in an ordered structure (heap or `container/list` keyed by enqueue time) so gc is O(expired), not O(total).

### M5. `dispatcher.Run` can hot-loop on persistent engine submit failures
`internal/dispatcher/dispatcher.go:64-92`

```go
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
			d.log.Warn("dispatcher: engine submit failed; nacking", ...)
			_ = lease.Nack(context.Background(), "engine_submit_failed: "+err.Error())
			if errors.Is(err, context.Canceled) {
				return nil
			}
		}
	}
}
```

If `eng.Submit` returns a non-Canceled error (e.g. `ErrShuttingDown`), the lease gets `Nack`'d. `inmem.leaseImpl.Nack` re-pushes the task to the **front** of the priority list (line 541: `b.queues[idx].PushFront(l.entry)`), so the very next `Claim` returns the same task, which submits to the same shutting-down engine, which fails the same way. The loop spins burning CPU and log volume until the shutdown ordering eventually cancels the dispatcher's `ctx`.

In `server.Run` the order is `ingress.Stop → dispatcherCancel → engineCancel`, so the engine starts shutting down *while* the dispatcher is still live. This window is exactly when M5 can fire. Race-detected tests don't catch it because they don't exercise high-throughput submit during shutdown.

**Fix:** on `engine.ErrShuttingDown`, treat as terminal and return from `Run`, or add a small backoff + ctx.Done watcher before retrying.

### M6. `gosec` G404 — weak RNG used for dispatcher lottery
`internal/inmem/inmem.go:126`

Not security-relevant in practice (the lottery only chooses which priority to drain, not anything an attacker can exploit), but `math/rand` is also not safe for concurrent use; the code correctly serializes via `b.mu`. Worth migrating to `math/rand/v2` (Go 1.22+) anyway, both because v2 is more ergonomic and because the explicit seed dance becomes unnecessary.

### M7. JSON decoder accepts unknown fields silently
`internal/ingress/http.go:91`

`json.NewDecoder(r.Body).Decode(&t)` — a typo like `"prio": 5` becomes priority 0 (which then fails `Priority.Valid()`, so it's caught), but a typo like `"data_base_hint": "primary"` results in `DatabaseHint == ""` and a confusing `400 task: database_hint required` — when the client thinks they sent it. Add `decoder.DisallowUnknownFields()` for clearer failures.

---

## LOW

### L1. `staticcheck`: unused fields
`internal/pool/pool.go:31-32`

```go
	status     atomic.Value // Status
	lastPingMS atomic.Int64
	addedAt    time.Time
```

`lastPingMS` and `addedAt` are declared but never read or written — `status` is the only one used. Either delete them or wire them through a future health-probe goroutine.

### L2. `gosec` G304 — `os.ReadFile(path)` with operator-supplied path
`internal/config/config.go:106`

False-positive in this context: `path` comes from the `--config` flag, which the operator controls. No user-input attack vector. Add `// #nosec G304` if you want clean gosec runs, or document this in a `BUGBOT.md` for the eventual real Bugbot.

### L3. Inconsistent exit codes in daemon main
`cmd/adbswitcher/main.go:33,39,53`

Config error → `os.Exit(2)`; server-init error → `os.Exit(1)`; runtime error → `os.Exit(1)`. Convention is the reverse (2 = usage, 1 = runtime). Pick one and document it; observability platforms key alerts off these.

### L4. `callback.classifyResponse` treats 1xx and 3xx as transient
`internal/callback/callback.go:212-224`

The default Go `http.Client` follows redirects, so a final-response 3xx is unusual and almost always permanent (misconfigured client URL). Currently they retry forever (well, until the outbox backend gives up — which the inmem backend doesn't). 1xx as a final response shouldn't happen but classifying explicitly is better than fall-through.

### L5. `inmem.Backend.deliveryLeaseImpl.Ack` does an O(N) linear scan to remove an outbox entry
`internal/inmem/inmem.go:584-590`

```go
	delete(l.b.outboxIF, l.entry.id)
	for e := l.b.outbox.Front(); e != nil; e = e.Next() {
		if e.Value.(*outboxEntry).id == l.entry.id {
			l.b.outbox.Remove(e)
			break
		}
	}
```

Store `*list.Element` on the `outboxEntry` at insertion time so Ack becomes O(1). Same applies to the task-side queue list.

### L6. `inmem.Backend.outboxView.Close()` closes the whole shared backend
`internal/inmem/inmem.go:460`

A caller holding only the `outbox.Outbox` view who calls `Close()` will silently terminate the queue side too. The doc-comment on `outboxView` explains the dual-role design but not this footfall. Either (a) make `outboxView.Close()` a no-op (the backend owner is responsible for shutdown), or (b) document loudly that closing either view closes the shared backend.

### L7. `task.DefaultClientID` returns ungreppable strings on parse failure
`internal/task/task.go:161-168`

If the URL fails to parse, returns `"url:" + callbackURL` — i.e., the entire raw URL goes into the `client_id` and onto the wire / into the queue's per-client FIFO map. `Validate` rejects unparseable URLs first in the normal flow, but this is a defensive function with a misleading-on-failure return.

### L8. `Server.RegisterEngine` doc says "Must be called before Run" but isn't enforced
`internal/server/server.go:294-301`

Calling it after `Run` adds the engine to the map but never starts its `Run` goroutine — so the engine accepts `Submit` calls (channel buffers up to `Capacity`) and then silently never executes anything. Consider returning an error if `s.ready.Load()` is true.

### L9. `inmem.signalLocked` thundering herd
`internal/inmem/inmem.go:156-159`

Closing the shared `wakeup` channel wakes every parked Claimer on every state change. With 64 sender workers and 1000 Acks/sec, that's 64k wakeups/sec where 1000 would suffice. Documented intentional, listed for completeness.

### L10. No tests for `internal/ingress`, `internal/admin`, `internal/dispatcher`, or `internal/registry` as standalone packages
The integration tests in `internal/server/server_test.go` exercise these transitively, but the per-package failure modes (e.g. ingress request size, admin route registration) aren't covered directly. Notable because Bugbot itself only sees diffs — when you change ingress, Bugbot won't have a unit-test surface to flag regressions.

---

## Summary table

| # | Severity | Area | One-line fix |
|---|----------|------|--------------|
| H1 | HIGH | `ingress/http.go` | Wrap body in `http.MaxBytesReader` before decode |
| H2 | HIGH | `engine/engine.go` | Don't `close(w.in)`; drain via select-default |
| M1 | MEDIUM | `registry/registry.go` | Implement Add/Remove or remove `SubscribeChanges` until then |
| M2 | MEDIUM | `callback/callback.go` | `io.Copy(io.Discard, resp.Body)` before close |
| M3 | MEDIUM | `pool/pool.go` + `server/server.go` | Hard-fail bring-up or document loudly |
| M4 | MEDIUM | `inmem/inmem.go` | Background gc; or ordered seen-log structure |
| M5 | MEDIUM | `dispatcher/dispatcher.go` | Treat `engine.ErrShuttingDown` as terminal |
| M6 | MEDIUM | `inmem/inmem.go` | Migrate to `math/rand/v2` |
| M7 | MEDIUM | `ingress/http.go` | `decoder.DisallowUnknownFields()` |
| L1–L10 | LOW | various | nits and docs |

## What you'd want to do *next* with this analysis

If you want the real Bugbot to pick up where I left off when you start opening PRs:

1. Drop a `.cursor/BUGBOT.md` at the repo root with project-specific guidance — e.g. "this is a high-throughput SQL gateway; flag anything that mutates state without holding `b.mu`, and any HTTP handler without `MaxBytesReader`".
2. Open a PR per fix above (small, reviewable). Once you've installed the Cursor GitHub App and toggled `go-adb-switcher` on at [`cursor.com/dashboard/bugbot`](https://cursor.com/dashboard/bugbot), each PR will get an automatic review.
