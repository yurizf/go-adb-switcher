// Package inmem is the default in-memory backend for the switcher's
// queue and outbox. It is the production backend for the --role=all
// developer mode and the only backend used by unit tests.
//
// State is held entirely in process memory and is lost on restart.
// Production deployments must use the PG backend (docs/QUEUE.md, ADR-013,
// ADR-014).
//
// A single Backend instance satisfies both queue.Queue (used by receivers
// and executors) and outbox.Outbox (used by senders). This collapses the
// "task DELETE + outbox INSERT must be atomic" requirement of the PG
// backend into "both happen under the same mutex" here.
package inmem

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yurizf/adb-switcher/internal/outbox"
	"github.com/yurizf/adb-switcher/internal/queue"
	"github.com/yurizf/adb-switcher/internal/task"
)

// Options configures a Backend.
type Options struct {
	// Capacities is the per-priority maximum depth of the task queue.
	// Push returns queue.ErrFull if a priority is at capacity. Required:
	// must contain an entry for every priority in [1,10].
	Capacities map[task.Priority]int

	// Weights is the relative service rate per priority used by the
	// weighted-lottery dispatcher. Required: must contain an entry for
	// every priority in [1,10]. The sum must be > 0.
	Weights map[task.Priority]int

	// SeenRetention bounds how long a query_uid is remembered for dedup
	// after the task is pushed. Defaults to 7 days. Use a small value
	// in tests to avoid memory growth across many cases.
	SeenRetention time.Duration

	// Now is the clock source. Defaults to time.Now. Override in tests.
	Now func() time.Time

	// Rand is the random source used by the weighted-lottery
	// dispatcher. Defaults to a freshly-seeded *rand.Rand. Override in
	// tests for determinism.
	Rand *rand.Rand
}

// Backend implements both queue.Queue and outbox.Outbox over shared
// in-memory state.
type Backend struct {
	capacities    [10]int
	weights       [10]int
	weightSum     int
	seenRetention time.Duration

	now  func() time.Time
	rand *rand.Rand

	mu sync.Mutex

	// wakeup is closed (and replaced) on every state change so that
	// blocked Claim/Push waiters re-check. This is the channel-close
	// fan-out broadcast pattern; see findEligibleLocked / Claim.
	wakeup chan struct{}

	closed bool

	// Task-side state.
	queues   [10]*list.List       // *taskEntry per priority
	inFlight map[string]*taskEntry // client_id → entry held by an executor
	seen     map[string]time.Time  // query_uid → when it was Pushed

	// Outbox-side state.
	outbox     *list.List              // *outboxEntry pending delivery
	outboxIF   map[int64]*outboxEntry  // entry.id → entry currently held by a sender
	outboxNext atomic.Int64

	// nextSeq is a monotonically-increasing counter assigned to every
	// pushed task. Used to enforce per-client absolute FIFO across
	// priorities (ADR-012): a candidate task is eligible only if no
	// older queued task exists for the same client_id.
	nextSeq int64
}

type taskEntry struct {
	seq         int64 // monotonic Push order; smaller = older
	task        *task.Task
	enqueuedAt  time.Time
	attempts    int
	leaseHolder string
}

type outboxEntry struct {
	id          int64
	result      *task.Result
	callbackURL string
	enqueuedAt  time.Time
	attempts    int
	leaseHolder string
}

// New constructs a Backend.
func New(opts Options) (*Backend, error) {
	b := &Backend{
		seenRetention: opts.SeenRetention,
		now:           opts.Now,
		rand:          opts.Rand,
		wakeup:        make(chan struct{}),
		inFlight:      make(map[string]*taskEntry),
		seen:          make(map[string]time.Time),
		outbox:        list.New(),
		outboxIF:      make(map[int64]*outboxEntry),
	}
	if b.now == nil {
		b.now = time.Now
	}
	if b.rand == nil {
		b.rand = rand.New(rand.NewSource(time.Now().UnixNano()))
	}
	if b.seenRetention == 0 {
		b.seenRetention = 7 * 24 * time.Hour
	}

	for p := task.MinPriority; p <= task.MaxPriority; p++ {
		idx := int(p) - 1
		c, ok := opts.Capacities[p]
		if !ok || c <= 0 {
			return nil, fmt.Errorf("inmem: capacity for priority %d must be > 0", p)
		}
		w, ok := opts.Weights[p]
		if !ok || w < 0 {
			return nil, fmt.Errorf("inmem: weight for priority %d must be >= 0", p)
		}
		b.capacities[idx] = c
		b.weights[idx] = w
		b.weightSum += w
		b.queues[idx] = list.New()
	}
	if b.weightSum == 0 {
		return nil, errors.New("inmem: dispatcher weights sum to zero")
	}
	return b, nil
}

// signalLocked wakes every blocked Claim caller. Caller must hold b.mu.
// We use the close-and-replace channel pattern so that any number of
// waiters get notified with one operation.
func (b *Backend) signalLocked() {
	close(b.wakeup)
	b.wakeup = make(chan struct{})
}

// gcSeenLocked drops dedup-log entries older than the retention window.
// O(N) in the size of the seen map; called under the mutex on every Push,
// which is fine for a dev/test backend.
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

// ----------------------------------------------------------------------
// queue.Queue implementation
// ----------------------------------------------------------------------

// Push enqueues a task. See queue.Queue for the contract.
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

// Claim blocks until an eligible task is available. Eligibility is
// defined by the per-client invariant from ADR-012: a task is eligible
// only if no task with the same client_id is currently held by another
// worker.
//
// The ctx.Err() check at the top of the loop is required for correctness:
// without it a caller that immediately Nacks every claimed lease would
// hot-loop here, never yielding to ctx cancellation.
func (b *Backend) Claim(ctx context.Context, workerID string) (queue.Lease, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			return nil, queue.ErrClosed
		}
		if entry := b.findEligibleLocked(); entry != nil {
			entry.leaseHolder = workerID
			entry.attempts++
			b.inFlight[entry.task.ClientID] = entry
			b.mu.Unlock()
			return &leaseImpl{b: b, entry: entry}, nil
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

// findEligibleLocked walks the per-priority queues looking for the first
// task whose client is not currently in-flight elsewhere. It first tries
// a weighted-lottery-picked priority, then falls back to descending
// priority order over the rest. Returns nil if no eligible task exists.
//
// Caller must hold b.mu.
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

// popEligibleFromPriorityLocked scans one priority's FIFO for the first
// eligible task. A task is eligible iff:
//
//  1. The task's client_id has no in-flight lease (per-client at-most-one
//     invariant from ADR-012).
//  2. No older queued task exists for the same client_id in any other
//     priority (per-client absolute FIFO from ADR-012 — priority does
//     not preempt within a single client's stream).
//
// On hit, removes the entry from the queue and returns it.
//
// Caller must hold b.mu.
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

// hasOlderQueuedForClientLocked reports whether any priority queue
// contains a task with the same client_id and a smaller (= older) seq
// than ref. Used to enforce per-client absolute FIFO across priorities.
//
// O(N) over total queued tasks. Adequate for the in-memory dev/test
// backend; the PG backend gets the same invariant via a SQL clause that
// the planner backs with the partial-index scan.
//
// Caller must hold b.mu.
func (b *Backend) hasOlderQueuedForClientLocked(clientID string, refSeq int64) bool {
	for _, q := range b.queues {
		for e := q.Front(); e != nil; e = e.Next() {
			entry := e.Value.(*taskEntry)
			if entry.task.ClientID == clientID && entry.seq < refSeq {
				return true
			}
		}
	}
	return false
}

// pickPriorityLocked returns a priority chosen by weighted lottery over
// b.weights. Caller must hold b.mu (because rand is not safe for
// concurrent use without external sync).
func (b *Backend) pickPriorityLocked() task.Priority {
	if b.weightSum <= 0 {
		return task.MaxPriority
	}
	r := b.rand.Intn(b.weightSum)
	for idx, w := range b.weights {
		if r < w {
			return task.Priority(idx + 1)
		}
		r -= w
	}
	return task.MaxPriority
}

// Depths returns the per-priority queued depth (does not include
// in-flight tasks). Cheap; called by /admin/queues.
func (b *Backend) Depths() map[task.Priority]int {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make(map[task.Priority]int, int(task.MaxPriority))
	for p := task.MinPriority; p <= task.MaxPriority; p++ {
		out[p] = b.queues[p-1].Len()
	}
	return out
}

// EnsureSchema is a no-op for the in-memory backend.
func (b *Backend) EnsureSchema(_ context.Context) error { return nil }

// Close marks the backend as closed. Pending Claim callers wake with
// ErrClosed; in-flight leases remain valid until their Ack/Nack lands.
func (b *Backend) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	b.signalLocked()
	b.mu.Unlock()
	return nil
}

// ----------------------------------------------------------------------
// outbox.Outbox implementation
// ----------------------------------------------------------------------

// ClaimDelivery blocks until a pending outbox row is available, ctx is
// cancelled, or the backend is closed.
//
// The ctx.Err() check at the top of the loop is required for correctness:
// senders Nack on transient delivery failure, which makes the same row
// eligible again immediately. Without the check, a sender whose target
// is permanently unreachable would never observe ctx cancellation.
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

// findEligibleOutboxLocked returns the first outbox entry not currently
// held by another sender. Caller must hold b.mu.
func (b *Backend) findEligibleOutboxLocked() *outboxEntry {
	for e := b.outbox.Front(); e != nil; e = e.Next() {
		entry := e.Value.(*outboxEntry)
		if _, taken := b.outboxIF[entry.id]; !taken {
			return entry
		}
	}
	return nil
}

// Depth returns the total number of outbox rows that have not yet been
// successfully delivered (pending + in-flight). This is the right value
// for graceful-shutdown drain (server.Run waits until Depth == 0 before
// cancelling senders) and for /admin dashboards that want to surface
// "how many results still owe a callback".
func (b *Backend) Depth() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.outbox.Len()
}

// outboxView wraps the Backend so that *Backend satisfies outbox.Outbox
// via its delegate methods. The wrapper exists because outbox.Outbox
// names its claim method Claim — same name as queue.Queue.Claim — and a
// single struct can't have two methods with the same name and different
// signatures. So we offer Backend.Outbox() that returns a typed adapter.
type outboxView struct{ b *Backend }

// Outbox returns an outbox.Outbox view over the same shared state.
func (b *Backend) Outbox() outbox.Outbox { return &outboxView{b: b} }

// Queue returns the queue.Queue view (same Backend, named accessor for
// symmetry with Outbox()).
func (b *Backend) Queue() queue.Queue { return b }

func (v *outboxView) Claim(ctx context.Context, workerID string) (outbox.DeliveryLease, error) {
	return v.b.ClaimDelivery(ctx, workerID)
}

func (v *outboxView) Depth() int { return v.b.Depth() }

func (v *outboxView) EnsureSchema(_ context.Context) error { return nil }

func (v *outboxView) Close() error { return v.b.Close() }

// ----------------------------------------------------------------------
// queue.Lease and outbox.DeliveryLease implementations
// ----------------------------------------------------------------------

type leaseImpl struct {
	b     *Backend
	entry *taskEntry

	mu   sync.Mutex
	done bool
}

func (l *leaseImpl) Task() *task.Task { return l.entry.task }

func (l *leaseImpl) Heartbeat(_ context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.done {
		return queue.ErrLeaseLost
	}
	return nil
}

// Ack drops the per-client in-flight marker and, if result is non-nil,
// appends it to the outbox. Both happen under the same mutex so the
// "executor finished + outbox row visible" transition is atomic, mirroring
// the PG backend's transaction.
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

// Nack drops the in-flight marker and re-queues the task at the head of
// its priority FIFO so it is the next eligible candidate. v1 in-memory
// does not implement backoff; the PG backend does (see QUEUE.md §4).
func (l *leaseImpl) Nack(ctx context.Context, _ string) error {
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
	idx := int(l.entry.task.Priority) - 1
	l.b.queues[idx].PushFront(l.entry)
	l.b.signalLocked()
	return nil
}

type deliveryLeaseImpl struct {
	b     *Backend
	entry *outboxEntry

	mu   sync.Mutex
	done bool
}

func (l *deliveryLeaseImpl) Result() *task.Result   { return l.entry.result }
func (l *deliveryLeaseImpl) CallbackURL() string    { return l.entry.callbackURL }

func (l *deliveryLeaseImpl) Heartbeat(_ context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.done {
		return outbox.ErrLeaseLost
	}
	return nil
}

// Ack removes the outbox row entirely (analogous to DELETE FROM
// adb_results in the PG backend).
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

// Nack releases the in-flight marker but leaves the row in the outbox
// so the next sender can pick it up. v1 in-memory does not implement
// backoff; the PG backend does (see QUEUE.md §10.3).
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

// Compile-time interface checks.
var (
	_ queue.Queue         = (*Backend)(nil)
	_ queue.Lease         = (*leaseImpl)(nil)
	_ outbox.Outbox       = (*outboxView)(nil)
	_ outbox.DeliveryLease = (*deliveryLeaseImpl)(nil)
)
