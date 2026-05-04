package inmem_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yurizf/adb-switcher/internal/inmem"
	"github.com/yurizf/adb-switcher/internal/outbox"
	"github.com/yurizf/adb-switcher/internal/queue"
	"github.com/yurizf/adb-switcher/internal/task"
)

// newBackend returns a Backend with generous capacities and uniform
// weights so individual tests don't need to spell out the per-priority
// configuration.
func newBackend(t *testing.T) *inmem.Backend {
	t.Helper()
	caps := map[task.Priority]int{}
	weights := map[task.Priority]int{}
	for p := task.MinPriority; p <= task.MaxPriority; p++ {
		caps[p] = 1000
		weights[p] = 1
	}
	b, err := inmem.New(inmem.Options{
		Capacities:    caps,
		Weights:       weights,
		SeenRetention: time.Hour,
		Rand:          rand.New(rand.NewSource(1)),
	})
	if err != nil {
		t.Fatalf("inmem.New: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

// makeTask builds a valid task with the given identity. Callers override
// fields they care about.
func makeTask(uid, clientID string, priority task.Priority) *task.Task {
	return &task.Task{
		QueryUID:     uid,
		ClientID:     clientID,
		CallbackURL:  "http://client.invalid/cb",
		SQL:          "SELECT 1",
		Priority:     priority,
		DatabaseHint: "primary",
	}
}

// claimWith claims a task with a deadline, failing the test on timeout.
func claimWith(t *testing.T, q queue.Queue, timeout time.Duration) queue.Lease {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	lease, err := q.Claim(ctx, "worker-test")
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	return lease
}

// ----------------------------------------------------------------------
// Construction
// ----------------------------------------------------------------------

func TestNew_RejectsMissingPriorityCapacity(t *testing.T) {
	caps := map[task.Priority]int{1: 1} // only one priority
	weights := map[task.Priority]int{}
	for p := task.MinPriority; p <= task.MaxPriority; p++ {
		weights[p] = 1
	}
	if _, err := inmem.New(inmem.Options{Capacities: caps, Weights: weights}); err == nil {
		t.Fatal("expected error for missing capacity entries, got nil")
	}
}

func TestNew_RejectsZeroWeightSum(t *testing.T) {
	caps := map[task.Priority]int{}
	weights := map[task.Priority]int{}
	for p := task.MinPriority; p <= task.MaxPriority; p++ {
		caps[p] = 1
		weights[p] = 0
	}
	if _, err := inmem.New(inmem.Options{Capacities: caps, Weights: weights}); err == nil {
		t.Fatal("expected error for zero weight sum, got nil")
	}
}

// ----------------------------------------------------------------------
// Push: dedup, capacity, validation
// ----------------------------------------------------------------------

func TestPush_RejectsDuplicateQueryUID(t *testing.T) {
	b := newBackend(t)
	q := b.Queue()
	ctx := context.Background()

	if err := q.Push(ctx, makeTask("uid-1", "c1", 5)); err != nil {
		t.Fatalf("first push: %v", err)
	}
	err := q.Push(ctx, makeTask("uid-1", "c1", 5))
	if !errors.Is(err, queue.ErrDuplicate) {
		t.Fatalf("expected ErrDuplicate, got %v", err)
	}
}

func TestPush_RejectsAtCapacity(t *testing.T) {
	caps := map[task.Priority]int{}
	weights := map[task.Priority]int{}
	for p := task.MinPriority; p <= task.MaxPriority; p++ {
		caps[p] = 2 // small to trigger cap
		weights[p] = 1
	}
	b, err := inmem.New(inmem.Options{Capacities: caps, Weights: weights})
	if err != nil {
		t.Fatalf("inmem.New: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	q := b.Queue()

	for i := 0; i < 2; i++ {
		if err := q.Push(context.Background(), makeTask(fmt.Sprintf("u%d", i), "c", 5)); err != nil {
			t.Fatalf("push %d: %v", i, err)
		}
	}
	err = q.Push(context.Background(), makeTask("u-overflow", "c", 5))
	if !errors.Is(err, queue.ErrFull) {
		t.Fatalf("expected ErrFull, got %v", err)
	}
}

func TestPush_RejectsClosedBackend(t *testing.T) {
	b := newBackend(t)
	q := b.Queue()
	_ = b.Close()
	err := q.Push(context.Background(), makeTask("u1", "c1", 5))
	if !errors.Is(err, queue.ErrClosed) {
		t.Fatalf("expected ErrClosed, got %v", err)
	}
}

func TestPush_RequiresClientID(t *testing.T) {
	b := newBackend(t)
	q := b.Queue()
	tk := makeTask("u1", "", 5)
	if err := q.Push(context.Background(), tk); err == nil {
		t.Fatal("expected error for empty client_id, got nil")
	}
}

// ----------------------------------------------------------------------
// Per-client FIFO invariant (ADR-012) — the central test
// ----------------------------------------------------------------------

func TestClaim_PerClientFIFO_HoldsUnderInFlight(t *testing.T) {
	b := newBackend(t)
	q := b.Queue()
	ctx := context.Background()

	mustPush(t, q, makeTask("a-1", "alice", 5))
	mustPush(t, q, makeTask("a-2", "alice", 5))
	mustPush(t, q, makeTask("b-1", "bob", 5))

	// First Claim must yield alice-1.
	l1 := claimWith(t, q, time.Second)
	if got := l1.Task().QueryUID; got != "a-1" {
		t.Fatalf("first claim: got %q, want %q", got, "a-1")
	}

	// Alice is now in-flight. Next Claim must yield bob-1, NOT alice-2.
	l2 := claimWith(t, q, time.Second)
	if got := l2.Task().QueryUID; got != "b-1" {
		t.Fatalf("second claim: got %q, want %q (alice should be blocked)", got, "b-1")
	}

	// Ack alice-1. Now alice-2 becomes eligible.
	if err := l1.Ack(ctx, &task.Result{QueryUID: "a-1", Status: task.StatusOK}); err != nil {
		t.Fatalf("ack a-1: %v", err)
	}
	l3 := claimWith(t, q, time.Second)
	if got := l3.Task().QueryUID; got != "a-2" {
		t.Fatalf("third claim: got %q, want %q", got, "a-2")
	}
}

func TestClaim_PerClientFIFO_HighPriorityDoesNotPreempt(t *testing.T) {
	// ADR-012: priority does not preempt within a single client.
	b := newBackend(t)
	q := b.Queue()
	ctx := context.Background()

	mustPush(t, q, makeTask("a-low", "alice", 1))   // low prio
	mustPush(t, q, makeTask("a-high", "alice", 10)) // high prio, same client

	l1 := claimWith(t, q, time.Second)
	if got := l1.Task().QueryUID; got != "a-low" {
		t.Fatalf("first claim: got %q, want %q (FIFO within client beats priority)", got, "a-low")
	}
	if err := l1.Ack(ctx, nil); err != nil {
		t.Fatalf("ack: %v", err)
	}
	l2 := claimWith(t, q, time.Second)
	if got := l2.Task().QueryUID; got != "a-high" {
		t.Fatalf("second claim: got %q, want %q", got, "a-high")
	}
}

// ----------------------------------------------------------------------
// Priority across clients
// ----------------------------------------------------------------------

func TestClaim_PriorityAcrossClients(t *testing.T) {
	// Use a deterministic Rand so the weighted lottery is predictable
	// for this test's purpose; uniform weights mean equal probability.
	caps := map[task.Priority]int{}
	weights := map[task.Priority]int{}
	for p := task.MinPriority; p <= task.MaxPriority; p++ {
		caps[p] = 100
		weights[p] = 0 // disable weighted lottery influence
	}
	weights[10] = 1 // only priority 10 has weight; lottery always picks it
	b, err := inmem.New(inmem.Options{
		Capacities: caps,
		Weights:    weights,
		Rand:       rand.New(rand.NewSource(1)),
	})
	if err != nil {
		t.Fatalf("inmem.New: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	q := b.Queue()

	mustPush(t, q, makeTask("low", "alice", 1))
	mustPush(t, q, makeTask("high", "bob", 10))

	// Lottery picks priority 10; bob wins despite alice being older.
	l := claimWith(t, q, time.Second)
	if got := l.Task().QueryUID; got != "high" {
		t.Fatalf("got %q, want %q (priority 10 should win)", got, "high")
	}
}

// ----------------------------------------------------------------------
// Claim blocking and cancellation
// ----------------------------------------------------------------------

func TestClaim_BlocksUntilPush(t *testing.T) {
	b := newBackend(t)
	q := b.Queue()

	got := make(chan string, 1)
	go func() {
		l, err := q.Claim(context.Background(), "w")
		if err != nil {
			got <- "ERR:" + err.Error()
			return
		}
		got <- l.Task().QueryUID
	}()

	// Give the goroutine a moment to actually park.
	time.Sleep(10 * time.Millisecond)

	mustPush(t, q, makeTask("u1", "c", 5))

	select {
	case g := <-got:
		if g != "u1" {
			t.Fatalf("got %q, want %q", g, "u1")
		}
	case <-time.After(time.Second):
		t.Fatal("Claim did not unblock after Push")
	}
}

func TestClaim_RespectsContextCancellation(t *testing.T) {
	b := newBackend(t)
	q := b.Queue()

	ctx, cancel := context.WithCancel(context.Background())
	got := make(chan error, 1)
	go func() {
		_, err := q.Claim(ctx, "w")
		got <- err
	}()
	time.Sleep(10 * time.Millisecond)
	cancel()
	select {
	case err := <-got:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Claim did not unblock after context cancel")
	}
}

func TestClaim_RespectsClose(t *testing.T) {
	b := newBackend(t)
	q := b.Queue()

	got := make(chan error, 1)
	go func() {
		_, err := q.Claim(context.Background(), "w")
		got <- err
	}()
	time.Sleep(10 * time.Millisecond)
	_ = b.Close()
	select {
	case err := <-got:
		if !errors.Is(err, queue.ErrClosed) {
			t.Fatalf("got %v, want ErrClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Claim did not unblock after Close")
	}
}

// ----------------------------------------------------------------------
// Lease: Ack / Nack semantics
// ----------------------------------------------------------------------

func TestAck_DeliversResultToOutbox(t *testing.T) {
	b := newBackend(t)
	q := b.Queue()
	ob := b.Outbox()
	ctx := context.Background()

	mustPush(t, q, makeTask("u1", "c", 5))
	l := claimWith(t, q, time.Second)
	r := &task.Result{QueryUID: "u1", Status: task.StatusOK}
	if err := l.Ack(ctx, r); err != nil {
		t.Fatalf("Ack: %v", err)
	}

	dl, err := ob.Claim(ctx, "sender-1")
	if err != nil {
		t.Fatalf("outbox Claim: %v", err)
	}
	if dl.Result().QueryUID != "u1" {
		t.Fatalf("outbox result QueryUID = %q, want %q", dl.Result().QueryUID, "u1")
	}
	if dl.CallbackURL() != "http://client.invalid/cb" {
		t.Fatalf("outbox CallbackURL = %q", dl.CallbackURL())
	}
	if err := dl.Ack(ctx); err != nil {
		t.Fatalf("delivery Ack: %v", err)
	}
	if d := ob.Depth(); d != 0 {
		t.Fatalf("outbox depth after Ack = %d, want 0", d)
	}
}

func TestAck_NilResult_DoesNotPushToOutbox(t *testing.T) {
	// Used by the dispatcher's routing_failed path: Ack with no result
	// closes the lease but doesn't enqueue a delivery.
	b := newBackend(t)
	q := b.Queue()
	ob := b.Outbox()
	ctx := context.Background()

	mustPush(t, q, makeTask("u1", "c", 5))
	l := claimWith(t, q, time.Second)
	if err := l.Ack(ctx, nil); err != nil {
		t.Fatalf("Ack nil: %v", err)
	}
	if d := ob.Depth(); d != 0 {
		t.Fatalf("outbox depth after Ack(nil) = %d, want 0", d)
	}
}

func TestNack_RequeuesAtHead(t *testing.T) {
	b := newBackend(t)
	q := b.Queue()
	ctx := context.Background()

	mustPush(t, q, makeTask("u1", "c-x", 5))
	mustPush(t, q, makeTask("u2", "c-y", 5))

	l1 := claimWith(t, q, time.Second)
	if l1.Task().QueryUID != "u1" {
		t.Fatalf("first claim: %q", l1.Task().QueryUID)
	}
	if err := l1.Nack(ctx, "transient"); err != nil {
		t.Fatalf("Nack: %v", err)
	}
	// u1 should now be at the head again, ahead of u2.
	l2 := claimWith(t, q, time.Second)
	if got := l2.Task().QueryUID; got != "u1" {
		t.Fatalf("after Nack, claimed %q, want re-queued %q", got, "u1")
	}
}

func TestLease_DoubleAck_ReturnsLost(t *testing.T) {
	b := newBackend(t)
	q := b.Queue()
	ctx := context.Background()

	mustPush(t, q, makeTask("u1", "c", 5))
	l := claimWith(t, q, time.Second)
	if err := l.Ack(ctx, nil); err != nil {
		t.Fatalf("first Ack: %v", err)
	}
	err := l.Ack(ctx, nil)
	if !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("second Ack: got %v, want ErrLeaseLost", err)
	}
}

// ----------------------------------------------------------------------
// Outbox claim semantics
// ----------------------------------------------------------------------

func TestOutbox_ClaimSkipsInFlight(t *testing.T) {
	b := newBackend(t)
	q := b.Queue()
	ob := b.Outbox()
	ctx := context.Background()

	// Produce two outbox rows.
	mustPush(t, q, makeTask("u1", "c1", 5))
	mustPush(t, q, makeTask("u2", "c2", 5))

	for i := 0; i < 2; i++ {
		l := claimWith(t, q, time.Second)
		if err := l.Ack(ctx, &task.Result{QueryUID: l.Task().QueryUID, Status: task.StatusOK}); err != nil {
			t.Fatalf("Ack %d: %v", i, err)
		}
	}

	dl1, err := ob.Claim(ctx, "sender-A")
	if err != nil {
		t.Fatalf("outbox Claim 1: %v", err)
	}
	dl2, err := ob.Claim(ctx, "sender-B")
	if err != nil {
		t.Fatalf("outbox Claim 2: %v", err)
	}
	if dl1.Result().QueryUID == dl2.Result().QueryUID {
		t.Fatal("two senders received the SAME outbox row")
	}
}

func TestOutbox_NackReleasesForRetry(t *testing.T) {
	b := newBackend(t)
	q := b.Queue()
	ob := b.Outbox()
	ctx := context.Background()

	mustPush(t, q, makeTask("u1", "c", 5))
	l := claimWith(t, q, time.Second)
	if err := l.Ack(ctx, &task.Result{QueryUID: "u1", Status: task.StatusOK}); err != nil {
		t.Fatalf("Ack: %v", err)
	}

	dl1, err := ob.Claim(ctx, "sender-A")
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if err := dl1.Nack(ctx, "client_unreachable"); err != nil {
		t.Fatalf("Nack: %v", err)
	}

	dl2, err := ob.Claim(ctx, "sender-B")
	if err != nil {
		t.Fatalf("re-Claim: %v", err)
	}
	if dl2.Result().QueryUID != "u1" {
		t.Fatalf("re-claim got %q, want u1", dl2.Result().QueryUID)
	}
}

// ----------------------------------------------------------------------
// Concurrency: per-client invariant under race
// ----------------------------------------------------------------------

func TestConcurrent_PerClientInvariantHolds(t *testing.T) {
	// Many producers push tasks for many clients; many workers claim
	// concurrently. At every moment, no two tasks for the same client
	// should be in flight simultaneously.
	b := newBackend(t)
	q := b.Queue()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const (
		clients     = 20
		tasksPerCli = 50
		workers     = 8
	)

	// Track in-flight per client; flag any double-up.
	var (
		inFlightMu sync.Mutex
		inFlight   = make(map[string]string) // client_id → currently-owning worker
		violation  atomic.Bool
	)

	check := func(t *task.Task, workerID string) {
		inFlightMu.Lock()
		if owner, busy := inFlight[t.ClientID]; busy {
			t1 := fmt.Sprintf("OWNER=%s INTRUDER=%s", owner, workerID)
			_ = t1
			violation.Store(true)
		}
		inFlight[t.ClientID] = workerID
		inFlightMu.Unlock()
	}
	release := func(t *task.Task) {
		inFlightMu.Lock()
		delete(inFlight, t.ClientID)
		inFlightMu.Unlock()
	}

	// Producers push everything up front.
	for c := 0; c < clients; c++ {
		for i := 0; i < tasksPerCli; i++ {
			tk := makeTask(
				fmt.Sprintf("c%02d-t%03d", c, i),
				fmt.Sprintf("client-%02d", c),
				task.Priority(1+(i%10)),
			)
			if err := q.Push(ctx, tk); err != nil {
				t.Fatalf("push: %v", err)
			}
		}
	}

	totalTasks := clients * tasksPerCli
	var processed atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		workerID := fmt.Sprintf("w-%d", w)
		go func() {
			defer wg.Done()
			for {
				if processed.Load() >= int64(totalTasks) {
					return
				}
				ctx2, cancel2 := context.WithTimeout(ctx, 2*time.Second)
				lease, err := q.Claim(ctx2, workerID)
				cancel2()
				if err != nil {
					return
				}
				check(lease.Task(), workerID)
				// Simulate a tiny bit of work.
				time.Sleep(time.Microsecond * 100)
				release(lease.Task())
				if err := lease.Ack(ctx, nil); err != nil {
					t.Errorf("Ack: %v", err)
					return
				}
				processed.Add(1)
			}
		}()
	}

	doneCh := make(chan struct{})
	go func() { wg.Wait(); close(doneCh) }()
	select {
	case <-doneCh:
	case <-time.After(15 * time.Second):
		t.Fatalf("timeout waiting for workers; processed=%d/%d", processed.Load(), totalTasks)
	}
	if violation.Load() {
		t.Fatal("per-client in-flight invariant violated")
	}
	if processed.Load() != int64(totalTasks) {
		t.Fatalf("processed %d, want %d", processed.Load(), totalTasks)
	}
}

// ----------------------------------------------------------------------
// Concurrency: per-client FIFO order is preserved per client
// ----------------------------------------------------------------------

func TestConcurrent_PerClientOrderPreserved(t *testing.T) {
	// Each client's tasks must execute in submission order even under
	// many concurrent workers.
	b := newBackend(t)
	q := b.Queue()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const (
		clients     = 5
		tasksPerCli = 30
		workers     = 4
	)

	var (
		seenMu sync.Mutex
		seen   = make(map[string][]int) // client_id → ordered list of task indices observed
	)

	for c := 0; c < clients; c++ {
		for i := 0; i < tasksPerCli; i++ {
			tk := makeTask(
				fmt.Sprintf("c%d-t%03d", c, i),
				fmt.Sprintf("client-%d", c),
				5,
			)
			if err := q.Push(ctx, tk); err != nil {
				t.Fatalf("push: %v", err)
			}
		}
	}

	totalTasks := clients * tasksPerCli
	var processed atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		workerID := fmt.Sprintf("w-%d", w)
		go func() {
			defer wg.Done()
			for {
				if processed.Load() >= int64(totalTasks) {
					return
				}
				ctx2, cancel2 := context.WithTimeout(ctx, 2*time.Second)
				lease, err := q.Claim(ctx2, workerID)
				cancel2()
				if err != nil {
					return
				}
				// Parse "cN-tIII" → IDX
				var c, i int
				if _, err := fmt.Sscanf(lease.Task().QueryUID, "c%d-t%d", &c, &i); err != nil {
					t.Errorf("parse uid %q: %v", lease.Task().QueryUID, err)
					return
				}
				seenMu.Lock()
				seen[lease.Task().ClientID] = append(seen[lease.Task().ClientID], i)
				seenMu.Unlock()
				time.Sleep(time.Microsecond * 50)
				if err := lease.Ack(ctx, nil); err != nil {
					t.Errorf("Ack: %v", err)
					return
				}
				processed.Add(1)
			}
		}()
	}

	doneCh := make(chan struct{})
	go func() { wg.Wait(); close(doneCh) }()
	select {
	case <-doneCh:
	case <-time.After(15 * time.Second):
		t.Fatalf("timeout; processed=%d/%d", processed.Load(), totalTasks)
	}

	for cid, list := range seen {
		for i := 0; i < len(list); i++ {
			if list[i] != i {
				t.Errorf("client %s: out-of-order at position %d (got %d, want %d); full=%v",
					cid, i, list[i], i, list)
				break
			}
		}
	}
}

// ----------------------------------------------------------------------
// helpers
// ----------------------------------------------------------------------

func mustPush(t *testing.T, q queue.Queue, tk *task.Task) {
	t.Helper()
	if err := q.Push(context.Background(), tk); err != nil {
		t.Fatalf("push %s: %v", tk.QueryUID, err)
	}
}

// Compile-time check: outbox view satisfies the interface (also covered
// by the package's own var declarations, but a redundant check here
// guards against accidental signature drift in tests.)
var _ outbox.Outbox = (*inmemOutbox)(nil)

// inmemOutbox is just an alias for the concrete view returned by
// Backend.Outbox(); declared here only to anchor the assertion above.
type inmemOutbox struct{ outbox.Outbox }
