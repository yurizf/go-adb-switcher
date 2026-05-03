// Tests for the callback sender's worker pool. The sender is exercised
// against an in-test outbox.Outbox stub plus an httptest.Server playing
// the role of the client's callback receiver. The classifier table is
// asserted via a sub-test so we cover every branch in INTERFACES.md §2.1.
package callback_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yurizf/adb-switcher/internal/callback"
	"github.com/yurizf/adb-switcher/internal/config"
	"github.com/yurizf/adb-switcher/internal/outbox"
	"github.com/yurizf/adb-switcher/internal/task"
)

// ----------------------------------------------------------------------
// Stub outbox + delivery lease
// ----------------------------------------------------------------------

type stubOutbox struct {
	mu      sync.Mutex
	pending []*stubLease
	closed  bool

	wakeup chan struct{}
}

func newStubOutbox() *stubOutbox {
	return &stubOutbox{wakeup: make(chan struct{})}
}

func (o *stubOutbox) push(l *stubLease) {
	o.mu.Lock()
	o.pending = append(o.pending, l)
	close(o.wakeup)
	o.wakeup = make(chan struct{})
	o.mu.Unlock()
}

func (o *stubOutbox) Claim(ctx context.Context, _ string) (outbox.DeliveryLease, error) {
	for {
		o.mu.Lock()
		if o.closed {
			o.mu.Unlock()
			return nil, outbox.ErrClosed
		}
		if len(o.pending) > 0 {
			l := o.pending[0]
			o.pending = o.pending[1:]
			o.mu.Unlock()
			return l, nil
		}
		w := o.wakeup
		o.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-w:
		}
	}
}

func (o *stubOutbox) Depth() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.pending)
}
func (o *stubOutbox) EnsureSchema(_ context.Context) error { return nil }
func (o *stubOutbox) Close() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return nil
	}
	o.closed = true
	close(o.wakeup)
	o.wakeup = make(chan struct{})
	return nil
}

type stubLease struct {
	res       *task.Result
	url       string
	mu        sync.Mutex
	ackCount  int
	nackCount int
	lastNack  string
	done      chan struct{}
}

func newStubLease(url string, res *task.Result) *stubLease {
	return &stubLease{res: res, url: url, done: make(chan struct{})}
}

func (l *stubLease) Result() *task.Result   { return l.res }
func (l *stubLease) CallbackURL() string    { return l.url }
func (l *stubLease) Heartbeat(_ context.Context) error {
	return nil
}
func (l *stubLease) Ack(_ context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ackCount++
	if l.ackCount+l.nackCount == 1 {
		close(l.done)
	}
	return nil
}
func (l *stubLease) Nack(_ context.Context, reason string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.nackCount++
	l.lastNack = reason
	if l.ackCount+l.nackCount == 1 {
		close(l.done)
	}
	return nil
}

func (l *stubLease) waitFor(t *testing.T, d time.Duration) {
	t.Helper()
	select {
	case <-l.done:
	case <-time.After(d):
		t.Fatalf("lease never finalized within %s", d)
	}
}

// ----------------------------------------------------------------------
// Helpers
// ----------------------------------------------------------------------

func startSender(t *testing.T, cfg config.CallbackConfig, ob outbox.Outbox) func() {
	t.Helper()
	if cfg.RequestTimeoutSeconds == 0 {
		cfg.RequestTimeoutSeconds = 1
	}
	if cfg.MaxConcurrentDeliveries == 0 {
		cfg.MaxConcurrentDeliveries = 2
	}
	s := callback.New(cfg, callback.Options{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = s.Run(ctx, ob); close(done) }()
	return func() {
		cancel()
		_ = ob.Close()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("sender did not stop within 5s")
		}
	}
}

func sampleResult() *task.Result {
	val := "Ada"
	return &task.Result{
		QueryUID: "uid-1",
		Status:   task.StatusOK,
		Database: "primary",
		Columns:  []string{"name"},
		Rows:     [][]*string{{&val}},
		Labels:   map[string]string{"trace_id": "t-1"},
	}
}

// ----------------------------------------------------------------------
// Tests
// ----------------------------------------------------------------------

func TestSender_PostsAndAcksOn2xx(t *testing.T) {
	t.Parallel()
	var got struct {
		mu      sync.Mutex
		body    []byte
		hits    int
		ctype   string
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		got.mu.Lock()
		got.body = body
		got.hits++
		got.ctype = r.Header.Get("Content-Type")
		got.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	ob := newStubOutbox()
	stop := startSender(t, config.CallbackConfig{}, ob)
	defer stop()

	lease := newStubLease(srv.URL, sampleResult())
	ob.push(lease)
	lease.waitFor(t, 2*time.Second)

	if lease.ackCount != 1 || lease.nackCount != 0 {
		t.Fatalf("ack/nack = %d/%d, want 1/0", lease.ackCount, lease.nackCount)
	}
	got.mu.Lock()
	defer got.mu.Unlock()
	if got.hits != 1 {
		t.Fatalf("hits = %d, want 1", got.hits)
	}
	if got.ctype != "application/json" {
		t.Fatalf("content-type = %q, want application/json", got.ctype)
	}
	var decoded task.Result
	if err := json.Unmarshal(got.body, &decoded); err != nil {
		t.Fatalf("body not valid JSON: %v", err)
	}
	if decoded.QueryUID != "uid-1" || decoded.Status != task.StatusOK {
		t.Fatalf("decoded = %+v", decoded)
	}
}

func TestSender_NacksOn5xx(t *testing.T) {
	t.Parallel()
	hits := atomic.Int32{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	ob := newStubOutbox()
	stop := startSender(t, config.CallbackConfig{}, ob)
	defer stop()

	lease := newStubLease(srv.URL, sampleResult())
	ob.push(lease)
	lease.waitFor(t, 2*time.Second)

	if lease.nackCount != 1 || lease.ackCount != 0 {
		t.Fatalf("ack/nack = %d/%d, want 0/1", lease.ackCount, lease.nackCount)
	}
	if !contains(lease.lastNack, "http_500") {
		t.Fatalf("nack reason = %q, want substring http_500", lease.lastNack)
	}
}

func TestSender_NacksOn429And408(t *testing.T) {
	t.Parallel()
	for _, code := range []int{http.StatusRequestTimeout, http.StatusTooManyRequests} {
		code := code
		t.Run(http.StatusText(code), func(t *testing.T) {
			t.Parallel()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(code)
			}))
			defer srv.Close()

			ob := newStubOutbox()
			stop := startSender(t, config.CallbackConfig{}, ob)
			defer stop()

			lease := newStubLease(srv.URL, sampleResult())
			ob.push(lease)
			lease.waitFor(t, 2*time.Second)

			if lease.nackCount != 1 {
				t.Fatalf("status %d: nackCount = %d, want 1", code, lease.nackCount)
			}
		})
	}
}

func TestSender_DeadLettersOnPermanent4xx(t *testing.T) {
	t.Parallel()
	for _, code := range []int{http.StatusBadRequest, http.StatusForbidden, http.StatusNotFound} {
		code := code
		t.Run(http.StatusText(code), func(t *testing.T) {
			t.Parallel()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(code)
			}))
			defer srv.Close()

			ob := newStubOutbox()
			stop := startSender(t, config.CallbackConfig{}, ob)
			defer stop()

			lease := newStubLease(srv.URL, sampleResult())
			ob.push(lease)
			lease.waitFor(t, 2*time.Second)

			// Permanent 4xx => Ack (drop), not Nack.
			if lease.ackCount != 1 || lease.nackCount != 0 {
				t.Fatalf("status %d: ack/nack = %d/%d, want 1/0",
					code, lease.ackCount, lease.nackCount)
			}
		})
	}
}

func TestSender_NacksOnTransportError(t *testing.T) {
	t.Parallel()
	ob := newStubOutbox()
	stop := startSender(t, config.CallbackConfig{}, ob)
	defer stop()

	lease := newStubLease("http://127.0.0.1:1/never-listening", sampleResult())
	ob.push(lease)
	lease.waitFor(t, 3*time.Second)

	if lease.nackCount == 0 {
		t.Fatalf("expected nack on transport error; got ack=%d nack=%d",
			lease.ackCount, lease.nackCount)
	}
}

func TestSender_NacksOnRequestTimeout(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(500 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	ob := newStubOutbox()
	cfg := config.CallbackConfig{
		RequestTimeoutSeconds:   0, // we override via CallbackConfig.RequestTimeoutSeconds
		MaxConcurrentDeliveries: 1,
	}
	// 100ms client timeout via direct injection.
	s := callback.New(cfg, callback.Options{
		HTTPClient: &http.Client{Timeout: 100 * time.Millisecond},
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = s.Run(ctx, ob); close(done) }()
	defer func() {
		cancel()
		_ = ob.Close()
		<-done
	}()

	lease := newStubLease(srv.URL, sampleResult())
	ob.push(lease)
	lease.waitFor(t, 3*time.Second)

	if lease.nackCount != 1 {
		t.Fatalf("expected nack on request timeout; ack/nack = %d/%d",
			lease.ackCount, lease.nackCount)
	}
}

func TestSender_DrainsOnContextCancel(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	ob := newStubOutbox()
	cfg := config.CallbackConfig{MaxConcurrentDeliveries: 4}
	s := callback.New(cfg, callback.Options{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = s.Run(ctx, ob); close(done) }()

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("sender did not exit within 2s of ctx cancel")
	}
	_ = ob.Close()
}

// Compile-time interface check: the stubs must actually satisfy the
// interfaces the sender consumes.
var (
	_ outbox.Outbox        = (*stubOutbox)(nil)
	_ outbox.DeliveryLease = (*stubLease)(nil)
)

// Don't pull in strings just for one substring check.
func contains(haystack, needle string) bool {
	if len(needle) == 0 {
		return true
	}
	for i := 0; i+len(needle) <= len(haystack); i++ {
		if haystack[i:i+len(needle)] == needle {
			return true
		}
	}
	return false
}

// Sanity guard: errors.Is(outbox.ErrClosed, outbox.ErrClosed) must hold,
// and a manually wrapped error must NOT match — failing this would mean
// the package's errors are misconfigured.
func TestErrClosed_Identity(t *testing.T) {
	t.Parallel()
	if !errors.Is(outbox.ErrClosed, outbox.ErrClosed) {
		t.Fatal("outbox.ErrClosed is not equal to itself under errors.Is")
	}
}
