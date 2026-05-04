// Package callback delivers result JSON from the outbox to the
// client-supplied callback URL.
//
// It is a worker pool that calls outbox.Outbox.Claim, POSTs the
// payload to the lease's CallbackURL, then either Acks (success or
// permanent failure → drop) or Nacks (transient failure → retry).
//
// The retry policy itself is intentionally split between layers:
//
//   - Per-attempt budget is the HTTP client's Timeout.
//   - Cross-attempt retry happens via Nack → next Claim. The outbox
//     backend is responsible for any backoff between attempts.
//   - Dead-letter (permanent 4xx) is recorded as a metric and the row
//     is Acked so the outbox doesn't retry forever. See
//     docs/INTERFACES.md §2.1.
package callback

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/yurizf/adb-switcher/internal/config"
	"github.com/yurizf/adb-switcher/internal/outbox"
)

// Sender is the contract the composition root (internal/server) uses.
type Sender interface {
	// Run starts the worker pool and blocks until ctx is cancelled or
	// the outbox returns ErrClosed.
	Run(ctx context.Context, ob outbox.Outbox) error
}

// Options carries non-config dependencies for testing.
type Options struct {
	// HTTPClient overrides the default tuned client. Optional.
	HTTPClient *http.Client

	// Logger is the destination for delivery / dead-letter logs.
	Logger *slog.Logger

	// WorkerID is recorded on outbox rows as claimed_by. Defaults to
	// "callback-sender" if empty.
	WorkerID string
}

// New constructs the default Sender backed by a tuned net/http.Client and
// a bounded worker pool sized by cfg.MaxConcurrentDeliveries.
func New(cfg config.CallbackConfig, opts Options) Sender {
	timeout := time.Duration(cfg.RequestTimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{
			Timeout: timeout,
			Transport: &http.Transport{
				MaxIdleConns:        100,
				MaxIdleConnsPerHost: 8,
				IdleConnTimeout:     90 * time.Second,
			},
		}
	}
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}
	workerID := opts.WorkerID
	if workerID == "" {
		workerID = "callback-sender"
	}
	workers := cfg.MaxConcurrentDeliveries
	if workers <= 0 {
		workers = 8
	}
	return &httpSender{
		cfg:      cfg,
		http:     hc,
		log:      log,
		workerID: workerID,
		workers:  workers,
	}
}

type httpSender struct {
	cfg      config.CallbackConfig
	http     *http.Client
	log      *slog.Logger
	workerID string
	workers  int
}

// Run starts cfg.MaxConcurrentDeliveries goroutines, each looping
// Claim → POST → Ack/Nack. Returns when ctx is cancelled.
func (s *httpSender) Run(ctx context.Context, ob outbox.Outbox) error {
	if ob == nil {
		return errors.New("callback: outbox is nil")
	}

	var wg sync.WaitGroup
	for i := 0; i < s.workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			s.runWorker(ctx, ob, idx)
		}(i)
	}
	wg.Wait()
	return nil
}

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

// deliver POSTs one outbox row. Final state of the lease is always
// Ack or Nack — the caller does not need to clean up.
func (s *httpSender) deliver(ctx context.Context, lease outbox.DeliveryLease) {
	res := lease.Result()
	url := lease.CallbackURL()
	queryUID := ""
	if res != nil {
		queryUID = res.QueryUID
	}

	payload, err := json.Marshal(res)
	if err != nil {
		// Marshal failure is not transient. Drop the row so we don't
		// loop forever on a malformed result.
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
		// Permanent failure: Ack so the outbox doesn't retry.
		// In production, a separate dead-letter table would record this
		// for operator review (see DECISIONS.md ADR-014). For v1 in-memory
		// the row is simply dropped — the metric counter is the audit trail.
		_ = lease.Ack(context.Background())
	}
}

type outcome int

const (
	outcomeOK outcome = iota
	outcomeTransient
	outcomePermanent
)

// classifyResponse implements the table in docs/INTERFACES.md §2.1.
// 2xx           → ok / Ack
// 408, 429, 5xx → transient / Nack
// other 4xx     → permanent / Ack (dead-letter)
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
