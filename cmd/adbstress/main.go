// Command adbstress is a load generator for adbswitcher.
//
// It reads a YAML config of SQL templates, dispatches them to the switcher's
// ingress at a configurable concurrency, runs an HTTP server to receive
// result callbacks, and prints throughput / latency stats periodically.
//
// Usage:
//
//	adbstress --config /etc/stress.yaml
//
// See configs/stress.yaml for an annotated example.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	mrand "math/rand"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/time/rate"
	"gopkg.in/yaml.v3"
)

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

// duration accepts either a Go duration string ("250ms", "2m") or a bare
// number (interpreted as seconds, so users can write "0" to mean disabled).
type duration time.Duration

func (d duration) Std() time.Duration { return time.Duration(d) }

func (d *duration) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode {
		return fmt.Errorf("duration: want scalar, got kind %d", node.Kind)
	}
	if v, err := time.ParseDuration(node.Value); err == nil {
		*d = duration(v)
		return nil
	}
	var seconds float64
	if _, err := fmt.Sscanf(node.Value, "%f", &seconds); err == nil {
		*d = duration(time.Duration(seconds * float64(time.Second)))
		return nil
	}
	return fmt.Errorf("duration: cannot parse %q (want \"5s\", \"100ms\", or a bare number of seconds)", node.Value)
}

type config struct {
	Switcher  switcherConfig `yaml:"switcher"`
	Stress    stressConfig   `yaml:"stress"`
	Templates []templateSpec `yaml:"templates"`
	Report    reportConfig   `yaml:"report"`
}

type switcherConfig struct {
	IngressURL          string   `yaml:"ingress_url"`
	CallbackBindAddr    string   `yaml:"callback_bind_addr"`
	CallbackExternalURL string   `yaml:"callback_external_url"`
	HTTPTimeout         duration `yaml:"http_timeout"`
}

type stressConfig struct {
	Concurrency    int      `yaml:"concurrency"`
	Total          int64    `yaml:"total"`
	Duration       duration `yaml:"duration"`
	RatePerSec     int      `yaml:"rate_per_sec"`
	Warmup         duration `yaml:"warmup"`
	ShutdownGrace  duration `yaml:"shutdown_grace"`
	LatencySamples int      `yaml:"latency_samples"`
}

type templateSpec struct {
	Name         string `yaml:"name"`
	SQL          string `yaml:"sql"`
	Args         []any  `yaml:"args"`
	Priority     int    `yaml:"priority"`
	DatabaseHint string `yaml:"database_hint"`
	Weight       int    `yaml:"weight"`
	ClientID     string `yaml:"client_id,omitempty"`
}

type reportConfig struct {
	Interval duration `yaml:"interval"`
}

func (c *config) applyDefaults() {
	if c.Switcher.HTTPTimeout == 0 {
		c.Switcher.HTTPTimeout = duration(5 * time.Second)
	}
	if c.Switcher.CallbackBindAddr == "" {
		c.Switcher.CallbackBindAddr = "0.0.0.0:9000"
	}
	if c.Stress.Concurrency <= 0 {
		c.Stress.Concurrency = 1
	}
	if c.Stress.LatencySamples <= 0 {
		c.Stress.LatencySamples = 10000
	}
	if c.Stress.ShutdownGrace == 0 {
		c.Stress.ShutdownGrace = duration(30 * time.Second)
	}
	if c.Report.Interval == 0 {
		c.Report.Interval = duration(5 * time.Second)
	}
}

func (c *config) validate() error {
	if c.Switcher.IngressURL == "" {
		return errors.New("switcher.ingress_url required")
	}
	if c.Switcher.CallbackExternalURL == "" {
		return errors.New("switcher.callback_external_url required (must be reachable from the switcher)")
	}
	if len(c.Templates) == 0 {
		return errors.New("at least one template required")
	}
	for i, tmpl := range c.Templates {
		if tmpl.SQL == "" {
			return fmt.Errorf("templates[%d].sql required", i)
		}
		if tmpl.Priority < 1 || tmpl.Priority > 10 {
			return fmt.Errorf("templates[%d].priority must be in [1,10]", i)
		}
		if tmpl.DatabaseHint == "" {
			return fmt.Errorf("templates[%d].database_hint required", i)
		}
		if tmpl.Weight < 0 {
			return fmt.Errorf("templates[%d].weight must be >= 0", i)
		}
	}
	if c.Stress.Total <= 0 && c.Stress.Duration <= 0 {
		return errors.New("stress.total or stress.duration must be set (otherwise the run never ends)")
	}
	return nil
}

// ---------------------------------------------------------------------------
// Runtime
// ---------------------------------------------------------------------------

type runner struct {
	cfg  *config
	log  *slog.Logger
	http *http.Client

	// Submission counters.
	submitted  atomic.Int64
	accepted   atomic.Int64
	rejected   atomic.Int64
	errored    atomic.Int64
	postNoUID  atomic.Int64

	// Callback counters (keyed off response status).
	received   atomic.Int64
	statusOK   atomic.Int64
	statusFail atomic.Int64
	cbOrphan   atomic.Int64 // callback for unknown query_uid

	// query_uid -> submit time
	pending     sync.Map
	pendingSize atomic.Int64

	// Weighted template picker.
	weightTotal int
	cumWeights  []int

	// Latency ring buffer (callback latency: submit -> callback received).
	latMu     sync.Mutex
	latBuf    []time.Duration
	latIdx    int
	latFilled bool

	startTime time.Time
}

func newRunner(cfg *config, log *slog.Logger) *runner {
	r := &runner{
		cfg: cfg,
		log: log,
		http: &http.Client{
			Timeout: cfg.Switcher.HTTPTimeout.Std(),
			Transport: &http.Transport{
				MaxIdleConns:        cfg.Stress.Concurrency * 2,
				MaxIdleConnsPerHost: cfg.Stress.Concurrency,
				IdleConnTimeout:     90 * time.Second,
			},
		},
		latBuf: make([]time.Duration, cfg.Stress.LatencySamples),
	}
	for _, t := range cfg.Templates {
		w := t.Weight
		if w == 0 {
			w = 1
		}
		r.weightTotal += w
		r.cumWeights = append(r.cumWeights, r.weightTotal)
	}
	return r
}

func (r *runner) pickTemplate(rng *mrand.Rand) *templateSpec {
	n := rng.Intn(r.weightTotal)
	for i, c := range r.cumWeights {
		if n < c {
			return &r.cfg.Templates[i]
		}
	}
	return &r.cfg.Templates[len(r.cfg.Templates)-1]
}

// ---------------------------------------------------------------------------
// Callback receiver
// ---------------------------------------------------------------------------

// callbackEnvelope mirrors the subset of task.Result the stress client cares
// about. Decoding into a local type (rather than importing internal/task)
// keeps the binary independent of switcher internals.
type callbackEnvelope struct {
	QueryUID string `json:"query_uid"`
	Status   string `json:"status"`
}

func (r *runner) handleCallback(w http.ResponseWriter, req *http.Request) {
	defer req.Body.Close()
	body, err := io.ReadAll(io.LimitReader(req.Body, 1<<20))
	if err != nil {
		http.Error(w, "read body: "+err.Error(), http.StatusBadRequest)
		return
	}
	var env callbackEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		http.Error(w, "bad json: "+err.Error(), http.StatusBadRequest)
		return
	}
	if env.QueryUID == "" {
		r.postNoUID.Add(1)
		w.WriteHeader(http.StatusOK)
		return
	}

	v, ok := r.pending.LoadAndDelete(env.QueryUID)
	if !ok {
		r.cbOrphan.Add(1)
		w.WriteHeader(http.StatusOK)
		return
	}
	r.pendingSize.Add(-1)
	r.received.Add(1)
	if env.Status == "ok" {
		r.statusOK.Add(1)
	} else {
		r.statusFail.Add(1)
	}
	r.recordLatency(time.Since(v.(time.Time)))
	w.WriteHeader(http.StatusOK)
}

func (r *runner) recordLatency(d time.Duration) {
	r.latMu.Lock()
	r.latBuf[r.latIdx] = d
	r.latIdx++
	if r.latIdx >= len(r.latBuf) {
		r.latIdx = 0
		r.latFilled = true
	}
	r.latMu.Unlock()
}

func (r *runner) latencyPercentiles() (p50, p95, p99 time.Duration) {
	r.latMu.Lock()
	n := len(r.latBuf)
	if !r.latFilled {
		n = r.latIdx
	}
	if n == 0 {
		r.latMu.Unlock()
		return 0, 0, 0
	}
	sample := make([]time.Duration, n)
	copy(sample, r.latBuf[:n])
	r.latMu.Unlock()

	sort.Slice(sample, func(i, j int) bool { return sample[i] < sample[j] })
	pick := func(p float64) time.Duration {
		idx := int(float64(n-1) * p)
		return sample[idx]
	}
	return pick(0.50), pick(0.95), pick(0.99)
}

// ---------------------------------------------------------------------------
// Submitter
// ---------------------------------------------------------------------------

func (r *runner) submitOne(ctx context.Context, rng *mrand.Rand) {
	tmpl := r.pickTemplate(rng)
	uid := newQueryUID()

	envelope := map[string]any{
		"query_uid":     uid,
		"callback_url":  r.cfg.Switcher.CallbackExternalURL + "/cb",
		"sql":           tmpl.SQL,
		"args":          tmpl.Args,
		"priority":      tmpl.Priority,
		"database_hint": tmpl.DatabaseHint,
		"labels":        map[string]string{"template": tmpl.Name, "stress": "1"},
	}
	if tmpl.ClientID != "" {
		envelope["client_id"] = tmpl.ClientID
	}
	body, err := json.Marshal(envelope)
	if err != nil {
		r.errored.Add(1)
		return
	}

	r.pending.Store(uid, time.Now())
	r.pendingSize.Add(1)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		r.cfg.Switcher.IngressURL+"/v1/tasks", bytes.NewReader(body))
	if err != nil {
		r.pending.Delete(uid)
		r.pendingSize.Add(-1)
		r.errored.Add(1)
		return
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := r.http.Do(req)
	r.submitted.Add(1)
	if err != nil {
		r.pending.Delete(uid)
		r.pendingSize.Add(-1)
		r.errored.Add(1)
		return
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	if resp.StatusCode == http.StatusAccepted {
		r.accepted.Add(1)
		return
	}
	r.pending.Delete(uid)
	r.pendingSize.Add(-1)
	r.rejected.Add(1)
}

func (r *runner) runSubmitter(ctx context.Context, id int, lim *rate.Limiter) {
	// 0x9E3779B97F4A7C15 = golden-ratio mixer; cast through uint64 because
	// the literal overflows int64.
	rng := mrand.New(mrand.NewSource(time.Now().UnixNano() ^ int64(uint64(id)*0x9E3779B97F4A7C15)))
	target := r.cfg.Stress.Total
	for {
		if ctx.Err() != nil {
			return
		}
		if target > 0 && r.submitted.Load() >= target {
			return
		}
		if lim != nil {
			if err := lim.Wait(ctx); err != nil {
				return
			}
		}
		r.submitOne(ctx, rng)
	}
}

// ---------------------------------------------------------------------------
// Reporter
// ---------------------------------------------------------------------------

func (r *runner) report(prevSubmitted, prevReceived int64, prevAt time.Time) (int64, int64, time.Time) {
	now := time.Now()
	elapsed := now.Sub(prevAt).Seconds()
	if elapsed <= 0 {
		elapsed = 1
	}

	sub := r.submitted.Load()
	rec := r.received.Load()
	p50, p95, p99 := r.latencyPercentiles()

	fmt.Printf(
		"[%s elapsed=%s] submitted=%d (+%d %.0f/s)  acc=%d rej=%d err=%d  cb=%d (+%d %.0f/s) ok=%d fail=%d orphan=%d  pending=%d  p50=%s p95=%s p99=%s\n",
		now.Format("15:04:05"),
		now.Sub(r.startTime).Truncate(time.Second),
		sub, sub-prevSubmitted, float64(sub-prevSubmitted)/elapsed,
		r.accepted.Load(), r.rejected.Load(), r.errored.Load(),
		rec, rec-prevReceived, float64(rec-prevReceived)/elapsed,
		r.statusOK.Load(), r.statusFail.Load(), r.cbOrphan.Load(),
		r.pendingSize.Load(),
		fmtDur(p50), fmtDur(p95), fmtDur(p99),
	)
	return sub, rec, now
}

func (r *runner) finalReport() {
	total := time.Since(r.startTime)
	sub := r.submitted.Load()
	rec := r.received.Load()
	p50, p95, p99 := r.latencyPercentiles()
	fmt.Println("---")
	fmt.Printf("FINAL  duration=%s  submitted=%d  accepted=%d  rejected=%d  errored=%d\n",
		total.Truncate(time.Millisecond), sub, r.accepted.Load(), r.rejected.Load(), r.errored.Load())
	fmt.Printf("       callbacks=%d  ok=%d  fail=%d  orphan=%d  pending_at_exit=%d\n",
		rec, r.statusOK.Load(), r.statusFail.Load(), r.cbOrphan.Load(), r.pendingSize.Load())
	if total.Seconds() > 0 {
		fmt.Printf("       throughput_submit=%.0f/s  throughput_callback=%.0f/s\n",
			float64(sub)/total.Seconds(), float64(rec)/total.Seconds())
	}
	fmt.Printf("       latency p50=%s p95=%s p99=%s\n", fmtDur(p50), fmtDur(p95), fmtDur(p99))
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

func main() {
	configPath := flag.String("config", "/etc/stress.yaml", "path to YAML config")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg, err := loadConfig(*configPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "config error:", err)
		os.Exit(2)
	}

	rootCtx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	r := newRunner(cfg, logger)

	// Bring up the callback receiver first, then start submitting.
	mux := http.NewServeMux()
	mux.HandleFunc("POST /cb", r.handleCallback)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	})

	ln, err := net.Listen("tcp", cfg.Switcher.CallbackBindAddr)
	if err != nil {
		fmt.Fprintln(os.Stderr, "callback listen:", err)
		os.Exit(1)
	}
	cbSrv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if err := cbSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("callback server exited", "error", err.Error())
		}
	}()
	logger.Info("callback receiver bound",
		"addr", ln.Addr().String(),
		"external", cfg.Switcher.CallbackExternalURL)

	if cfg.Stress.Warmup > 0 {
		logger.Info("warmup", "duration", cfg.Stress.Warmup.Std())
		select {
		case <-time.After(cfg.Stress.Warmup.Std()):
		case <-rootCtx.Done():
			return
		}
	}

	var lim *rate.Limiter
	if cfg.Stress.RatePerSec > 0 {
		lim = rate.NewLimiter(rate.Limit(cfg.Stress.RatePerSec), cfg.Stress.RatePerSec)
	}

	r.startTime = time.Now()

	submitCtx, submitCancel := context.WithCancel(rootCtx)
	defer submitCancel()
	if cfg.Stress.Duration > 0 {
		go func() {
			select {
			case <-time.After(cfg.Stress.Duration.Std()):
				logger.Info("duration reached; stopping submitters",
					"duration", cfg.Stress.Duration.Std())
				submitCancel()
			case <-submitCtx.Done():
			}
		}()
	}

	logger.Info("starting submitters",
		"concurrency", cfg.Stress.Concurrency,
		"total", cfg.Stress.Total,
		"duration", cfg.Stress.Duration.Std(),
		"rate_per_sec", cfg.Stress.RatePerSec,
		"templates", len(cfg.Templates),
		"ingress", cfg.Switcher.IngressURL)

	var wg sync.WaitGroup
	for i := 0; i < cfg.Stress.Concurrency; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			r.runSubmitter(submitCtx, id, lim)
		}(i)
	}

	// Periodic reporter.
	reporterDone := make(chan struct{})
	go func() {
		defer close(reporterDone)
		ticker := time.NewTicker(cfg.Report.Interval.Std())
		defer ticker.Stop()
		var prevSub, prevRec int64
		prevAt := r.startTime
		for {
			select {
			case <-rootCtx.Done():
				return
			case <-ticker.C:
				prevSub, prevRec, prevAt = r.report(prevSub, prevRec, prevAt)
			}
		}
	}()

	wg.Wait()
	logger.Info("submitters finished; waiting for outstanding callbacks",
		"pending", r.pendingSize.Load(),
		"grace", cfg.Stress.ShutdownGrace.Std())

	// Drain phase: wait for outstanding callbacks up to shutdown_grace.
	drainDeadline := time.Now().Add(cfg.Stress.ShutdownGrace.Std())
	drainTicker := time.NewTicker(100 * time.Millisecond)
	defer drainTicker.Stop()
DRAIN:
	for {
		if r.pendingSize.Load() == 0 {
			break
		}
		select {
		case <-rootCtx.Done():
			break DRAIN
		case <-drainTicker.C:
			if time.Now().After(drainDeadline) {
				logger.Warn("drain deadline reached", "still_pending", r.pendingSize.Load())
				break DRAIN
			}
		}
	}

	// Shut down the callback server cleanly.
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutCancel()
	_ = cbSrv.Shutdown(shutCtx)

	cancel()
	<-reporterDone

	r.finalReport()
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

func loadConfig(path string) (*config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %q: %w", path, err)
	}
	var c config
	if err := yaml.Unmarshal(raw, &c); err != nil {
		return nil, fmt.Errorf("parse %q: %w", path, err)
	}
	c.applyDefaults()
	if err := c.validate(); err != nil {
		return nil, err
	}
	return &c, nil
}

// newQueryUID returns a 128-bit hex id. Crypto-rand so concurrent submitters
// don't collide on a shared math/rand source.
func newQueryUID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// Fall back to time-based id; collision risk negligible vs. the
		// alternative of crashing a load run.
		return fmt.Sprintf("ts-%d-%d", time.Now().UnixNano(), os.Getpid())
	}
	return "stress-" + hex.EncodeToString(b[:])
}

func fmtDur(d time.Duration) string {
	if d == 0 {
		return "-"
	}
	switch {
	case d >= time.Second:
		return fmt.Sprintf("%.2fs", d.Seconds())
	case d >= time.Millisecond:
		return fmt.Sprintf("%.1fms", float64(d)/float64(time.Millisecond))
	default:
		return fmt.Sprintf("%dµs", d.Microseconds())
	}
}
