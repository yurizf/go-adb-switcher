// Package server is the composition root: it constructs every component,
// wires their dependencies, and orchestrates startup and shutdown order.
//
// This is the only place where concrete types are bound to the
// Queue / Registry / Engine / Sender interfaces.
package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yurizf/adb-switcher/internal/admin"
	"github.com/yurizf/adb-switcher/internal/callback"
	"github.com/yurizf/adb-switcher/internal/config"
	"github.com/yurizf/adb-switcher/internal/dispatcher"
	"github.com/yurizf/adb-switcher/internal/engine"
	"github.com/yurizf/adb-switcher/internal/ingress"
	"github.com/yurizf/adb-switcher/internal/inmem"
	"github.com/yurizf/adb-switcher/internal/metrics"
	"github.com/yurizf/adb-switcher/internal/outbox"
	"github.com/yurizf/adb-switcher/internal/pool"
	"github.com/yurizf/adb-switcher/internal/queue"
	"github.com/yurizf/adb-switcher/internal/registry"
)

// Hooks lets tests substitute components that would otherwise require
// real I/O (database connections, signal handling). Production callers
// pass a zero-value Hooks{}.
type Hooks struct {
	// Logger overrides the default slog logger. Optional.
	Logger *slog.Logger

	// NewEngine overrides the default engine factory. Production code
	// should leave this nil, in which case a real engine.Worker is
	// built from the *pool.DB returned by pool.Open. Tests inject a
	// stub engine that doesn't need a live database.
	//
	// The returned Engine's Run will be invoked by the server in its
	// own goroutine and shut down on Run's context cancellation.
	NewEngine func(ctx context.Context, spec config.DatabaseSpec) (engine.Engine, error)
}

// Server is the running switcher. Construct with New, then Run.
type Server struct {
	cfg *config.Config
	log *slog.Logger

	backend  *inmem.Backend // owns shared queue + outbox state for v1 dev mode
	queue    queue.Queue
	outbox   outbox.Outbox
	registry registry.Registry
	dispatch *dispatcher.Dispatcher
	ingress  *ingress.Server
	admin    *admin.Server
	sender   callback.Sender

	newEngine func(ctx context.Context, spec config.DatabaseSpec) (engine.Engine, error)

	enginesMu sync.RWMutex
	engines   map[string]engine.Engine

	ready atomic.Bool
}

// New builds a Server from the loaded config. It does not open network
// listeners or database connections — that happens in Run.
func New(cfg *config.Config, hooks Hooks) (*Server, error) {
	metrics.Init()

	log := hooks.Logger
	if log == nil {
		log = slog.Default()
	}

	backend, err := inmem.New(inmem.Options{
		Capacities: cfg.Queue.MaxDepthPerPriority,
		Weights:    cfg.Queue.DispatcherWeights,
	})
	if err != nil {
		return nil, fmt.Errorf("server: build inmem backend: %w", err)
	}

	reg := registry.New()
	sender := callback.New(cfg.Callback, callback.Options{
		Logger:   log.With("component", "callback"),
		WorkerID: workerIDPrefix("send"),
	})

	s := &Server{
		cfg:       cfg,
		log:       log,
		backend:   backend,
		queue:     backend.Queue(),
		outbox:    backend.Outbox(),
		registry:  reg,
		sender:    sender,
		engines:   make(map[string]engine.Engine),
		newEngine: hooks.NewEngine,
	}
	if s.newEngine == nil {
		s.newEngine = s.defaultNewEngine
	}

	s.dispatch = dispatcher.New(workerIDPrefix("disp"), s.queue, engineLookup{s: s},
		log.With("component", "dispatcher"))
	s.ingress = ingress.New(cfg.Server.IngressAddr, s.queue)
	s.admin = admin.New(cfg.Server.AdminAddr, s.queue, reg, s.isReady)

	return s, nil
}

// Run starts every component in dependency order and blocks until
// parentCtx is cancelled. On shutdown it reverses the order with a
// bounded grace period (cfg.ShutdownGrace).
func (s *Server) Run(parentCtx context.Context) error {
	if err := s.queue.EnsureSchema(parentCtx); err != nil {
		return fmt.Errorf("server: queue EnsureSchema: %w", err)
	}
	if err := s.outbox.EnsureSchema(parentCtx); err != nil {
		return fmt.Errorf("server: outbox EnsureSchema: %w", err)
	}

	for _, spec := range s.cfg.Databases {
		if err := s.bringUpDatabase(parentCtx, spec); err != nil {
			s.log.Warn("server: database bring-up failed; continuing without it",
				"database", spec.Name, "error", err.Error())
		}
	}

	engineCtx, engineCancel := context.WithCancel(context.Background())
	defer engineCancel()
	dispatcherCtx, dispatcherCancel := context.WithCancel(context.Background())
	defer dispatcherCancel()
	senderCtx, senderCancel := context.WithCancel(context.Background())
	defer senderCancel()

	var workers sync.WaitGroup

	s.enginesMu.RLock()
	for name, eng := range s.engines {
		workers.Add(1)
		go func(name string, eng engine.Engine) {
			defer workers.Done()
			if err := eng.Run(engineCtx); err != nil {
				s.log.Error("server: engine exited with error",
					"database", name, "error", err.Error())
			}
		}(name, eng)
	}
	s.enginesMu.RUnlock()

	workers.Add(1)
	go func() {
		defer workers.Done()
		if err := s.dispatch.Run(dispatcherCtx); err != nil {
			s.log.Error("server: dispatcher exited with error", "error", err.Error())
		}
	}()

	workers.Add(1)
	go func() {
		defer workers.Done()
		if err := s.sender.Run(senderCtx, s.outbox); err != nil {
			s.log.Error("server: sender exited with error", "error", err.Error())
		}
	}()

	var httpWG sync.WaitGroup
	httpWG.Add(2)
	go func() {
		defer httpWG.Done()
		if err := s.ingress.Start(parentCtx); err != nil {
			s.log.Error("server: ingress exited with error", "error", err.Error())
		}
	}()
	go func() {
		defer httpWG.Done()
		if err := s.admin.Start(parentCtx); err != nil {
			s.log.Error("server: admin exited with error", "error", err.Error())
		}
	}()

	s.ready.Store(true)
	s.log.Info("server: ready",
		"ingress_addr", s.cfg.Server.IngressAddr,
		"admin_addr", s.cfg.Server.AdminAddr,
		"databases", len(s.engines))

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

	return nil
}

// drainOutbox blocks until either the outbox is empty or the shutdown
// deadline has been reached. It exists to give the sender pool a chance
// to deliver results that just landed during engine shutdown without
// inventing a separate "drain" signal across components.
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

// bringUpDatabase opens the pool, registers it, and constructs an engine
// for it. It is also called by the admin POST /admin/databases handler
// in a later milestone.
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

// defaultNewEngine constructs a real engine.Worker from a registered
// *pool.DB. Used when Hooks.NewEngine is nil.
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

// RegisterEngine attaches an Engine to the server under the given DB
// name. Tests use it to inject a stub engine that doesn't require a
// real database connection. Must be called before Run.
func (s *Server) RegisterEngine(name string, e engine.Engine) {
	s.enginesMu.Lock()
	s.engines[name] = e
	s.enginesMu.Unlock()
}

// IngressServer returns the ingress server. Tests use it to read the
// listener's bound address (Addr) before issuing requests.
func (s *Server) IngressServer() *ingress.Server { return s.ingress }

// AdminServer returns the admin server. Same use-case as IngressServer:
// tests need the bound listener address when configuring "127.0.0.1:0".
func (s *Server) AdminServer() *admin.Server { return s.admin }

// Backend returns the in-memory backend for tests that need to inspect
// or drive the queue/outbox directly.
func (s *Server) Backend() *inmem.Backend { return s.backend }

func (s *Server) isReady() bool { return s.ready.Load() }

// engineLookup adapts *Server to dispatcher.EngineLookup without
// exposing the entire server type.
type engineLookup struct{ s *Server }

func (l engineLookup) EngineFor(name string) (dispatcher.Engine, bool) {
	l.s.enginesMu.RLock()
	defer l.s.enginesMu.RUnlock()
	e, ok := l.s.engines[name]
	if !ok {
		return nil, false
	}
	return e, true
}

// workerIDPrefix composes a stable identity for the claimed_by field on
// queue/outbox rows. Format: "<hostname>-<pid>-<role>".
func workerIDPrefix(role string) string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), role)
}

// Compile-time interface checks. *pool.DB must satisfy engine.Executor
// for defaultNewEngine to compile.
var _ engine.Executor = (*pool.DB)(nil)
