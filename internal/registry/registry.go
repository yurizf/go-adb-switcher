// Package registry holds the live set of databases the switcher knows about.
// It is the single point through which databases are added or removed at
// runtime, and the source of truth for the dispatcher's routing decisions.
package registry

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/yurizf/adb-switcher/internal/config"
	"github.com/yurizf/adb-switcher/internal/pool"
)

// Errors returned by Registry implementations.
var (
	ErrNotFound = errors.New("registry: database not found")
	ErrConflict = errors.New("registry: database name already registered with a different spec")
)

// ChangeEvent is emitted when the registry's membership changes. The
// dispatcher subscribes so it can update routing caches.
type ChangeEvent struct {
	Kind ChangeKind
	Name string
}

type ChangeKind int

const (
	ChangeAdded ChangeKind = iota + 1
	ChangeRemoved
)

// Registry is the contract for database membership management.
type Registry interface {
	Add(ctx context.Context, spec config.DatabaseSpec) error
	Remove(ctx context.Context, name string, drainTimeout time.Duration) error
	Get(name string) (*pool.DB, bool)
	List() []*pool.DB
	SubscribeChanges() <-chan ChangeEvent
	Close(ctx context.Context) error
}

// New returns a Registry backed by an in-memory map plus a per-DB pool.
func New() Registry {
	return &registry{
		dbs:         make(map[string]*pool.DB),
		subscribers: make([]chan ChangeEvent, 0),
	}
}

type registry struct {
	mu          sync.RWMutex
	dbs         map[string]*pool.DB
	subscribers []chan ChangeEvent
}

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

func (r *registry) Get(name string) (*pool.DB, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	db, ok := r.dbs[name]
	return db, ok
}

func (r *registry) List() []*pool.DB {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]*pool.DB, 0, len(r.dbs))
	for _, db := range r.dbs {
		out = append(out, db)
	}
	return out
}

func (r *registry) SubscribeChanges() <-chan ChangeEvent {
	ch := make(chan ChangeEvent, 16)
	r.mu.Lock()
	r.subscribers = append(r.subscribers, ch)
	r.mu.Unlock()
	return ch
}

func (r *registry) Close(ctx context.Context) error {
	_ = ctx
	return nil
}
