// Package task defines the core domain types that flow through the switcher:
// the Task envelope (what a client submits) and the Result (what the switcher
// pushes back to the client's callback URL).
//
// These types are intentionally JSON-tagged: they are the canonical
// serialization for the ingress and callback HTTP surfaces. See
// docs/INTERFACES.md for the full wire contract.
package task

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
)

// Priority is a 1..10 integer; 10 is the highest.
type Priority uint8

const (
	MinPriority Priority = 1
	MaxPriority Priority = 10
)

// Valid reports whether p is in the allowed range.
func (p Priority) Valid() bool { return p >= MinPriority && p <= MaxPriority }

// Kind classifies a SQL statement coarsely. Used for routing and metrics.
type Kind string

const (
	KindRead  Kind = "read"
	KindWrite Kind = "write"
)

// Task is the unit of work a client submits to the switcher.
//
// Field-level rules and the exact JSON contract live in docs/INTERFACES.md.
// Anything documented there is authoritative; this struct must match.
type Task struct {
	QueryUID     string            `json:"query_uid"`
	CallbackURL  string            `json:"callback_url"`
	SQL          string            `json:"sql"`
	Args         []any             `json:"args,omitempty"`
	Priority     Priority          `json:"priority"`
	DatabaseHint string            `json:"database_hint"`
	DeadlineMS   int64             `json:"deadline_ms,omitempty"`
	Labels       map[string]string `json:"labels,omitempty"`

	// ClientID identifies the logical submitter for ordering purposes. The
	// queue enforces "at most one in-flight task per ClientID" and serves
	// same-ClientID tasks strictly in submission order, regardless of
	// priority (see docs/DECISIONS.md ADR-012).
	//
	// Optional on the wire: if omitted, ingress derives a default from
	// CallbackURL via DefaultClientID. Clients that need preemption within
	// their own stream should use multiple distinct ClientID values
	// (e.g. "billing:reads" and "billing:writes").
	ClientID string `json:"client_id,omitempty"`

	// ReceivedAt is the server-side receive timestamp. Set by ingress; not
	// part of the wire envelope.
	ReceivedAt time.Time `json:"-"`
}

// Status enumerates the terminal states a task can reach. Mirrors the
// `status` field documented in docs/INTERFACES.md §2.
type Status string

const (
	StatusOK             Status = "ok"
	StatusDBUnavailable  Status = "db_unavailable"
	StatusDBError        Status = "db_error"
	StatusTimeout        Status = "timeout"
	StatusRoutingFailed  Status = "routing_failed"
	StatusCancelled      Status = "cancelled"
)

// Result is the JSON body the switcher POSTs to a client's callback URL.
type Result struct {
	QueryUID     string            `json:"query_uid"`
	Status       Status            `json:"status"`
	Database     string            `json:"database,omitempty"`
	ElapsedMS    int64             `json:"elapsed_ms"`
	QueuedMS     int64             `json:"queued_ms"`
	Columns      []string          `json:"columns,omitempty"`
	Rows         [][]*string       `json:"rows,omitempty"`
	RowsAffected int64             `json:"rows_affected"`
	Error        *ResultError      `json:"error,omitempty"`
	Labels       map[string]string `json:"labels,omitempty"`
}

// ResultError carries DB / engine error details into the callback payload.
// A nil pointer means "no error".
type ResultError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Validate enforces the structural constraints documented in
// docs/INTERFACES.md §1.1. It does NOT verify that the database_hint exists
// in the registry — that check is the dispatcher's responsibility because
// the registry can change between submit and dispatch.
//
// Validate does not require ClientID to be set; ApplyDefaults populates a
// reasonable default before the task enters the queue.
func (t *Task) Validate() error {
	switch {
	case t == nil:
		return errors.New("task: nil envelope")
	case t.QueryUID == "":
		return errors.New("task: query_uid required")
	case len(t.QueryUID) > 128:
		return errors.New("task: query_uid exceeds 128 chars")
	case t.CallbackURL == "":
		return errors.New("task: callback_url required")
	case t.SQL == "":
		return errors.New("task: sql required")
	case len(t.SQL) > 64*1024:
		return fmt.Errorf("task: sql exceeds 64KiB (got %d)", len(t.SQL))
	case !t.Priority.Valid():
		return fmt.Errorf("task: priority %d out of range [1,10]", t.Priority)
	case t.DatabaseHint == "":
		return errors.New("task: database_hint required")
	case len(t.Labels) > 16:
		return fmt.Errorf("task: too many labels (got %d, max 16)", len(t.Labels))
	case len(t.ClientID) > 256:
		return fmt.Errorf("task: client_id exceeds 256 chars (got %d)", len(t.ClientID))
	}
	if u, err := url.Parse(t.CallbackURL); err != nil {
		return fmt.Errorf("task: callback_url invalid: %w", err)
	} else if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("task: callback_url scheme must be http or https (got %q)", u.Scheme)
	}
	return nil
}

// ApplyDefaults fills in fields that the wire envelope is allowed to omit.
// Ingress calls this after Validate succeeds and before pushing into the
// queue. It is idempotent.
//
// Currently:
//   - ClientID: if empty, derived from CallbackURL via DefaultClientID so
//     non-ordering-sensitive clients still get a stable per-receiver bucket.
func (t *Task) ApplyDefaults() {
	if t.ClientID == "" {
		t.ClientID = DefaultClientID(t.CallbackURL)
	}
}

// DefaultClientID computes the fallback client identity used when a client
// does not supply one. The resulting value is stable for a given
// callback_url so two submissions from the same receiver get the same
// ordering bucket.
//
// The format is "url:<scheme>://<host>[:port]" (no path, no query). If the
// URL is not parseable, the entire URL string is returned unchanged so the
// queue still has *something* to key off — Validate will already have
// rejected unparseable URLs in normal flow.
func DefaultClientID(callbackURL string) string {
	u, err := url.Parse(callbackURL)
	if err != nil || u.Host == "" {
		return "url:" + callbackURL
	}
	scheme := strings.ToLower(u.Scheme)
	return "url:" + scheme + "://" + strings.ToLower(u.Host)
}

// Deadline returns the absolute deadline derived from t.DeadlineMS, or the
// zero value if no deadline was set.
func (t *Task) Deadline() time.Time {
	if t.DeadlineMS <= 0 || t.ReceivedAt.IsZero() {
		return time.Time{}
	}
	return t.ReceivedAt.Add(time.Duration(t.DeadlineMS) * time.Millisecond)
}
