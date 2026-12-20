package trace

import (
	"context"
	"sync"
	"time"
)

// Source names the backend a Reader reads from.
type Source string

const (
	SourcePostgres Source = "postgres"
	SourceFile     Source = "file"
)

const (
	// DefaultReadLimit is the page size when a Filter leaves Limit unset.
	DefaultReadLimit = 50
	// MaxReadLimit caps the page size so one request cannot pull a whole store.
	MaxReadLimit = 500
	// storedTimePrecision is the precision Postgres keeps for started_at.
	// Both readers report times at it so their pages and cursors agree.
	storedTimePrecision = time.Microsecond
)

// Filter selects and pages trace rows. Every reader method returns rows
// newest-first.
type Filter struct {
	// KeyName keeps rows whose request used this client key name; empty keeps all.
	KeyName string
	// SessionID keeps rows of this session; empty keeps all.
	SessionID string
	// ErrorsOnly keeps failed rows. Each method documents what failed means.
	ErrorsOnly bool
	// Before is an exclusive started_at cursor; zero starts at the newest row.
	Before time.Time
	// Limit is the page size: DefaultReadLimit when <= 0, at most MaxReadLimit.
	Limit int
}

// Page is one newest-first page of rows. A page never splits rows that share
// a started_at, so it can hold more than Limit rows and the exclusive Before
// cursor never skips a row.
type Page[T any] struct {
	Items []T
	// NextBefore is the Before value for the next page, zero on the last page.
	NextBefore time.Time
}

// SessionSummary aggregates the requests of one session. Requests without a
// session id belong to no session and are left out.
type SessionSummary struct {
	SessionID string `json:"session_id"`
	// KeyNames and ClientApps are the distinct non-empty values, sorted.
	KeyNames       []string  `json:"key_names"`
	ClientApps     []string  `json:"client_apps"`
	FirstStartedAt time.Time `json:"first_started_at"`
	LastStartedAt  time.Time `json:"last_started_at"`
	RequestCount   int64     `json:"request_count"`
	ErrorCount     int64     `json:"error_count"`
	// ToolCallCount counts the tool calls the model made, not the results.
	ToolCallCount int64 `json:"tool_call_count"`
}

// ToolCallRow is one tool call joined to its result.
//
// Every call is a row, joined to the earliest result with the same
// (session_id, call_id). A result is a row of its own only when no call has
// its ids; later results for an already answered call (client retries) are
// not listed. Entries with an empty session or call id never match.
type ToolCallRow struct {
	SessionID string `json:"session_id"`
	CallID    string `json:"call_id"`
	// Name is the call's tool name, or the result's when the row has no call.
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
	Truncated bool   `json:"truncated"`
	// The call fields are empty and null when the row has no call; the
	// result fields likewise when it has no result.
	CallRequestID   string     `json:"call_request_id"`
	CallStartedAt   *time.Time `json:"call_started_at"`
	ResultRequestID string     `json:"result_request_id"`
	ResultStartedAt *time.Time `json:"result_started_at"`
	IsError         bool       `json:"is_error"`
	// Matched reports that the row has both a call and a result.
	Matched bool `json:"matched"`
}

// anchor is the time the row is ordered and paged by: the call's start, or
// the result's when the row has no call.
func (r ToolCallRow) anchor() time.Time {
	if r.CallStartedAt != nil {
		return *r.CallStartedAt
	}
	return *r.ResultStartedAt
}

// Reader reads stored trace events back. Every method pages newest-first by
// started_at and applies Filter.KeyName and Filter.SessionID to the request
// the row comes from.
type Reader interface {
	Source() Source
	// Sessions orders sessions by their last request. KeyName and SessionID
	// select the requests that are aggregated; ErrorsOnly keeps sessions with
	// a failed request; Before applies to LastStartedAt.
	Sessions(ctx context.Context, filter Filter) (Page[SessionSummary], error)
	// Requests returns events as stored. ErrorsOnly keeps failed requests.
	Requests(ctx context.Context, filter Filter) (Page[TraceEvent], error)
	// ToolCalls orders rows by their anchor and filters by the anchor's
	// request. ErrorsOnly keeps rows whose result reports an error and calls
	// made in a failed request, whose result may never come.
	ToolCalls(ctx context.Context, filter Filter) (Page[ToolCallRow], error)
}

// normalized applies the Limit default and cap and rounds Before to the
// stored precision.
func (f Filter) normalized() Filter {
	switch {
	case f.Limit <= 0:
		f.Limit = DefaultReadLimit
	case f.Limit > MaxReadLimit:
		f.Limit = MaxReadLimit
	}
	f.Before = storedTime(f.Before)
	return f
}

// before reports whether t is older than the cursor.
func (f Filter) before(t time.Time) bool {
	return f.Before.IsZero() || t.Before(f.Before)
}

// matchesRequest applies the key and session filters to one event.
func (f Filter) matchesRequest(event TraceEvent) bool {
	return (f.KeyName == "" || event.KeyName == f.KeyName) &&
		(f.SessionID == "" || event.SessionID == f.SessionID)
}

func storedTime(t time.Time) time.Time {
	if t.IsZero() {
		return t
	}
	return t.UTC().Truncate(storedTimePrecision)
}

var (
	readerMu     sync.RWMutex
	activeReader Reader
)

// ActiveReader returns the reader for the running trace sinks, or nil when
// traces are off.
func ActiveReader() Reader {
	readerMu.RLock()
	defer readerMu.RUnlock()
	return activeReader
}

func setActiveReader(reader Reader) {
	readerMu.Lock()
	defer readerMu.Unlock()
	activeReader = reader
}

// readerFor reads from the Postgres sink when it runs, since it answers
// queries from indexes, and otherwise from the file sink.
func readerFor(sinks []Sink) Reader {
	var reader Reader
	for _, sink := range sinks {
		switch s := sink.(type) {
		case *postgresSink:
			return &postgresReader{pool: s.pool}
		case *fileSink:
			reader = &fileReader{dir: s.dir}
		}
	}
	return reader
}
