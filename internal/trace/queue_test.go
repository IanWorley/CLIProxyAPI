package trace

import (
	"context"
	"sync"
	"testing"
	"time"

	log "github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
)

type collectingSink struct {
	mu      sync.Mutex
	batches [][]TraceEvent
	closed  bool
}

func (s *collectingSink) Write(_ context.Context, events []TraceEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.batches = append(s.batches, events)
	return nil
}

func (s *collectingSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}

func (s *collectingSink) requestIDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ids []string
	for _, batch := range s.batches {
		for _, event := range batch {
			ids = append(ids, event.RequestID)
		}
	}
	return ids
}

type fakeClock struct{ at time.Time }

func (c *fakeClock) now() time.Time { return c.at }

func TestQueueDropsWhenFullWithoutBlocking(t *testing.T) {
	sink := &collectingSink{}
	// Not started: nothing drains, so the second and third Enqueue find the
	// queue full. A blocking Enqueue would deadlock this test.
	q := newQueue(sink, 1, time.Now)
	q.Enqueue(TraceEvent{RequestID: "kept"})
	q.Enqueue(TraceEvent{RequestID: "dropped-1"})
	q.Enqueue(TraceEvent{RequestID: "dropped-2"})

	if got := q.dropped.Load(); got != 2 {
		t.Fatalf("dropped = %d, want 2", got)
	}
	q.start()
	if err := q.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if ids := sink.requestIDs(); len(ids) != 1 || ids[0] != "kept" {
		t.Fatalf("sink got %v, want [kept]", ids)
	}
}

// A drop happens on the request path, so it must never log there: a slow log
// writer would stall the request. The drain goroutine reports drops instead.
func TestQueueDropOnlyCountsAndDrainReportsIt(t *testing.T) {
	hook := logtest.NewGlobal()
	t.Cleanup(func() { log.StandardLogger().ReplaceHooks(make(log.LevelHooks)) })
	q := newQueue(&collectingSink{}, 1, time.Now)
	q.Enqueue(TraceEvent{RequestID: "kept"})
	q.Enqueue(TraceEvent{RequestID: "dropped-1"})
	q.Enqueue(TraceEvent{RequestID: "dropped-2"})
	if got := len(hook.AllEntries()); got != 0 {
		t.Fatalf("Enqueue logged %d entries on the request path, want 0", got)
	}

	q.start()
	if err := q.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	entries := hook.AllEntries()
	if len(entries) != 1 || entries[0].Data["dropped_total"] != uint64(2) {
		t.Fatalf("drain warnings = %+v, want one reporting 2 drops", entries)
	}
}

func TestQueueDropWarningIsRateLimited(t *testing.T) {
	hook := logtest.NewGlobal()
	t.Cleanup(func() { log.StandardLogger().ReplaceHooks(make(log.LevelHooks)) })
	clock := &fakeClock{at: time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)}
	q := newQueue(&collectingSink{}, 0, clock.now)

	q.Enqueue(TraceEvent{})
	q.reportDrops()
	clock.at = clock.at.Add(dropWarnInterval / 2)
	q.Enqueue(TraceEvent{})
	q.Enqueue(TraceEvent{})
	q.reportDrops()
	if got := len(hook.AllEntries()); got != 1 {
		t.Fatalf("warnings within one interval = %d, want 1", got)
	}

	clock.at = clock.at.Add(dropWarnInterval)
	q.reportDrops()
	entries := hook.AllEntries()
	if len(entries) != 2 {
		t.Fatalf("warnings after the interval = %d, want 2", len(entries))
	}
	if got := entries[1].Data["dropped_since_last_warning"]; got != uint64(2) {
		t.Fatalf("dropped_since_last_warning = %v, want 2", got)
	}
	q.reportDrops()
	if got := len(hook.AllEntries()); got != 2 {
		t.Fatalf("warned again with no new drops: %d warnings", got)
	}
}

func TestQueueCloseWritesQueuedEventsInBatchesThenClosesSink(t *testing.T) {
	const queued = 2*drainBatchSize + 1
	sink := &collectingSink{}
	q := newQueue(sink, queued, time.Now)
	for range queued {
		q.Enqueue(TraceEvent{RequestID: "r"})
	}
	q.start()
	if err := q.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := len(sink.requestIDs()); got != queued {
		t.Fatalf("sink got %d events, want %d", got, queued)
	}
	for _, batch := range sink.batches {
		if len(batch) > drainBatchSize {
			t.Fatalf("batch of %d exceeds %d", len(batch), drainBatchSize)
		}
	}
	if !sink.closed {
		t.Fatal("Close did not close the sink")
	}
}

func BenchmarkEnqueueFullQueue(b *testing.B) {
	q := newQueue(&collectingSink{}, 1, time.Now)
	q.Enqueue(TraceEvent{})
	event := TraceEvent{RequestID: "bench"}
	b.ReportAllocs()
	for b.Loop() {
		q.Enqueue(event)
	}
}
