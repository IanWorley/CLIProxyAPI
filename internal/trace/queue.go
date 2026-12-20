package trace

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	log "github.com/sirupsen/logrus"
)

const (
	// queueCapacity bounds events waiting for the drain goroutine. When sinks
	// fall this far behind, new events are dropped rather than slowing requests.
	queueCapacity = 4096
	// drainBatchSize caps the events handed to the sinks in one Write.
	drainBatchSize = 100
	// dropWarnInterval rate-limits the warning logged while events are dropped.
	dropWarnInterval = time.Minute
)

// queue decouples request goroutines from sink I/O. Enqueue never blocks or
// logs; a single drain goroutine batches events to the sink and reports drops.
type queue struct {
	events  chan TraceEvent
	sink    Sink
	now     func() time.Time
	dropped atomic.Uint64

	// Owned by the drain goroutine.
	lastWarnAt   time.Time
	droppedAtLog uint64

	stop      chan struct{}
	drained   chan struct{}
	closeOnce sync.Once
	closeErr  error
}

func newQueue(sink Sink, capacity int, now func() time.Time) *queue {
	return &queue{
		events:  make(chan TraceEvent, capacity),
		sink:    sink,
		now:     now,
		stop:    make(chan struct{}),
		drained: make(chan struct{}),
	}
}

func (q *queue) start() {
	go q.drain()
}

// Enqueue hands an event to the drain goroutine. When the queue is full it
// only counts the drop; the drain goroutine reports it.
func (q *queue) Enqueue(event TraceEvent) {
	select {
	case q.events <- event:
	default:
		q.dropped.Add(1)
	}
}

// reportDrops warns about drops since the last warning, at most once per
// dropWarnInterval. Drops only happen while the queue is full, so the drain
// goroutine always has queued events to write, and calls this after them.
func (q *queue) reportDrops() {
	total := q.dropped.Load()
	if total == q.droppedAtLog {
		return
	}
	now := q.now()
	if !q.lastWarnAt.IsZero() && now.Sub(q.lastWarnAt) < dropWarnInterval {
		return
	}
	log.WithFields(log.Fields{
		"dropped_since_last_warning": total - q.droppedAtLog,
		"dropped_total":              total,
	}).Warn("trace queue full, dropping events")
	q.lastWarnAt = now
	q.droppedAtLog = total
}

func (q *queue) drain() {
	defer close(q.drained)
	for {
		select {
		case event := <-q.events:
			q.write(q.fill([]TraceEvent{event}))
		case <-q.stop:
			for batch := q.fill(nil); len(batch) > 0; batch = q.fill(nil) {
				q.write(batch)
			}
			return
		}
	}
}

// fill adds already-queued events to batch without waiting for more.
func (q *queue) fill(batch []TraceEvent) []TraceEvent {
	for len(batch) < drainBatchSize {
		select {
		case event := <-q.events:
			batch = append(batch, event)
		default:
			return batch
		}
	}
	return batch
}

func (q *queue) write(batch []TraceEvent) {
	_ = q.sink.Write(context.Background(), batch)
	q.reportDrops()
}

// Close writes every queued event, then closes the sink. Events enqueued
// after Close stay in the buffer unwritten.
func (q *queue) Close() error {
	q.closeOnce.Do(func() {
		close(q.stop)
		<-q.drained
		q.closeErr = q.sink.Close()
	})
	return q.closeErr
}
