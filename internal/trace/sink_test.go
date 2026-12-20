package trace

import (
	"context"
	"errors"
	"testing"
)

type recordingSink struct {
	writeErr error
	closeErr error
	batches  [][]TraceEvent
	closed   bool
}

func (s *recordingSink) Write(_ context.Context, events []TraceEvent) error {
	s.batches = append(s.batches, events)
	return s.writeErr
}

func (s *recordingSink) Close() error {
	s.closed = true
	return s.closeErr
}

func TestFanOutWriteContinuesPastFailingSink(t *testing.T) {
	failing := &recordingSink{writeErr: errors.New("backend down")}
	healthy := &recordingSink{}
	batch := []TraceEvent{{RequestID: "req-1"}}

	if err := newFanOut([]Sink{failing, healthy}).Write(context.Background(), batch); err != nil {
		t.Fatalf("Write returned %v, want nil", err)
	}
	if len(healthy.batches) != 1 || healthy.batches[0][0].RequestID != "req-1" {
		t.Fatalf("healthy sink got %v, want the batch", healthy.batches)
	}
}

func TestFanOutCloseClosesEverySinkAndReportsFailures(t *testing.T) {
	closeErr := errors.New("flush failed")
	failing := &recordingSink{closeErr: closeErr}
	healthy := &recordingSink{}

	err := newFanOut([]Sink{failing, healthy}).Close()
	if !errors.Is(err, closeErr) {
		t.Fatalf("Close returned %v, want the failing sink's error", err)
	}
	if !failing.closed || !healthy.closed {
		t.Fatal("Close skipped a sink")
	}
}
