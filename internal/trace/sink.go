package trace

import (
	"context"
	"errors"
	"fmt"

	log "github.com/sirupsen/logrus"
)

// Sink stores batches of trace events.
type Sink interface {
	Write(ctx context.Context, events []TraceEvent) error
	Close() error
}

// fanOut writes each batch to every sink. A failing sink is logged and
// skipped so one broken backend never stops the others.
type fanOut struct {
	sinks []Sink
}

func newFanOut(sinks []Sink) *fanOut {
	return &fanOut{sinks: sinks}
}

// Write always returns nil; the drain loop has no better recovery than the log.
func (f *fanOut) Write(ctx context.Context, events []TraceEvent) error {
	for _, sink := range f.sinks {
		if err := sink.Write(ctx, events); err != nil {
			log.WithError(err).WithField("sink", fmt.Sprintf("%T", sink)).Warn("trace sink write failed")
		}
	}
	return nil
}

// Close closes every sink and returns all close errors joined.
func (f *fanOut) Close() error {
	var errs []error
	for _, sink := range f.sinks {
		if err := sink.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
