package trace

import (
	"context"
	"reflect"
	"testing"
	"time"
)

// parityEvents spans two day files and covers ties, sub-microsecond start
// times, failures, a second key, and every tool-call join rule.
func parityEvents() map[string][]TraceEvent {
	day1 := readerT0.Add(-24 * time.Hour)
	failed := readerEvent("d1-failed", "sess-c", day1.Add(time.Minute+123456789*time.Nanosecond))
	failed.Failed, failed.StatusCode = true, 502
	ci := readerEvent("d1-ci", "sess-c", day1.Add(2*time.Minute))
	ci.KeyName, ci.ClientApp = "ci", "codex"
	tieA := readerEvent("tie-a", "sess-d", day1.Add(3*time.Minute))
	tieB := readerEvent("tie-b", "sess-d", day1.Add(3*time.Minute))
	return map[string][]TraceEvent{
		day1.Format(traceFileDayLayout):     {readerEvent("d1-first", "sess-c", day1), failed, ci, tieA, tieB},
		readerT0.Format(traceFileDayLayout): toolCallJoinEvents(),
	}
}

// readAllPages pages through one reader method until the last page.
func readAllPages[T any](t *testing.T, read func(context.Context, Filter) (Page[T], error), filter Filter) []Page[T] {
	t.Helper()
	var pages []Page[T]
	for {
		page, err := read(context.Background(), filter)
		if err != nil {
			t.Fatal(err)
		}
		pages = append(pages, page)
		if page.NextBefore.IsZero() {
			return pages
		}
		filter.Before = page.NextBefore
	}
}

func assertSamePages[T any](t *testing.T, name string, file, postgres []Page[T]) {
	t.Helper()
	if !reflect.DeepEqual(file, postgres) {
		t.Errorf("%s differs\nfile:     %s\npostgres: %s", name, mustJSON(t, file), mustJSON(t, postgres))
	}
}

func TestPostgresReaderIntegrationMatchesFileReader(t *testing.T) {
	sink, _ := openIntegrationSink(t)
	dir := t.TempDir()
	for day, events := range parityEvents() {
		writeTraceDay(t, dir, day, events, "")
		if err := sink.Write(context.Background(), events); err != nil {
			t.Fatal(err)
		}
	}
	file, postgres := &fileReader{dir: dir}, &postgresReader{pool: sink.pool}

	filters := map[string]Filter{
		"all, small pages": {Limit: 2},
		"default limit":    {},
		"errors":           {ErrorsOnly: true, Limit: 1},
		"key":              {KeyName: "ci"},
		"session":          {SessionID: "sess-a", Limit: 3},
		"before":           {Before: readerT0.Add(2500 * time.Millisecond)},
		// The window drops the first day; small pages split its ties.
		"window from day 2": {Since: readerT0, Limit: 2},
		// r1's calls fall before the window, so their results join nothing.
		"window splits a call from its result": {Since: readerT0.Add(500 * time.Millisecond)},
		"window and errors":                    {Since: readerT0.Add(500 * time.Millisecond), ErrorsOnly: true, Limit: 1},
		"window inside day 1":                  {Since: readerT0.Add(-24*time.Hour + 2*time.Minute), Before: readerT0},
	}
	for name, filter := range filters {
		assertSamePages(t, "requests "+name, readAllPages(t, file.Requests, filter), readAllPages(t, postgres.Requests, filter))
		assertSamePages(t, "sessions "+name, readAllPages(t, file.Sessions, filter), readAllPages(t, postgres.Sessions, filter))
		assertSamePages(t, "tool calls "+name, readAllPages(t, file.ToolCalls, filter), readAllPages(t, postgres.ToolCalls, filter))
	}

	rows := readAllPages(t, postgres.ToolCalls, Filter{SessionID: "sess-a"})
	t.Logf("postgres tool calls for sess-a:\n%s", mustJSON(t, rows))
}
