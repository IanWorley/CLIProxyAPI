package trace

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/MoeForge/moego/json"
	log "github.com/sirupsen/logrus"
)

// readBufferBytes is the read buffer per trace file.
const readBufferBytes = 64 * 1024

// fileReader reads the JSONL files the file sink writes. Lines are in write
// order, and an event can be written any time after it started (capture holds
// a failed attempt until its request ends), so no read can stop early. An
// event is never written before it starts, though, so only day files dated on
// or after the UTC day of Filter.Since can hold window events: a read opens
// exactly those, whole, and keeps memory bounded by the window's traffic.
type fileReader struct {
	dir string
}

func (r *fileReader) Source() Source { return SourceFile }

func (r *fileReader) Requests(ctx context.Context, filter Filter) (Page[TraceEvent], error) {
	filter = filter.normalized()
	page := newPageCollector(filter.Limit, func(e TraceEvent) time.Time { return e.StartedAt }, compareEventsNewestFirst)
	err := r.read(ctx, "requests", filter, func(event TraceEvent) {
		if filter.matchesRequest(event) && filter.before(event.StartedAt) && (!filter.ErrorsOnly || event.Failed) {
			page.add(event)
		}
	})
	if err != nil {
		return Page[TraceEvent]{}, err
	}
	return page.page(), nil
}

func (r *fileReader) Sessions(ctx context.Context, filter Filter) (Page[SessionSummary], error) {
	filter = filter.normalized()
	sessions := map[string]*SessionSummary{}
	err := r.read(ctx, "sessions", filter, func(event TraceEvent) {
		if event.SessionID == "" || !filter.matchesRequest(event) {
			return
		}
		summary := sessions[event.SessionID]
		if summary == nil {
			summary = &SessionSummary{SessionID: event.SessionID, KeyNames: []string{}, ClientApps: []string{},
				FirstStartedAt: event.StartedAt, LastStartedAt: event.StartedAt}
			sessions[event.SessionID] = summary
		}
		summary.KeyNames = addDistinct(summary.KeyNames, event.KeyName)
		summary.ClientApps = addDistinct(summary.ClientApps, event.ClientApp)
		if event.StartedAt.Before(summary.FirstStartedAt) {
			summary.FirstStartedAt = event.StartedAt
		}
		if event.StartedAt.After(summary.LastStartedAt) {
			summary.LastStartedAt = event.StartedAt
		}
		summary.RequestCount++
		if event.Failed {
			summary.ErrorCount++
		}
		for _, call := range event.ToolCalls {
			if call.Kind == ToolCallKindCall {
				summary.ToolCallCount++
			}
		}
	})
	if err != nil {
		return Page[SessionSummary]{}, err
	}
	page := newPageCollector(filter.Limit, func(s SessionSummary) time.Time { return s.LastStartedAt }, compareSessionsNewestFirst)
	for _, summary := range sessions {
		if filter.before(summary.LastStartedAt) && (!filter.ErrorsOnly || summary.ErrorCount > 0) {
			slices.Sort(summary.KeyNames)
			slices.Sort(summary.ClientApps)
			page.add(*summary)
		}
	}
	return page.page(), nil
}

// toolCallKey is the correlation key of a call and its result.
type toolCallKey struct {
	sessionID string
	callID    string
}

// keyOf returns the entry's correlation key, false when an id is empty.
func keyOf(event TraceEvent, call ToolCall) (toolCallKey, bool) {
	return toolCallKey{event.SessionID, call.CallID}, event.SessionID != "" && call.CallID != ""
}

// resultRef is what a row needs from the result joined to its call.
type resultRef struct {
	requestID string
	startedAt time.Time
	ordinal   int
	name      string
	isError   bool
}

// earlierThan orders results by start, request id, and position.
func (r resultRef) earlierThan(other resultRef) bool {
	if c := r.startedAt.Compare(other.startedAt); c != 0 {
		return c < 0
	}
	if c := strings.Compare(r.requestID, other.requestID); c != 0 {
		return c < 0
	}
	return r.ordinal < other.ordinal
}

// rankedRow carries the anchor entry's position, which orders rows that share
// an anchor time.
type rankedRow struct {
	ToolCallRow
	requestID string
	ordinal   int
}

// ToolCalls reads the window's files twice over one listing. The first pass
// records which ids have a call and each id's earliest result, so the second
// pass can build each row as it meets the row's anchor.
func (r *fileReader) ToolCalls(ctx context.Context, filter Filter) (Page[ToolCallRow], error) {
	filter = filter.normalized()
	files, err := r.windowFiles(filter)
	if err != nil {
		return Page[ToolCallRow]{}, err
	}
	// Only entries with both ids are indexed, so entries without them never match.
	called := map[toolCallKey]bool{}
	earliest := map[toolCallKey]resultRef{}
	err = r.readFiles(ctx, "tool-calls index", files, filter, func(event TraceEvent) {
		for ordinal, call := range event.ToolCalls {
			key, ok := keyOf(event, call)
			if !ok {
				continue
			}
			if call.Kind == ToolCallKindCall {
				called[key] = true
				continue
			}
			ref := resultRef{requestID: event.RequestID, startedAt: event.StartedAt, ordinal: ordinal, name: call.Name, isError: call.IsError}
			if current, seen := earliest[key]; !seen || ref.earlierThan(current) {
				earliest[key] = ref
			}
		}
	})
	if err != nil {
		return Page[ToolCallRow]{}, err
	}

	page := newPageCollector(filter.Limit, func(r rankedRow) time.Time { return r.anchor() }, compareRowsNewestFirst)
	err = r.readFiles(ctx, "tool-calls", files, filter, func(event TraceEvent) {
		if !filter.matchesRequest(event) || !filter.before(event.StartedAt) {
			return
		}
		for ordinal, call := range event.ToolCalls {
			key, _ := keyOf(event, call)
			startedAt := event.StartedAt
			row := rankedRow{
				ToolCallRow: ToolCallRow{SessionID: event.SessionID, CallID: call.CallID, Name: call.Name},
				requestID:   event.RequestID,
				ordinal:     ordinal,
			}
			failedCall := false
			if call.Kind == ToolCallKindCall {
				row.Arguments, row.Truncated = call.Arguments, call.Truncated
				row.CallRequestID, row.CallStartedAt = event.RequestID, &startedAt
				failedCall = event.Failed
				if ref, ok := earliest[key]; ok {
					resultStartedAt := ref.startedAt
					row.ResultRequestID, row.ResultStartedAt = ref.requestID, &resultStartedAt
					row.IsError, row.Matched = ref.isError, true
					if row.Name == "" {
						row.Name = ref.name
					}
				}
			} else {
				if called[key] {
					continue
				}
				row.ResultRequestID, row.ResultStartedAt = event.RequestID, &startedAt
				row.IsError = call.IsError
			}
			if !filter.ErrorsOnly || row.IsError || failedCall {
				page.add(row)
			}
		}
	})
	if err != nil {
		return Page[ToolCallRow]{}, err
	}
	ranked := page.page()
	rows := make([]ToolCallRow, len(ranked.Items))
	for i, row := range ranked.Items {
		rows[i] = row.ToolCallRow
	}
	return Page[ToolCallRow]{Items: rows, NextBefore: ranked.NextBefore}, nil
}

func (r *fileReader) read(ctx context.Context, operation string, filter Filter, fn func(TraceEvent)) error {
	files, err := r.windowFiles(filter)
	if err != nil {
		return err
	}
	return r.readFiles(ctx, operation, files, filter, fn)
}

// clockRollbackSlack is how far before since's day the reader still looks. An
// event is written after it starts, so normally its file is dated on or after
// its start day, but a clock moved back across midnight files it a day early.
const clockRollbackSlack = traceDay

// windowFiles lists the day files that can hold events of filter's window.
func (r *fileReader) windowFiles(filter Filter) ([]traceFile, error) {
	files, err := listTraceFiles(r.dir)
	if err != nil {
		return nil, err
	}
	firstDay := filter.Since.UTC().Truncate(traceDay).Add(-clockRollbackSlack)
	return slices.DeleteFunc(files, func(file traceFile) bool { return file.day.Before(firstDay) }), nil
}

// readStats counts what one read touched, so a slow read can be explained.
type readStats struct {
	files     int
	bytes     int64
	malformed int
}

// readFiles calls fn with each event of files that is inside filter's
// window. A malformed line is skipped and counted, never fatal.
func (r *fileReader) readFiles(ctx context.Context, operation string, files []traceFile, filter Filter, fn func(TraceEvent)) error {
	var stats readStats
	// Counts go in the message: the log formatter prints only known fields.
	defer func() {
		if stats.malformed > 0 {
			log.Warnf("trace reader %s skipped %d malformed lines (read %d files, %d bytes)", operation, stats.malformed, stats.files, stats.bytes)
			return
		}
		log.Debugf("trace reader %s read %d files, %d bytes", operation, stats.files, stats.bytes)
	}()
	for _, file := range files {
		err := eachLine(ctx, file, &stats, func(line []byte) {
			event, ok := decodeEvent(line)
			if !ok {
				stats.malformed++
				return
			}
			if filter.inWindow(event.StartedAt) {
				fn(event)
			}
		})
		if errors.Is(err, fs.ErrNotExist) {
			// Retention deleted the file after it was listed.
			continue
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// eachLine calls fn with each complete line of file up to its listed size.
// Bytes after the last newline belong to a line still being written and are
// skipped.
func eachLine(ctx context.Context, file traceFile, stats *readStats, fn func(line []byte)) error {
	f, err := os.Open(file.path)
	if err != nil {
		return err
	}
	defer func() {
		if errClose := f.Close(); errClose != nil {
			log.WithError(errClose).Warn("close trace file")
		}
	}()
	stats.files++
	reader := bufio.NewReaderSize(io.LimitReader(f, file.size), readBufferBytes)
	for {
		if errCtx := ctx.Err(); errCtx != nil {
			return errCtx
		}
		line, errRead := reader.ReadBytes('\n')
		stats.bytes += int64(len(line))
		if errRead == io.EOF {
			return nil
		}
		if errRead != nil {
			return fmt.Errorf("read trace file: %w", errRead)
		}
		if len(line) > 1 {
			fn(line[:len(line)-1])
		}
	}
}

func decodeEvent(line []byte) (TraceEvent, bool) {
	var event TraceEvent
	if err := json.Unmarshal(line, &event); err != nil {
		return TraceEvent{}, false
	}
	event.StartedAt = storedTime(event.StartedAt)
	if event.ToolCalls == nil {
		event.ToolCalls = []ToolCall{}
	}
	return event, true
}

// pageCollector keeps the rows, arriving in any order, that can still make
// one page: the newest limit rows and every row that ties with the oldest of
// them. It trims when it holds twice what it kept at the last trim, so it
// never holds more than twice the page.
type pageCollector[T any] struct {
	limit   int
	at      func(T) time.Time
	compare func(a, b T) int
	items   []T
	// floor is the page's oldest time at the last trim; an older row can
	// never make the page.
	floor time.Time
	kept  int
}

func newPageCollector[T any](limit int, at func(T) time.Time, compare func(a, b T) int) *pageCollector[T] {
	return &pageCollector[T]{limit: limit, at: at, compare: compare, items: []T{}}
}

func (c *pageCollector[T]) add(item T) {
	if c.at(item).Before(c.floor) {
		return
	}
	c.items = append(c.items, item)
	if len(c.items) >= 2*max(c.limit, c.kept) {
		c.trim()
	}
}

// trim sorts the rows newest-first and drops those after the limit-th row
// and every row that shares its time.
func (c *pageCollector[T]) trim() {
	slices.SortFunc(c.items, c.compare)
	if len(c.items) < c.limit {
		return
	}
	c.floor = c.at(c.items[c.limit-1])
	end := c.limit
	for end < len(c.items) && c.at(c.items[end]).Equal(c.floor) {
		end++
	}
	clear(c.items[end:])
	c.items, c.kept = c.items[:end], end
}

func (c *pageCollector[T]) page() Page[T] {
	c.trim()
	return pageOf(c.items, c.limit, c.at)
}

func compareEventsNewestFirst(a, b TraceEvent) int {
	if c := b.StartedAt.Compare(a.StartedAt); c != 0 {
		return c
	}
	return strings.Compare(b.RequestID, a.RequestID)
}

func compareSessionsNewestFirst(a, b SessionSummary) int {
	if c := b.LastStartedAt.Compare(a.LastStartedAt); c != 0 {
		return c
	}
	return strings.Compare(b.SessionID, a.SessionID)
}

// compareRowsNewestFirst orders rows by anchor time and request newest-first,
// and the entries of one request in the order they were recorded.
func compareRowsNewestFirst(a, b rankedRow) int {
	if c := b.anchor().Compare(a.anchor()); c != 0 {
		return c
	}
	if c := strings.Compare(b.requestID, a.requestID); c != 0 {
		return c
	}
	return a.ordinal - b.ordinal
}

func addDistinct(values []string, value string) []string {
	if value == "" || slices.Contains(values, value) {
		return values
	}
	return append(values, value)
}
