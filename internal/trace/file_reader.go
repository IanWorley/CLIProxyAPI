package trace

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/MoeForge/moego/json"
	log "github.com/sirupsen/logrus"
)

const (
	// readChunkBytes is how much of a trace file is read per step from its end.
	readChunkBytes = 64 * 1024
	// maxTraceWriteLag bounds how long after StartedAt+LatencyMS an event can
	// reach its file (queue and sink delay). Lines are in write order, not
	// started_at order, so a read can stop only once every older line must
	// have started before the page's oldest row.
	maxTraceWriteLag = 5 * time.Minute
)

// fileReader reads the JSONL files the file sink writes. Requests reads from
// the newest line backward and stops once older lines cannot reach the page.
// Sessions reads every file, since a session's first request can sit anywhere
// in the history. ToolCalls reads every file once to learn which ids have a
// call or a result, then pages like Requests.
type fileReader struct {
	dir string
}

func (r *fileReader) Source() Source { return SourceFile }

func (r *fileReader) Requests(ctx context.Context, filter Filter) (Page[TraceEvent], error) {
	filter = filter.normalized()
	page := newPageCollector(filter.Limit, func(e TraceEvent) time.Time { return e.StartedAt }, compareEventsNewestFirst)
	err := r.read(ctx, "requests", func(event TraceEvent) bool {
		if page.closedBefore(latestWrite(event)) {
			return false
		}
		if filter.matchesRequest(event) && filter.before(event.StartedAt) && (!filter.ErrorsOnly || event.Failed) {
			page.add(event)
		}
		return true
	})
	if err != nil {
		return Page[TraceEvent]{}, err
	}
	return page.page(), nil
}

func (r *fileReader) Sessions(ctx context.Context, filter Filter) (Page[SessionSummary], error) {
	filter = filter.normalized()
	sessions := map[string]*SessionSummary{}
	err := r.read(ctx, "sessions", func(event TraceEvent) bool {
		if event.SessionID == "" || !filter.matchesRequest(event) {
			return true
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
		return true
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

// ToolCalls reads the files twice over one listing. The first pass records
// which ids have a call and each id's earliest result, so the second pass can
// build each row as it meets the row's anchor and stop like Requests does.
func (r *fileReader) ToolCalls(ctx context.Context, filter Filter) (Page[ToolCallRow], error) {
	filter = filter.normalized()
	files, err := listTraceFiles(r.dir)
	if err != nil {
		return Page[ToolCallRow]{}, err
	}
	// Only entries with both ids are indexed, so entries without them never match.
	called := map[toolCallKey]bool{}
	earliest := map[toolCallKey]resultRef{}
	err = r.readFiles(ctx, "tool-calls index", files, func(event TraceEvent) bool {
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
		return true
	})
	if err != nil {
		return Page[ToolCallRow]{}, err
	}

	page := newPageCollector(filter.Limit, func(r rankedRow) time.Time { return r.anchor() }, compareRowsNewestFirst)
	err = r.readFiles(ctx, "tool-calls", files, func(event TraceEvent) bool {
		if page.closedBefore(latestWrite(event)) {
			return false
		}
		if !filter.matchesRequest(event) || !filter.before(event.StartedAt) {
			return true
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
		return true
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

// latestWrite is the latest time the event's line can have been written. Any
// line written before it started no later than this.
func latestWrite(event TraceEvent) time.Time {
	return event.StartedAt.Add(time.Duration(event.LatencyMS)*time.Millisecond + maxTraceWriteLag)
}

func (r *fileReader) read(ctx context.Context, operation string, fn func(TraceEvent) bool) error {
	files, err := listTraceFiles(r.dir)
	if err != nil {
		return err
	}
	return r.readFiles(ctx, operation, files, fn)
}

// readStats counts what one read touched, so a slow read can be explained.
type readStats struct {
	files     int
	bytes     int64
	malformed int
}

// readFiles calls fn with each event of files, the last written first, until
// fn returns false. A malformed line is skipped and counted, never fatal.
func (r *fileReader) readFiles(ctx context.Context, operation string, files []traceFile, fn func(TraceEvent) bool) error {
	var stats readStats
	// Counts go in the message: the log formatter prints only known fields.
	defer func() {
		if stats.malformed > 0 {
			log.Warnf("trace reader %s skipped %d malformed lines (read %d files, %d bytes)", operation, stats.malformed, stats.files, stats.bytes)
			return
		}
		log.Debugf("trace reader %s read %d files, %d bytes", operation, stats.files, stats.bytes)
	}()
	for i := len(files) - 1; i >= 0; i-- {
		stopped := false
		err := eachLineBackward(ctx, files[i], &stats, func(line []byte) bool {
			event, ok := decodeEvent(line)
			if !ok {
				stats.malformed++
				return true
			}
			stopped = !fn(event)
			return !stopped
		})
		if errors.Is(err, fs.ErrNotExist) {
			// Retention deleted the file after it was listed.
			continue
		}
		if err != nil {
			return err
		}
		if stopped {
			return nil
		}
	}
	return nil
}

// eachLineBackward calls fn with each complete line of file up to its listed
// size, the last line first, until fn returns false. Bytes after the last
// newline belong to a line still being written and are skipped. fn must not
// keep the line.
func eachLineBackward(ctx context.Context, file traceFile, stats *readStats, fn func(line []byte) bool) error {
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
	chunk := make([]byte, readChunkBytes)
	var carry []byte
	end := file.size
	partialSkipped := false
	for end > 0 {
		if errCtx := ctx.Err(); errCtx != nil {
			return errCtx
		}
		n := min(int64(readChunkBytes), end)
		end -= n
		if _, errRead := f.ReadAt(chunk[:n], end); errRead != nil {
			return fmt.Errorf("read trace file: %w", errRead)
		}
		stats.bytes += n
		data := append(append(make([]byte, 0, int(n)+len(carry)), chunk[:n]...), carry...)
		for {
			newline := bytes.LastIndexByte(data, '\n')
			if newline < 0 {
				break
			}
			line := data[newline+1:]
			data = data[:newline]
			if !partialSkipped {
				partialSkipped = true
				continue
			}
			if len(line) > 0 && !fn(line) {
				return nil
			}
		}
		carry = data
	}
	if partialSkipped && len(carry) > 0 {
		fn(carry)
	}
	return nil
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

// pageCollector gathers one page's candidates while lines are read newest
// written first, and tracks the newest limit times seen so far.
type pageCollector[T any] struct {
	limit   int
	at      func(T) time.Time
	compare func(a, b T) int
	items   []T
	newest  []time.Time
}

func newPageCollector[T any](limit int, at func(T) time.Time, compare func(a, b T) int) *pageCollector[T] {
	return &pageCollector[T]{limit: limit, at: at, compare: compare, items: []T{}}
}

func (c *pageCollector[T]) add(item T) {
	c.items = append(c.items, item)
	at := c.at(item)
	i, _ := slices.BinarySearchFunc(c.newest, at, func(have, want time.Time) int { return want.Compare(have) })
	if i < c.limit {
		c.newest = slices.Insert(c.newest, i, at)
		c.newest = c.newest[:min(len(c.newest), c.limit)]
	}
}

// closedBefore reports that a full page's oldest row is newer than
// startedBy, so no row that started by then can join the page, not even as
// a tie.
func (c *pageCollector[T]) closedBefore(startedBy time.Time) bool {
	return len(c.newest) == c.limit && c.newest[c.limit-1].After(startedBy)
}

// page sorts the candidates newest-first and cuts the page after the limit-th
// row and every row that shares its time.
func (c *pageCollector[T]) page() Page[T] {
	slices.SortFunc(c.items, c.compare)
	if len(c.items) < c.limit {
		return Page[T]{Items: c.items}
	}
	last := c.at(c.items[c.limit-1])
	end := c.limit
	for end < len(c.items) && c.at(c.items[end]).Equal(last) {
		end++
	}
	return Page[T]{Items: c.items[:end], NextBefore: last}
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
