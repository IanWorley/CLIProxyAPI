package trace

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/MoeForge/moego/json"
)

var readerT0 = time.Date(2026, 12, 18, 9, 0, 0, 0, time.UTC)

// writeTraceDay writes events as one day file, in the given write order, and
// appends raw extra bytes.
func writeTraceDay(t *testing.T, dir, day string, events []TraceEvent, extra string) string {
	t.Helper()
	var data []byte
	for _, event := range events {
		line, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		data = append(append(data, line...), '\n')
	}
	path := filepath.Join(dir, traceFileName(day))
	if err := os.WriteFile(path, append(data, extra...), traceFileMode); err != nil {
		t.Fatal(err)
	}
	return path
}

func readerEvent(requestID, sessionID string, startedAt time.Time, calls ...ToolCall) TraceEvent {
	if calls == nil {
		calls = []ToolCall{}
	}
	return TraceEvent{RequestID: requestID, SessionID: sessionID, KeyName: "laptop", ClientApp: "claude-cli",
		StatusCode: 200, LatencyMS: 1500, StartedAt: startedAt, ToolCalls: calls}
}

func requestIDs(events []TraceEvent) []string {
	ids := make([]string, len(events))
	for i, event := range events {
		ids[i] = event.RequestID
	}
	return ids
}

// threeDays writes nine requests over three day files, one per hour.
func threeDays(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for day := range 3 {
		var events []TraceEvent
		for hour := range 3 {
			i := day*3 + hour
			events = append(events, readerEvent("r"+string(rune('0'+i)), "s", readerT0.Add(time.Duration(day*24+hour)*time.Hour)))
		}
		writeTraceDay(t, dir, readerT0.AddDate(0, 0, day).Format(traceFileDayLayout), events, "")
	}
	return dir
}

func TestFileReaderRequestsPagesNewestFirstAcrossDayFiles(t *testing.T) {
	reader := &fileReader{dir: threeDays(t)}
	var pages [][]string
	filter := Filter{Limit: 4}
	for {
		page, err := reader.Requests(context.Background(), filter)
		if err != nil {
			t.Fatal(err)
		}
		pages = append(pages, requestIDs(page.Items))
		if page.NextBefore.IsZero() {
			break
		}
		filter.Before = page.NextBefore
	}
	want := [][]string{{"r8", "r7", "r6", "r5"}, {"r4", "r3", "r2", "r1"}, {"r0"}}
	if !reflect.DeepEqual(pages, want) {
		t.Fatalf("pages = %v, want %v", pages, want)
	}
}

func TestFileReaderNeverOpensFilesBeforeTheWindow(t *testing.T) {
	dir := threeDays(t)
	// The window starts on the newest day, so the reader may open the day before it
	// (clock rollback slack) but never the oldest file. Opening it fails the read,
	// so a pass proves it was never opened.
	if err := os.Chmod(filepath.Join(dir, traceFileName(readerT0.Format(traceFileDayLayout))), 0); err != nil {
		t.Fatal(err)
	}
	reader := &fileReader{dir: dir}
	// The window starts at r7, an hour into the newest day.
	filter := Filter{Since: readerT0.Add(49 * time.Hour)}
	requests, err := reader.Requests(context.Background(), filter)
	if err != nil {
		t.Fatalf("requests opened an older file: %v", err)
	}
	if got := requestIDs(requests.Items); !reflect.DeepEqual(got, []string{"r8", "r7"}) {
		t.Fatalf("items = %v, want [r8 r7]", got)
	}
	if _, err = reader.Sessions(context.Background(), filter); err != nil {
		t.Fatalf("sessions opened an older file: %v", err)
	}
	if _, err = reader.ToolCalls(context.Background(), filter); err != nil {
		t.Fatalf("tool calls opened an older file: %v", err)
	}
}

// A clock that moves back across midnight while a request runs writes its
// event into the previous day's file. The window must still find it.
func TestFileReaderFindsEventsWrittenBeforeAClockRollback(t *testing.T) {
	dir := t.TempDir()
	midnight := readerT0.Truncate(traceDay).AddDate(0, 0, 1)
	writeTraceDay(t, dir, readerT0.Format(traceFileDayLayout), []TraceEvent{
		readerEvent("r-old", "s", readerT0),
		readerEvent("r-rolled-back", "s", midnight.Add(30*time.Second)),
	}, "")
	requests, err := (&fileReader{dir: dir}).Requests(context.Background(), Filter{Since: midnight})
	if err != nil {
		t.Fatal(err)
	}
	if got := requestIDs(requests.Items); !reflect.DeepEqual(got, []string{"r-rolled-back"}) {
		t.Fatalf("items = %v, want [r-rolled-back]", got)
	}
}

func TestFileReaderReadsOnlyEventsInsideTheWindow(t *testing.T) {
	dir := t.TempDir()
	writeTraceDay(t, dir, readerT0.Format(traceFileDayLayout), toolCallJoinEvents(), "")
	reader := &fileReader{dir: dir}
	// r1, which made call_1 and call_err, started before the window.
	filter := Filter{Since: readerT0.Add(500 * time.Millisecond), SessionID: "sess-a"}

	requests, err := reader.Requests(context.Background(), filter)
	if err != nil {
		t.Fatal(err)
	}
	if got := requestIDs(requests.Items); !reflect.DeepEqual(got, []string{"r-failed", "r3", "r2"}) {
		t.Errorf("requests = %v, want [r-failed r3 r2]", got)
	}

	sessions, err := reader.Sessions(context.Background(), filter)
	if err != nil {
		t.Fatal(err)
	}
	if len(sessions.Items) != 1 {
		t.Fatalf("sessions = %+v, want sess-a only", sessions.Items)
	}
	got := sessions.Items[0]
	if !got.FirstStartedAt.Equal(readerT0.Add(time.Second)) || got.RequestCount != 3 || got.ToolCallCount != 1 {
		t.Errorf("sess-a = %+v, want first r2, 3 requests, 1 tool call", got)
	}

	toolCalls, err := reader.ToolCalls(context.Background(), filter)
	if err != nil {
		t.Fatal(err)
	}
	type rowKey struct {
		callID, callRequest, resultRequest string
		matched                            bool
	}
	var rows []rowKey
	for _, row := range toolCalls.Items {
		rows = append(rows, rowKey{row.CallID, row.CallRequestID, row.ResultRequestID, row.Matched})
	}
	// Without their call in the window, both results of call_1 are rows of their own.
	want := []rowKey{{"call_lost", "r-failed", "", false}, {"call_1", "", "r3", false}, {"call_1", "", "r2", false}, {"call_err", "", "r2", false}}
	if !reflect.DeepEqual(rows, want) {
		t.Errorf("tool calls = %+v\nwant %+v", rows, want)
	}
}

func TestPageCollectorHoldsAtMostTwiceAPage(t *testing.T) {
	const limit = 3
	at := func(t time.Time) time.Time { return t }
	collector := newPageCollector(limit, at, func(a, b time.Time) int { return b.Compare(a) })
	most := 0
	// Oldest first, the worst order: every row is newer than the page so far.
	for i := range 1000 {
		collector.add(readerT0.Add(time.Duration(i) * time.Second))
		most = max(most, len(collector.items))
	}
	// Two rows tie with the page's oldest row and both stay.
	collector.add(readerT0.Add(997 * time.Second))
	if most > 2*limit {
		t.Errorf("collector held %d rows, want at most %d", most, 2*limit)
	}
	page := collector.page()
	want := []time.Time{readerT0.Add(999 * time.Second), readerT0.Add(998 * time.Second), readerT0.Add(997 * time.Second), readerT0.Add(997 * time.Second)}
	if !reflect.DeepEqual(page.Items, want) || !page.NextBefore.Equal(want[2]) {
		t.Errorf("page = %v next %v, want %v next %v", page.Items, page.NextBefore, want, want[2])
	}
}

func TestFileReaderRequestsOrdersByStartNotWriteOrder(t *testing.T) {
	dir := t.TempDir()
	// A long stream that started first is written after a short request.
	long := readerEvent("long", "s", readerT0)
	long.LatencyMS = (10 * time.Minute).Milliseconds()
	writeTraceDay(t, dir, readerT0.Format(traceFileDayLayout), []TraceEvent{
		readerEvent("old", "s", readerT0.Add(-time.Hour)),
		readerEvent("short", "s", readerT0.Add(time.Minute)),
		long,
	}, "")
	page, err := (&fileReader{dir: dir}).Requests(context.Background(), Filter{Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	if got := requestIDs(page.Items); !reflect.DeepEqual(got, []string{"short"}) {
		t.Fatalf("items = %v, want [short]", got)
	}
}

func TestFileReaderRequestsPagesEventsWrittenLongAfterTheyFinished(t *testing.T) {
	dir := t.TempDir()
	b := readerEvent("B", "s", readerT0.Add(4*time.Minute))
	// A finished after a second but a retry held its record until after B was written.
	a := readerEvent("A", "s", readerT0.Add(-10*time.Minute))
	a.LatencyMS = time.Second.Milliseconds()
	c := readerEvent("C", "s", readerT0)
	c.LatencyMS = (6 * time.Minute).Milliseconds()
	writeTraceDay(t, dir, readerT0.Format(traceFileDayLayout), []TraceEvent{b, a, c}, "")

	var pages [][]string
	for _, page := range readAllPages(t, (&fileReader{dir: dir}).Requests, Filter{Limit: 1}) {
		pages = append(pages, requestIDs(page.Items))
	}
	want := [][]string{{"B"}, {"C"}, {"A"}, {}}
	if !reflect.DeepEqual(pages, want) {
		t.Fatalf("pages = %v, want %v", pages, want)
	}
}

func TestFileReaderSkipsMalformedAndPartialLines(t *testing.T) {
	dir := t.TempDir()
	day := readerT0.Format(traceFileDayLayout)
	writeTraceDay(t, dir, day, []TraceEvent{readerEvent("r1", "s", readerT0)}, "{not json\n")
	path := filepath.Join(dir, traceFileName(day))
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	line, _ := json.Marshal(readerEvent("r2", "s", readerT0.Add(time.Second)))
	// The last line has no newline yet: the sink is still writing it.
	data = append(append(data, line...), '\n')
	data = append(data, line[:len(line)/2]...)
	if err = os.WriteFile(path, data, traceFileMode); err != nil {
		t.Fatal(err)
	}
	page, err := (&fileReader{dir: dir}).Requests(context.Background(), Filter{})
	if err != nil {
		t.Fatal(err)
	}
	if got := requestIDs(page.Items); !reflect.DeepEqual(got, []string{"r2", "r1"}) {
		t.Fatalf("items = %v, want [r2 r1]", got)
	}
}

func TestFileReaderRequestsFilters(t *testing.T) {
	dir := t.TempDir()
	failed := readerEvent("failed", "s1", readerT0.Add(time.Second))
	failed.Failed, failed.StatusCode = true, 502
	other := readerEvent("other-key", "s1", readerT0.Add(2*time.Second))
	other.KeyName = "ci"
	writeTraceDay(t, dir, readerT0.Format(traceFileDayLayout), []TraceEvent{
		readerEvent("ok", "s1", readerT0), failed, other, readerEvent("s2", "s2", readerT0.Add(3*time.Second)),
	}, "")
	reader := &fileReader{dir: dir}
	for name, tc := range map[string]struct {
		filter Filter
		want   []string
	}{
		"errors":  {Filter{ErrorsOnly: true}, []string{"failed"}},
		"key":     {Filter{KeyName: "ci"}, []string{"other-key"}},
		"session": {Filter{SessionID: "s2"}, []string{"s2"}},
	} {
		page, err := reader.Requests(context.Background(), tc.filter)
		if err != nil {
			t.Fatal(err)
		}
		if got := requestIDs(page.Items); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: items = %v, want %v", name, got, tc.want)
		}
	}
}

func TestFileReaderSessionsAggregatePerSession(t *testing.T) {
	dir := t.TempDir()
	failed := readerEvent("a2", "sess-a", readerT0.Add(time.Minute), result("call_1"))
	failed.Failed = true
	ci := readerEvent("b1", "sess-b", readerT0.Add(2*time.Minute))
	ci.KeyName, ci.ClientApp = "ci", "codex"
	writeTraceDay(t, dir, readerT0.Format(traceFileDayLayout), []TraceEvent{
		readerEvent("a1", "sess-a", readerT0, call("call_1", "bash", `{}`), call("call_2", "bash", `{}`)),
		failed,
		ci,
		readerEvent("none", "", readerT0.Add(3*time.Minute)),
	}, "")
	page, err := (&fileReader{dir: dir}).Sessions(context.Background(), Filter{})
	if err != nil {
		t.Fatal(err)
	}
	want := []SessionSummary{
		{SessionID: "sess-b", KeyNames: []string{"ci"}, ClientApps: []string{"codex"}, FirstStartedAt: ci.StartedAt, LastStartedAt: ci.StartedAt, RequestCount: 1},
		{SessionID: "sess-a", KeyNames: []string{"laptop"}, ClientApps: []string{"claude-cli"}, FirstStartedAt: readerT0, LastStartedAt: failed.StartedAt,
			RequestCount: 2, ErrorCount: 1, ToolCallCount: 2},
	}
	if !reflect.DeepEqual(page.Items, want) {
		t.Fatalf("sessions = %+v\nwant %+v", page.Items, want)
	}
	errorsOnly, err := (&fileReader{dir: dir}).Sessions(context.Background(), Filter{ErrorsOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(errorsOnly.Items) != 1 || errorsOnly.Items[0].SessionID != "sess-a" {
		t.Fatalf("errors-only sessions = %+v, want sess-a", errorsOnly.Items)
	}
}

// toolCallJoinEvents covers every join rule. Results are written before
// their calls in one case, as happens when the call's event is still queued.
func toolCallJoinEvents() []TraceEvent {
	errResult := result("call_err")
	errResult.IsError = true
	failedCall := readerEvent("r-failed", "sess-a", readerT0.Add(5*time.Second), call("call_lost", "bash", `{"cmd":"x"}`))
	failedCall.Failed = true
	return []TraceEvent{
		readerEvent("r1", "sess-a", readerT0, call("call_1", "read_file", `{"path":"a.go"}`), call("call_err", "bash", `{"cmd":"false"}`)),
		readerEvent("r2", "sess-a", readerT0.Add(time.Second), result("call_1"), errResult),
		// A retried request resends the same result; only the earliest joins.
		readerEvent("r3", "sess-a", readerT0.Add(2*time.Second), result("call_1")),
		// The same call id in another session stays apart.
		readerEvent("r4", "sess-b", readerT0.Add(3*time.Second), result("call_1")),
		// Without a session id nothing matches, not even each other.
		readerEvent("r5", "", readerT0.Add(4*time.Second), call("call_x", "grep", `{}`), result("call_x")),
		failedCall,
	}
}

func TestFileReaderToolCallsJoinCallsToResults(t *testing.T) {
	dir := t.TempDir()
	writeTraceDay(t, dir, readerT0.Format(traceFileDayLayout), toolCallJoinEvents(), "")
	page, err := (&fileReader{dir: dir}).ToolCalls(context.Background(), Filter{})
	if err != nil {
		t.Fatal(err)
	}
	at := func(d time.Duration) *time.Time { v := readerT0.Add(d); return &v }
	want := []ToolCallRow{
		{SessionID: "sess-a", CallID: "call_lost", Name: "bash", Arguments: `{"cmd":"x"}`, CallRequestID: "r-failed", CallStartedAt: at(5 * time.Second)},
		{CallID: "call_x", Name: "grep", Arguments: `{}`, CallRequestID: "r5", CallStartedAt: at(4 * time.Second)},
		{CallID: "call_x", ResultRequestID: "r5", ResultStartedAt: at(4 * time.Second)},
		{SessionID: "sess-b", CallID: "call_1", ResultRequestID: "r4", ResultStartedAt: at(3 * time.Second)},
		{SessionID: "sess-a", CallID: "call_1", Name: "read_file", Arguments: `{"path":"a.go"}`, CallRequestID: "r1", CallStartedAt: at(0),
			ResultRequestID: "r2", ResultStartedAt: at(time.Second), Matched: true},
		{SessionID: "sess-a", CallID: "call_err", Name: "bash", Arguments: `{"cmd":"false"}`, CallRequestID: "r1", CallStartedAt: at(0),
			ResultRequestID: "r2", ResultStartedAt: at(time.Second), IsError: true, Matched: true},
	}
	if !reflect.DeepEqual(page.Items, want) {
		t.Fatalf("rows:\n%s\nwant:\n%s", mustJSON(t, page.Items), mustJSON(t, want))
	}

	errorsOnly, err := (&fileReader{dir: dir}).ToolCalls(context.Background(), Filter{ErrorsOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, row := range errorsOnly.Items {
		got = append(got, row.CallID)
	}
	if !reflect.DeepEqual(got, []string{"call_lost", "call_err"}) {
		t.Fatalf("errors-only rows = %v, want the failed request's call and the error result", got)
	}
}

func TestFileReaderToolCallsPageKeepsOneRequestsCallsTogether(t *testing.T) {
	dir := t.TempDir()
	writeTraceDay(t, dir, readerT0.Format(traceFileDayLayout), toolCallJoinEvents(), "")
	reader := &fileReader{dir: dir}
	// Limit 5 ends on r1's first call; the page must take r1's second call too.
	page, err := reader.ToolCalls(context.Background(), Filter{Limit: 5})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 6 || !page.NextBefore.Equal(readerT0) {
		t.Fatalf("page = %d rows, next %v; want both r1 calls and next before %v", len(page.Items), page.NextBefore, readerT0)
	}
	next, err := reader.ToolCalls(context.Background(), Filter{Limit: 5, Before: page.NextBefore})
	if err != nil {
		t.Fatal(err)
	}
	if len(next.Items) != 0 || !next.NextBefore.IsZero() {
		t.Fatalf("next page = %+v, want empty last page", next)
	}
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}
