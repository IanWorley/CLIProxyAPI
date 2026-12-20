package trace

import (
	"context"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	coreusage "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
)

const (
	claudeToolResultRequest = `{"messages":[{"role":"assistant","content":[{"type":"tool_use","id":"call_prev","name":"ls","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"call_prev","content":"a"}]}]}`
	claudeToolUseResponse   = `{"type":"message","content":[{"type":"tool_use","id":"call_next","name":"cat","input":{"path":"a"}}]}`
)

var claudeTurnToolCalls = []ToolCall{result("call_prev"), call("call_next", "cat", `{"path":"a"}`)}

// useQueue makes an undrained queue active so tests read emitted events from it.
func useQueue(t *testing.T) *queue {
	t.Helper()
	q := newQueue(&collectingSink{}, queueCapacity, time.Now)
	if !active.CompareAndSwap(nil, q) {
		t.Fatal("another trace queue is already active")
	}
	t.Cleanup(func() { active.Store(nil) })
	return q
}

func emitted(q *queue) []TraceEvent {
	var events []TraceEvent
	for {
		select {
		case event := <-q.events:
			events = append(events, event)
		default:
			return events
		}
	}
}

func beginClaudeTurn() context.Context {
	ctx := BeginCapture(context.Background(), "claude", "claude", []byte(claudeToolResultRequest))
	ObserveResponse(ctx, []byte(claudeToolUseResponse))
	return ctx
}

func TestCaptureEmitsOnceWhenRecordArrivesFirst(t *testing.T) {
	q := useQueue(t)
	ctx := beginClaudeTurn()
	plugin := usagePlugin{queue: q}

	plugin.HandleUsage(ctx, coreusage.Record{RequestID: "r1"})
	if got := emitted(q); len(got) != 0 {
		t.Fatalf("emitted %d events before the response finished", len(got))
	}
	FinishCapture(ctx)
	FinishCapture(ctx)

	got := emitted(q)
	if len(got) != 1 || got[0].RequestID != "r1" || !sameToolCalls(got[0].ToolCalls, claudeTurnToolCalls) {
		t.Fatalf("events = %+v, want one r1 event with the turn's tool calls", got)
	}
	if got[0].ClientProtocol != ClientProtocolClaude {
		t.Fatalf("protocol = %q", got[0].ClientProtocol)
	}
}

func TestCaptureEmitsOnceWhenResponseFinishesFirst(t *testing.T) {
	q := useQueue(t)
	ctx := beginClaudeTurn()
	FinishCapture(ctx)
	if got := emitted(q); len(got) != 0 {
		t.Fatalf("emitted %d events without a Record", len(got))
	}

	usagePlugin{queue: q}.HandleUsage(ctx, coreusage.Record{RequestID: "r1"})
	got := emitted(q)
	if len(got) != 1 || !sameToolCalls(got[0].ToolCalls, claudeTurnToolCalls) {
		t.Fatalf("events = %+v, want one event with the turn's tool calls", got)
	}
}

func TestCaptureAttachesToolCallsToTheSuccessfulRetry(t *testing.T) {
	q := useQueue(t)
	ctx := beginClaudeTurn()
	plugin := usagePlugin{queue: q}

	plugin.HandleUsage(ctx, coreusage.Record{RequestID: "attempt-1", Failed: true, Fail: coreusage.Failure{StatusCode: http.StatusTooManyRequests}})
	plugin.HandleUsage(ctx, coreusage.Record{RequestID: "attempt-2"})
	FinishCapture(ctx)
	// A later successful Record (e.g. a side-model record) gets no second copy.
	plugin.HandleUsage(ctx, coreusage.Record{RequestID: "late"})

	got := emitted(q)
	if len(got) != 3 {
		t.Fatalf("emitted %d events, want 3", len(got))
	}
	byID := map[string]TraceEvent{}
	for _, event := range got {
		byID[event.RequestID] = event
	}
	failed := byID["attempt-1"]
	if !failed.Failed || failed.StatusCode != http.StatusTooManyRequests || len(failed.ToolCalls) != 0 {
		t.Fatalf("failed attempt = %+v, want failed 429 with no tool calls", failed)
	}
	if !sameToolCalls(byID["attempt-2"].ToolCalls, claudeTurnToolCalls) {
		t.Fatalf("successful attempt tool calls = %+v", byID["attempt-2"].ToolCalls)
	}
	if len(byID["late"].ToolCalls) != 0 {
		t.Fatalf("late record repeated tool calls: %+v", byID["late"].ToolCalls)
	}
}

// failedRecord is what an executor's usage reporter publishes when an
// upstream attempt fails.
func failedRecord(requestID string, status int) coreusage.Record {
	return coreusage.Record{RequestID: requestID, Failed: true, Fail: coreusage.Failure{StatusCode: status, Body: "upstream error"}}
}

func TestCaptureAttachesToolCallsToTheLastFailedRecordWhenNoneSucceed(t *testing.T) {
	for _, finishFirst := range []bool{false, true} {
		name := map[bool]string{false: "records first", true: "finish first"}[finishFirst]
		t.Run(name, func(t *testing.T) {
			q := useQueue(t)
			ctx := beginClaudeTurn()
			plugin := usagePlugin{queue: q}
			if finishFirst {
				FinishCapture(ctx)
			}
			plugin.HandleUsage(ctx, failedRecord("attempt-1", http.StatusTooManyRequests))
			if !finishFirst {
				plugin.HandleUsage(ctx, failedRecord("attempt-2", http.StatusBadGateway))
				if got := emitted(q); len(got) != 0 {
					t.Fatalf("emitted %d failed records before the response finished", len(got))
				}
				FinishCapture(ctx)
			}

			got := emitted(q)
			withTools := 0
			for _, event := range got {
				if len(event.ToolCalls) > 0 {
					withTools++
					if !sameToolCalls(event.ToolCalls, claudeTurnToolCalls) {
						t.Fatalf("tool calls = %+v, want the turn's", event.ToolCalls)
					}
				}
			}
			last := got[len(got)-1]
			if withTools != 1 || len(last.ToolCalls) == 0 {
				t.Fatalf("events = %+v, want the turn's tool calls on the last failed record only", got)
			}
		})
	}
}

// A stream that sent a tool call and then broke off: the executor reports the
// incomplete stream as a failure, and the call must still be recorded.
func TestCaptureKeepsCallsOfAnIncompleteStream(t *testing.T) {
	q := useQueue(t)
	ctx := BeginCapture(context.Background(), "openai", "openai", []byte(`{"messages":[{"role":"user","content":"hi"}]}`))
	ObserveResponse(ctx, []byte(`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_sent","function":{"name":"f","arguments":"{}"}}]}}]}`))
	usagePlugin{queue: q}.HandleUsage(ctx, failedRecord("r1", http.StatusBadGateway))
	FinishCapture(ctx)

	got := emitted(q)
	if len(got) != 1 || !got[0].Failed || !sameToolCalls(got[0].ToolCalls, []ToolCall{call("call_sent", "f", `{}`)}) {
		t.Fatalf("events = %+v, want one failed event carrying call_sent", got)
	}
}

func TestCaptureReleasesPendingRecordWhenClientDisconnects(t *testing.T) {
	q := useQueue(t)
	// A stream that sent part of a call before the client went away.
	ctx := BeginCapture(context.Background(), "openai", "openai", []byte(`{"messages":[{"role":"user","content":"hi"}]}`))
	ObserveResponse(ctx, []byte(`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_cut","function":{"name":"f","arguments":"{\"a\""}}]}}]}`))
	usagePlugin{queue: q}.HandleUsage(ctx, coreusage.Record{RequestID: "r1"})

	// The request lifecycle ends on disconnect and finishes the capture.
	FinishCapture(ctx)

	if got := emitted(q); len(got) != 1 {
		t.Fatalf("emitted %d events after disconnect, want 1", len(got))
	}
	if c := captureFrom(ctx); len(c.pending) != 0 || c.response != nil {
		t.Fatalf("capture kept %d pending records and reader=%v after the lifecycle ended", len(c.pending), c.response != nil)
	}
}

func TestRecordWithoutCaptureStillEmits(t *testing.T) {
	q := useQueue(t)
	usagePlugin{queue: q}.HandleUsage(context.Background(), coreusage.Record{RequestID: "uncaptured"})
	got := emitted(q)
	if len(got) != 1 || got[0].ClientProtocol != "" || len(got[0].ToolCalls) != 0 {
		t.Fatalf("events = %+v, want one event with no protocol or tool calls", got)
	}
}

func TestNestedUnknownProtocolDoesNotJoinOuterCapture(t *testing.T) {
	q := useQueue(t)
	outer := beginClaudeTurn()
	inner := BeginCapture(outer, "openai-image", "openai-image", nil)
	usagePlugin{queue: q}.HandleUsage(inner, coreusage.Record{RequestID: "inner"})
	got := emitted(q)
	if len(got) != 1 || got[0].ClientProtocol != "" || len(got[0].ToolCalls) != 0 {
		t.Fatalf("inner events = %+v, want one uncaptured event", got)
	}
}

func TestHooksAreFreeWhenTracesAreOff(t *testing.T) {
	if active.Load() != nil {
		t.Fatal("traces unexpectedly active")
	}
	ctx := context.Background()
	body := []byte(claudeToolResultRequest)
	chunk := []byte(claudeToolUseResponse)
	allocs := testing.AllocsPerRun(100, func() {
		traced := BeginCapture(ctx, "claude", "claude", body)
		ObserveResponse(traced, chunk)
		FinishCapture(traced)
	})
	if allocs != 0 {
		t.Fatalf("disabled hooks allocated %v times per request", allocs)
	}
	if BeginCapture(ctx, "claude", "claude", body) != ctx {
		t.Fatal("disabled BeginCapture changed the context")
	}
}

func BenchmarkHooksDisabled(b *testing.B) {
	ctx := context.Background()
	body := []byte(claudeToolResultRequest)
	chunk := []byte(claudeToolUseResponse)
	b.ReportAllocs()
	for b.Loop() {
		traced := BeginCapture(ctx, "claude", "claude", body)
		ObserveResponse(traced, chunk)
		FinishCapture(traced)
	}
}

func TestEventFromRecordMapping(t *testing.T) {
	startedAt := time.Date(2026, 12, 19, 18, 0, 0, 0, time.FixedZone("CDT", -5*60*60))
	ctx := logging.WithClientRequestMetadata(context.Background(), logging.ClientRequestMetadata{UserAgent: "claude-cli/1.0.83 (external, cli)"})
	record := coreusage.Record{
		RequestID: "r1", SessionID: "header:0193B3B3-44C5-42F7-8338-D1D8CEEA7023", ParentSessionID: "6dfab805-7885-4fc9-9323-99ee615ec998", KeyName: "laptop", Provider: "openai-compatibility",
		Model: "gpt-6-luna", Alias: "sonnet", ResponseModel: "gpt-6-luna-2026-11",
		Detail:  coreusage.Detail{InputTokens: 10, OutputTokens: 5, CachedTokens: 2, ReasoningTokens: 3},
		Latency: 1500 * time.Millisecond, TTFT: 250 * time.Millisecond, RequestedAt: startedAt,
	}
	event := eventFromRecord(ctx, record, ClientProtocolClaude)
	want := TraceEvent{
		RequestID: "r1", SessionID: "0193b3b3-44c5-42f7-8338-d1d8ceea7023", ParentSessionID: "6dfab805-7885-4fc9-9323-99ee615ec998", KeyName: "laptop", ClientApp: "claude-cli",
		ClientProtocol: ClientProtocolClaude, RequestedModel: "sonnet", ServedModel: "gpt-6-luna-2026-11",
		Provider: "openai-compatibility", StatusCode: http.StatusOK, InputTokens: 10, OutputTokens: 5, CachedTokens: 2,
		ReasoningTokens: 3, LatencyMS: 1500, TTFTMS: 250, StartedAt: startedAt.UTC(), ToolCalls: []ToolCall{},
	}
	if !equalEvents(event, want) {
		t.Fatalf("event = %+v\nwant  %+v", event, want)
	}

	fallback := eventFromRecord(context.Background(), coreusage.Record{Model: "routed", Failed: true}, "")
	if fallback.RequestedModel != "routed" || fallback.ServedModel != "routed" {
		t.Fatalf("model fallback = %q/%q, want routed/routed", fallback.RequestedModel, fallback.ServedModel)
	}
	if !fallback.Failed || fallback.StatusCode != 0 {
		t.Fatalf("failure with unknown status = failed:%v status:%d, want true/0", fallback.Failed, fallback.StatusCode)
	}
}

func equalEvents(a, b TraceEvent) bool {
	toolCallsEqual := sameToolCalls(a.ToolCalls, b.ToolCalls)
	a.ToolCalls, b.ToolCalls = nil, nil
	startedEqual := a.StartedAt.Equal(b.StartedAt)
	a.StartedAt, b.StartedAt = time.Time{}, time.Time{}
	return toolCallsEqual && startedEqual && reflect.DeepEqual(a, b)
}

func TestClientAppFromUserAgent(t *testing.T) {
	long := "a"
	for len(long) <= maxClientAppBytes {
		long += long
	}
	for userAgent, want := range map[string]string{
		"claude-cli/1.0.83 (external, cli)":        "claude-cli",
		"codex_cli_rs/0.77.0 (Mac OS 26.1; arm64)": "codex_cli_rs",
		"curl/8.7.1":              "curl",
		"  python-requests/2.32 ": "python-requests",
		"Bare":                    "Bare",
		"":                        "",
		long + "/1.0":             long[:maxClientAppBytes],
	} {
		if got := clientAppFromUserAgent(userAgent); got != want {
			t.Errorf("clientAppFromUserAgent(%q) = %q, want %q", userAgent, got, want)
		}
	}
}

func BenchmarkCaptureEnabled(b *testing.B) {
	q := newQueue(&collectingSink{}, queueCapacity, time.Now)
	active.Store(q)
	b.Cleanup(func() { active.Store(nil) })
	plugin := usagePlugin{queue: q}
	body := []byte(claudeToolResultRequest)
	chunk := []byte(claudeToolUseResponse)
	b.ReportAllocs()
	for b.Loop() {
		ctx := BeginCapture(context.Background(), "claude", "claude", body)
		ObserveResponse(ctx, chunk)
		plugin.HandleUsage(ctx, coreusage.Record{RequestID: "r"})
		FinishCapture(ctx)
		<-q.events
	}
}

// An SDK or plugin execution may enter in one protocol and answer in another:
// results come from the request in the entry protocol, calls from the
// response in the exit protocol.
func TestCaptureReadsTheResponseInItsOwnProtocol(t *testing.T) {
	q := useQueue(t)
	openAIToolResultRequest := `{"messages":[{"role":"assistant","tool_calls":[{"id":"call_prev"}]},{"role":"tool","tool_call_id":"call_prev"}]}`
	ctx := BeginCapture(context.Background(), "openai", "claude", []byte(openAIToolResultRequest))
	ObserveResponse(ctx, []byte(claudeToolUseResponse))
	usagePlugin{queue: q}.HandleUsage(ctx, coreusage.Record{RequestID: "r1"})
	FinishCapture(ctx)

	got := emitted(q)
	if len(got) != 1 || !sameToolCalls(got[0].ToolCalls, claudeTurnToolCalls) {
		t.Fatalf("events = %+v, want one event with the OpenAI result and the Claude call", got)
	}
	if got[0].ClientProtocol != ClientProtocolOpenAIChat {
		t.Fatalf("protocol = %q, want the entry protocol", got[0].ClientProtocol)
	}
}
