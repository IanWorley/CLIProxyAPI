package trace

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// integrationDSNEnv names a DSN for a disposable Postgres. The tests skip
// without it so `go test ./...` passes with no database. Each test works in
// its own schema and drops only that schema.
const integrationDSNEnv = "TRACE_PG_TEST_DSN"

const (
	perfEventCount        = 1000
	perfBatchSize         = 100
	perfToolCallsPerEvent = 2
	// perfRequestsPerSecond is the load at which a batch must insert faster
	// than the queue refills it.
	perfRequestsPerSecond = 100
)

// openIntegrationSink opens a sink whose tables live in a fresh schema.
func openIntegrationSink(t *testing.T) (*postgresSink, *pgxpool.Config) {
	t.Helper()
	if os.Getenv(integrationDSNEnv) == "" {
		t.Skipf("%s is not set", integrationDSNEnv)
	}
	ctx := context.Background()
	baseConfig, err := postgresPoolConfig(integrationDSNEnv)
	if err != nil {
		t.Fatal(err)
	}
	schema := fmt.Sprintf("trace_test_%d", time.Now().UnixNano())
	admin, err := pgx.ConnectConfig(ctx, baseConfig.ConnConfig)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, errDrop := admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); errDrop != nil {
			t.Errorf("drop test schema: %v", errDrop)
		}
		if errClose := admin.Close(ctx); errClose != nil {
			t.Errorf("close admin connection: %v", errClose)
		}
	})
	baseConfig.ConnConfig.RuntimeParams["search_path"] = schema
	sink, err := openPostgresSink(ctx, baseConfig.Copy())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sink.Close() })
	return sink, baseConfig
}

func integrationEvent(requestID, sessionID string, startedAt time.Time, calls ...ToolCall) TraceEvent {
	return TraceEvent{
		RequestID: requestID, SessionID: sessionID, KeyName: "team-a", ClientApp: "claude-cli",
		ClientProtocol: ClientProtocolClaude, RequestedModel: "claude-sonnet", ServedModel: "gpt-5",
		Provider: "openai", StatusCode: 200, InputTokens: 120, OutputTokens: 40, CachedTokens: 10,
		ReasoningTokens: 5, LatencyMS: 900, TTFTMS: 150, StartedAt: startedAt, ToolCalls: calls,
	}
}

func countRows(t *testing.T, sink *postgresSink, table string) int {
	t.Helper()
	var count int
	if err := sink.pool.QueryRow(context.Background(), "SELECT count(*) FROM "+table).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

// logQuery prints a query's rows so the test output doubles as evidence.
func logQuery(t *testing.T, sink *postgresSink, query string) {
	t.Helper()
	rows, err := sink.pool.Query(context.Background(), query)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var header []string
	for _, field := range rows.FieldDescriptions() {
		header = append(header, field.Name)
	}
	lines := []string{strings.Join(header, " | ")}
	for rows.Next() {
		values, errValues := rows.Values()
		if errValues != nil {
			t.Fatal(errValues)
		}
		cells := make([]string, len(values))
		for i, value := range values {
			cells[i] = fmt.Sprint(value)
		}
		lines = append(lines, strings.Join(cells, " | "))
	}
	if errRows := rows.Err(); errRows != nil {
		t.Fatal(errRows)
	}
	t.Logf("%s\n%s", query, strings.Join(lines, "\n"))
}

func TestPostgresSinkIntegrationSchemaIsIdempotent(t *testing.T) {
	_, poolConfig := openIntegrationSink(t)
	again, err := openPostgresSink(context.Background(), poolConfig.Copy())
	if err != nil {
		t.Fatalf("second schema creation failed: %v", err)
	}
	if errClose := again.Close(); errClose != nil {
		t.Fatal(errClose)
	}
}

func TestPostgresSinkIntegrationWriteStoresEventsOnce(t *testing.T) {
	sink, _ := openIntegrationSink(t)
	ctx := context.Background()
	startedAt := time.Date(2026, 12, 20, 9, 30, 0, 0, time.UTC)
	call := ToolCall{Kind: ToolCallKindCall, CallID: "call_1", Name: "read_file", Arguments: `{"path":"a.go"}`}
	result := ToolCall{Kind: ToolCallKindResult, CallID: "call_1", IsError: true}
	batch := []TraceEvent{
		integrationEvent("req-1", "sess-a", startedAt, call),
		integrationEvent("req-2", "sess-a", startedAt.Add(time.Second), result),
		// Same call id in another session, and a call with no session: neither may pair with sess-a.
		integrationEvent("req-3", "sess-b", startedAt.Add(2*time.Second), result),
		integrationEvent("req-4", "", startedAt.Add(3*time.Second), call),
	}
	if err := sink.Write(ctx, batch); err != nil {
		t.Fatal(err)
	}
	// A retried batch overlapping the first must add only the new event.
	retry := []TraceEvent{batch[0], integrationEvent("req-5", "sess-c", startedAt.Add(4*time.Second))}
	if err := sink.Write(ctx, retry); err != nil {
		t.Fatal(err)
	}
	if got := countRows(t, sink, traceEventsTable); got != 5 {
		t.Fatalf("trace_events rows = %d, want 5", got)
	}
	if got := countRows(t, sink, traceToolCallsTable); got != 4 {
		t.Fatalf("trace_tool_calls rows = %d, want 4", got)
	}

	var got TraceEvent
	var protocol string
	err := sink.pool.QueryRow(ctx, `SELECT request_id, session_id, parent_session_id, key_name, client_app,
		client_protocol, requested_model, served_model, provider, status_code, failed, input_tokens,
		output_tokens, cached_tokens, reasoning_tokens, latency_ms, ttft_ms, started_at
		FROM trace_events WHERE request_id = 'req-1'`).Scan(
		&got.RequestID, &got.SessionID, &got.ParentSessionID, &got.KeyName, &got.ClientApp,
		&protocol, &got.RequestedModel, &got.ServedModel, &got.Provider, &got.StatusCode, &got.Failed,
		&got.InputTokens, &got.OutputTokens, &got.CachedTokens, &got.ReasoningTokens,
		&got.LatencyMS, &got.TTFTMS, &got.StartedAt)
	if err != nil {
		t.Fatal(err)
	}
	got.ClientProtocol = ClientProtocol(protocol)
	want := batch[0]
	want.ToolCalls = nil
	if !got.StartedAt.Equal(want.StartedAt) {
		t.Fatalf("started_at = %v, want %v", got.StartedAt, want.StartedAt)
	}
	got.StartedAt = want.StartedAt
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("stored event = %+v\nwant %+v", got, want)
	}

	var pairs int
	if err = sink.pool.QueryRow(ctx, `SELECT count(*) FROM trace_tool_calls c
		JOIN trace_tool_calls r ON r.session_id = c.session_id AND r.call_id = c.call_id
		WHERE c.kind = 'call' AND r.kind = 'result'`).Scan(&pairs); err != nil {
		t.Fatal(err)
	}
	if pairs != 1 {
		t.Fatalf("call/result pairs = %d, want only the sess-a pair", pairs)
	}

	logQuery(t, sink, `SELECT request_id, session_id, key_name, client_protocol, served_model, status_code,
		input_tokens, latency_ms, ttft_ms, started_at FROM trace_events ORDER BY started_at`)
	logQuery(t, sink, `SELECT request_id, ordinal, session_id, kind, call_id, name, arguments, truncated, is_error
		FROM trace_tool_calls ORDER BY request_id, ordinal`)
	logQuery(t, sink, `SELECT c.session_id, c.call_id, c.name, c.arguments, r.request_id AS result_request, r.is_error
		FROM trace_tool_calls c JOIN trace_tool_calls r ON r.session_id = c.session_id AND r.call_id = c.call_id
		WHERE c.kind = 'call' AND r.kind = 'result'`)
}

func TestPostgresSinkIntegrationRetentionDeletesExpiredEvents(t *testing.T) {
	sink, _ := openIntegrationSink(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	sink.nowFunc = func() time.Time { return now }
	maxAge, errAge := maxAgeFromDays(7)
	if errAge != nil {
		t.Fatal(errAge)
	}
	sink.maxAge = maxAge
	cutoff := sink.retentionCutoff()
	call := ToolCall{Kind: ToolCallKindCall, CallID: "call_old", Name: "bash"}
	if err := sink.Write(ctx, []TraceEvent{
		integrationEvent("req-old", "sess", cutoff.Add(-time.Minute), call),
		integrationEvent("req-new", "sess", cutoff.Add(time.Minute)),
	}); err != nil {
		t.Fatal(err)
	}

	deleted, err := sink.deleteExpired(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 1 {
		t.Fatalf("deleted %d events, want 1", deleted)
	}
	logQuery(t, sink, "SELECT request_id, started_at FROM trace_events")
	var remaining string
	if err = sink.pool.QueryRow(ctx, "SELECT request_id FROM trace_events").Scan(&remaining); err != nil || remaining != "req-new" {
		t.Fatalf("remaining event = %q (%v), want req-new", remaining, err)
	}
	if got := countRows(t, sink, traceToolCallsTable); got != 0 {
		t.Fatalf("tool calls of the deleted event remain: %d rows", got)
	}

	// Close must stop the retention goroutine rather than wait an interval.
	sink.startRetention()
	if errClose := sink.Close(); errClose != nil {
		t.Fatal(errClose)
	}
}

func TestPostgresSinkIntegrationBatchKeepsUpWithQueue(t *testing.T) {
	sink, _ := openIntegrationSink(t)
	ctx := context.Background()
	fillTime := time.Duration(perfBatchSize) * time.Second / perfRequestsPerSecond
	startedAt := time.Now()

	var slowest, total time.Duration
	for start := 0; start < perfEventCount; start += perfBatchSize {
		batch := make([]TraceEvent, 0, perfBatchSize)
		for i := start; i < start+perfBatchSize; i++ {
			calls := make([]ToolCall, perfToolCallsPerEvent)
			for c := range calls {
				calls[c] = ToolCall{Kind: ToolCallKindCall, CallID: fmt.Sprintf("call_%d", c), Name: "read_file", Arguments: `{"path":"main.go"}`}
			}
			batch = append(batch, integrationEvent(fmt.Sprintf("perf-%d", i), fmt.Sprintf("sess-%d", i%10), startedAt, calls...))
		}
		begin := time.Now()
		if err := sink.Write(ctx, batch); err != nil {
			t.Fatal(err)
		}
		elapsed := time.Since(begin)
		total += elapsed
		slowest = max(slowest, elapsed)
	}

	if got := countRows(t, sink, traceToolCallsTable); got != perfEventCount*perfToolCallsPerEvent {
		t.Fatalf("tool call rows = %d, want %d", got, perfEventCount*perfToolCallsPerEvent)
	}
	batches := perfEventCount / perfBatchSize
	t.Logf("%d events (%d tool calls each) in %d batches of %d: %.0f events/s, mean batch %v, slowest batch %v, budget %v",
		perfEventCount, perfToolCallsPerEvent, batches, perfBatchSize,
		float64(perfEventCount)/total.Seconds(), total/time.Duration(batches), slowest, fillTime)
	if slowest > fillTime {
		t.Fatalf("slowest batch took %v, longer than the %v the queue takes to fill it at %d req/s", slowest, fillTime, perfRequestsPerSecond)
	}
}
