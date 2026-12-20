package trace

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

const testDSNEnv = "TRACE_PG_UNIT_TEST_DSN"

func TestNewPostgresSinkDisabledReturnsNoSink(t *testing.T) {
	sink, err := newPostgresSink(config.TracePostgresSinkConfig{Enabled: false, DSNEnv: testDSNEnv})
	if sink != nil || err != nil {
		t.Fatalf("disabled sink = (%v, %v), want (nil, nil)", sink, err)
	}
}

func TestNewPostgresSinkRejectsEmptyDSNEnv(t *testing.T) {
	_, err := newPostgresSink(config.TracePostgresSinkConfig{Enabled: true})
	if err == nil || !strings.Contains(err.Error(), "dsn-env") {
		t.Fatalf("error = %v, want one naming dsn-env", err)
	}
}

func TestNewPostgresSinkRejectsUnsetOrEmptyVariable(t *testing.T) {
	t.Setenv(testDSNEnv, "")
	_, err := newPostgresSink(config.TracePostgresSinkConfig{Enabled: true, DSNEnv: testDSNEnv})
	if err == nil || !strings.Contains(err.Error(), testDSNEnv) {
		t.Fatalf("error = %v, want one naming %s", err, testDSNEnv)
	}
}

func TestNewPostgresSinkInvalidDSNErrorOmitsValue(t *testing.T) {
	const secret = "s3cr3t-password"
	t.Setenv(testDSNEnv, "postgres://user:"+secret+"@host:notaport/db")
	_, err := newPostgresSink(config.TracePostgresSinkConfig{Enabled: true, DSNEnv: testDSNEnv})
	if err == nil {
		t.Fatal("invalid DSN was accepted")
	}
	if !strings.Contains(err.Error(), testDSNEnv) {
		t.Fatalf("error = %v, want one naming %s", err, testDSNEnv)
	}
	if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "host") {
		t.Fatalf("error %q leaks the DSN", err)
	}
}

func TestPostgresPoolConfigSetsNoTimeoutOfItsOwn(t *testing.T) {
	t.Setenv(testDSNEnv, "postgres://user@localhost/db")
	poolConfig, err := postgresPoolConfig(testDSNEnv)
	if err != nil {
		t.Fatal(err)
	}
	if got := poolConfig.ConnConfig.ConnectTimeout; got != 0 {
		t.Fatalf("connect timeout = %v, want 0 (only the DSN may set one)", got)
	}
}

func TestTraceEventRowFollowsInsertColumns(t *testing.T) {
	startedAt := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	event := TraceEvent{
		RequestID: "req", SessionID: "sess", ParentSessionID: "parent", KeyName: "key",
		ClientApp: "app", ClientProtocol: ClientProtocolClaude, RequestedModel: "requested",
		ServedModel: "served", Provider: "provider", StatusCode: 429, Failed: true,
		InputTokens: 1, OutputTokens: 2, CachedTokens: 3, ReasoningTokens: 4,
		LatencyMS: 5, TTFTMS: 6, StartedAt: startedAt,
	}
	want := []any{
		"req", "sess", "parent", "key", "app", "claude", "requested", "served", "provider",
		429, true, int64(1), int64(2), int64(3), int64(4), int64(5), int64(6), startedAt,
	}
	if got := traceEventRow(event); !reflect.DeepEqual(got, want) {
		t.Fatalf("row = %#v\nwant %#v", got, want)
	}
}

func TestTraceToolCallRowCarriesSessionAndNullsEmptyIDs(t *testing.T) {
	call := ToolCall{Kind: ToolCallKindResult, CallID: "call_1", Name: "read", Arguments: "{}", Truncated: true, IsError: true}
	want := []any{
		"req", 2, pgtype.Text{String: "sess", Valid: true}, "result",
		pgtype.Text{String: "call_1", Valid: true}, "read", "{}", true, true,
	}
	if got := traceToolCallRow(TraceEvent{RequestID: "req", SessionID: "sess"}, 2, call); !reflect.DeepEqual(got, want) {
		t.Fatalf("row = %#v\nwant %#v", got, want)
	}

	unmatched := traceToolCallRow(TraceEvent{RequestID: "req"}, 0, ToolCall{Kind: ToolCallKindCall})
	if session, callID := unmatched[2].(pgtype.Text), unmatched[4].(pgtype.Text); session.Valid || callID.Valid {
		t.Fatalf("empty ids stored as session=%v call_id=%v, want NULL", session, callID)
	}
}

func TestRetentionCutoffUsesInjectedClock(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	maxAge, err := maxAgeFromDays(7)
	if err != nil {
		t.Fatal(err)
	}
	sink := &postgresSink{nowFunc: func() time.Time { return now }, maxAge: maxAge}
	if got, want := sink.retentionCutoff(), time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC); !got.Equal(want) {
		t.Fatalf("cutoff = %v, want %v", got, want)
	}
}

func TestMaxAgeFromDaysKeepsForeverWhenNotPositive(t *testing.T) {
	for _, days := range []int{0, -1} {
		if got, err := maxAgeFromDays(days); err != nil || got != 0 {
			t.Fatalf("maxAgeFromDays(%d) = (%v, %v), want (0, nil)", days, got, err)
		}
	}
}

func TestMaxAgeFromDaysRejectsOverflow(t *testing.T) {
	if got, err := maxAgeFromDays(int(maxRetentionDays)); err != nil || got <= 0 {
		t.Fatalf("maxAgeFromDays(max) = (%v, %v), want a positive age", got, err)
	}
	if _, err := maxAgeFromDays(int(maxRetentionDays) + 1); err == nil {
		t.Fatal("maxAgeFromDays(max+1) succeeded, want an error instead of a negative age")
	}
}
