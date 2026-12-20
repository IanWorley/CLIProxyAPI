package trace

import (
	"context"
	_ "embed"
	"fmt"
	"math"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	log "github.com/sirupsen/logrus"
)

//go:embed postgres_schema.sql
var postgresSchemaSQL string

const (
	traceEventsTable    = "trace_events"
	traceToolCallsTable = "trace_tool_calls"

	// retentionInterval is how often expired events are deleted.
	retentionInterval = time.Hour

	hoursPerDay = 24

	// maxRetentionDays is the largest max-age-days that fits in a
	// time.Duration; a larger value would overflow to a negative age and
	// move the deletion cutoff into the future.
	maxRetentionDays = int64(math.MaxInt64 / int64(hoursPerDay*time.Hour))

	// postgresSchemaLock serializes schema creation across proxies sharing a
	// database, because CREATE ... IF NOT EXISTS does not.
	postgresSchemaLock = "SELECT pg_advisory_xact_lock(hashtext('cliproxyapi:trace-schema')::bigint)"

	// A retried batch must not duplicate rows, so both inserts skip conflicts.
	insertTraceEventSQL = `INSERT INTO ` + traceEventsTable + ` (
	request_id, session_id, parent_session_id, key_name, client_app, client_protocol,
	requested_model, served_model, provider, status_code, failed,
	input_tokens, output_tokens, cached_tokens, reasoning_tokens,
	latency_ms, ttft_ms, started_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)
ON CONFLICT (request_id) DO NOTHING`

	insertTraceToolCallSQL = `INSERT INTO ` + traceToolCallsTable + ` (
	request_id, ordinal, session_id, kind, call_id, name, arguments, truncated, is_error
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
ON CONFLICT (request_id, ordinal) DO NOTHING`

	// Tool calls go with their event through ON DELETE CASCADE.
	deleteExpiredTraceEventsSQL = `DELETE FROM ` + traceEventsTable + ` WHERE started_at < $1`
)

// postgresSink inserts trace events into Postgres and prunes old ones.
type postgresSink struct {
	pool    *pgxpool.Pool
	nowFunc func() time.Time
	// maxAge is how long events are kept; 0 keeps them forever.
	maxAge time.Duration

	stopRetention context.CancelFunc
	retentionDone sync.WaitGroup
}

// newPostgresSink connects, creates the schema, and starts retention.
func newPostgresSink(cfg config.TracePostgresSinkConfig) (Sink, error) {
	if !cfg.Enabled {
		return nil, nil
	}
	maxAge, errAge := maxAgeFromDays(cfg.MaxAgeDays)
	if errAge != nil {
		return nil, errAge
	}
	poolConfig, err := postgresPoolConfig(cfg.DSNEnv)
	if err != nil {
		return nil, err
	}
	sink, errOpen := openPostgresSink(context.Background(), poolConfig)
	if errOpen != nil {
		return nil, errOpen
	}
	sink.maxAge = maxAge
	sink.startRetention()
	return sink, nil
}

// postgresPoolConfig reads the DSN from the variable named by dsnEnv. Errors
// name the variable but never echo the DSN, which can hold a password.
func postgresPoolConfig(dsnEnv string) (*pgxpool.Config, error) {
	if dsnEnv == "" {
		return nil, fmt.Errorf("dsn-env is empty; set it to the name of the environment variable that holds the DSN")
	}
	dsn := os.Getenv(dsnEnv)
	if dsn == "" {
		return nil, fmt.Errorf("environment variable %s is unset or empty", dsnEnv)
	}
	poolConfig, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		// The parse error quotes the DSN, so it is dropped.
		return nil, fmt.Errorf("environment variable %s does not hold a valid Postgres DSN", dsnEnv)
	}
	return poolConfig, nil
}

// openPostgresSink connects and creates the schema. Retention is not started.
func openPostgresSink(ctx context.Context, poolConfig *pgxpool.Config) (*postgresSink, error) {
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, fmt.Errorf("create pool: %w", err)
	}
	// The pool dials lazily; ping so a bad DSN fails at startup.
	if errPing := pool.Ping(ctx); errPing != nil {
		pool.Close()
		return nil, fmt.Errorf("connect: %w", errPing)
	}
	if errSchema := ensurePostgresSchema(ctx, pool); errSchema != nil {
		pool.Close()
		return nil, errSchema
	}
	return &postgresSink{pool: pool, nowFunc: time.Now, stopRetention: func() {}}, nil
}

func ensurePostgresSchema(ctx context.Context, pool *pgxpool.Pool) error {
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, errLock := tx.Exec(ctx, postgresSchemaLock); errLock != nil {
			return fmt.Errorf("lock schema: %w", errLock)
		}
		// Exec without arguments uses the simple protocol, which runs the
		// file's several statements in one call.
		if _, errExec := tx.Exec(ctx, postgresSchemaSQL); errExec != nil {
			return fmt.Errorf("create schema: %w", errExec)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("ensure schema: %w", err)
	}
	return nil
}

// Write inserts the batch in one transaction, so a failed batch leaves no
// partial rows and the queue can resend it whole.
func (s *postgresSink) Write(ctx context.Context, events []TraceEvent) error {
	if len(events) == 0 {
		return nil
	}
	batch := &pgx.Batch{}
	for _, event := range events {
		batch.Queue(insertTraceEventSQL, traceEventRow(event)...)
		for ordinal, call := range event.ToolCalls {
			batch.Queue(insertTraceToolCallSQL, traceToolCallRow(event, ordinal, call)...)
		}
	}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		return tx.SendBatch(ctx, batch).Close()
	})
	if err != nil {
		return fmt.Errorf("insert %d trace events: %w", len(events), err)
	}
	return nil
}

// Close stops retention, waits for an in-flight sweep, and closes the pool.
func (s *postgresSink) Close() error {
	s.stopRetention()
	s.retentionDone.Wait()
	s.pool.Close()
	return nil
}

// maxAgeFromDays converts max-age-days; a value <= 0 keeps rows forever.
func maxAgeFromDays(days int) (time.Duration, error) {
	if days <= 0 {
		return 0, nil
	}
	if int64(days) > maxRetentionDays {
		return 0, fmt.Errorf("max-age-days %d exceeds the maximum of %d", days, maxRetentionDays)
	}
	return time.Duration(days) * hoursPerDay * time.Hour, nil
}

// startRetention sweeps once now, so frequent restarts still prune, and then
// every retentionInterval until Close.
func (s *postgresSink) startRetention() {
	if s.maxAge == 0 {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.stopRetention = cancel
	s.retentionDone.Go(func() {
		ticker := time.NewTicker(retentionInterval)
		defer ticker.Stop()
		for {
			if _, err := s.deleteExpired(ctx); err != nil && ctx.Err() == nil {
				log.WithError(err).Warn("trace postgres retention failed")
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	})
}

// retentionCutoff is the start time before which events are expired.
func (s *postgresSink) retentionCutoff() time.Time {
	return s.nowFunc().Add(-s.maxAge)
}

// deleteExpired deletes events older than retentionCutoff and returns how
// many it deleted.
func (s *postgresSink) deleteExpired(ctx context.Context) (int64, error) {
	tag, err := s.pool.Exec(ctx, deleteExpiredTraceEventsSQL, s.retentionCutoff())
	if err != nil {
		return 0, fmt.Errorf("delete expired trace events: %w", err)
	}
	return tag.RowsAffected(), nil
}

// traceEventRow orders the event's fields as insertTraceEventSQL's columns.
func traceEventRow(event TraceEvent) []any {
	return []any{
		event.RequestID, event.SessionID, event.ParentSessionID, event.KeyName,
		event.ClientApp, string(event.ClientProtocol), event.RequestedModel,
		event.ServedModel, event.Provider, event.StatusCode, event.Failed,
		event.InputTokens, event.OutputTokens, event.CachedTokens, event.ReasoningTokens,
		event.LatencyMS, event.TTFTMS, event.StartedAt,
	}
}

// traceToolCallRow orders the call's fields as insertTraceToolCallSQL's
// columns. Empty correlation ids become NULL so a join never pairs them.
func traceToolCallRow(event TraceEvent, ordinal int, call ToolCall) []any {
	return []any{
		event.RequestID, ordinal, nullableText(event.SessionID), string(call.Kind),
		nullableText(call.CallID), call.Name, call.Arguments, call.Truncated, call.IsError,
	}
}

func nullableText(value string) pgtype.Text {
	return pgtype.Text{String: value, Valid: value != ""}
}
