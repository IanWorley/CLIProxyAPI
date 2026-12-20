package trace

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	callKindSQL   = "'" + string(ToolCallKindCall) + "'"
	resultKindSQL = "'" + string(ToolCallKindResult) + "'"

	// COLLATE "C" orders ids bytewise, the way the file reader compares them.
	selectRequestsSQL = `SELECT request_id, session_id, parent_session_id, key_name, client_app,
	client_protocol, requested_model, served_model, provider, status_code, failed,
	input_tokens, output_tokens, cached_tokens, reasoning_tokens, latency_ms, ttft_ms, started_at
FROM ` + traceEventsTable + `
WHERE %s
ORDER BY started_at DESC, request_id COLLATE "C" DESC
%s`

	selectRequestToolCallsSQL = `SELECT request_id, kind, COALESCE(call_id, ''), name, arguments, truncated, is_error
FROM ` + traceToolCallsTable + `
WHERE request_id = ANY($1)
ORDER BY request_id, ordinal`

	selectSessionsSQL = `SELECT e.session_id,
	COALESCE(array_agg(DISTINCT e.key_name) FILTER (WHERE e.key_name <> ''), '{}'),
	COALESCE(array_agg(DISTINCT e.client_app) FILTER (WHERE e.client_app <> ''), '{}'),
	min(e.started_at), max(e.started_at), count(*), count(*) FILTER (WHERE e.failed), sum(c.calls)::bigint
FROM ` + traceEventsTable + ` e
CROSS JOIN LATERAL (
	SELECT count(*) AS calls FROM ` + traceToolCallsTable + ` t
	WHERE t.request_id = e.request_id AND t.kind = ` + callKindSQL + `
) c
WHERE e.session_id <> '' AND %s
GROUP BY e.session_id
HAVING %s
ORDER BY max(e.started_at) DESC, e.session_id COLLATE "C" DESC
%s`

	// Each call is a row with its earliest result; a result is a row only
	// when no call shares its ids. NULL ids never compare equal, so entries
	// without them stay unmatched.
	selectToolCallsSQL = `SELECT t.kind, COALESCE(t.session_id, ''), COALESCE(t.call_id, ''), t.name, t.arguments,
	t.truncated, t.is_error, t.request_id, e.started_at,
	r.name, r.request_id, r.started_at, r.is_error
FROM ` + traceToolCallsTable + ` t
JOIN ` + traceEventsTable + ` e ON e.request_id = t.request_id
LEFT JOIN LATERAL (
	SELECT rt.name, rt.request_id, re.started_at, rt.is_error
	FROM ` + traceToolCallsTable + ` rt
	JOIN ` + traceEventsTable + ` re ON re.request_id = rt.request_id
	WHERE t.kind = ` + callKindSQL + ` AND rt.kind = ` + resultKindSQL + `
		AND rt.session_id = t.session_id AND rt.call_id = t.call_id
	ORDER BY re.started_at, rt.request_id COLLATE "C", rt.ordinal
	LIMIT 1
) r ON TRUE
WHERE (t.kind = ` + callKindSQL + ` OR NOT EXISTS (
		SELECT 1 FROM ` + traceToolCallsTable + ` c
		WHERE c.kind = ` + callKindSQL + ` AND c.session_id = t.session_id AND c.call_id = t.call_id
	)) AND %s
ORDER BY e.started_at DESC, t.request_id COLLATE "C" DESC, t.ordinal
%s`

	toolCallErrorSQL = `CASE WHEN t.kind = ` + callKindSQL + ` THEN COALESCE(r.is_error, FALSE) OR e.failed ELSE t.is_error END`
)

// postgresReader queries the tables the Postgres sink writes, through the
// sink's pool. Every value reaches SQL as a parameter.
type postgresReader struct {
	pool *pgxpool.Pool
}

func (r *postgresReader) Source() Source { return SourcePostgres }

// cursor selects the rows of one query: older than before up to limit, or
// exactly at, which fetches every row that ties with a page's last row.
type cursor struct {
	before time.Time
	at     time.Time
	limit  int
}

// queryArgs numbers SQL parameters as conditions are added.
type queryArgs struct {
	values     []any
	conditions []string
}

func (q *queryArgs) param(value any) string {
	q.values = append(q.values, value)
	return "$" + strconv.Itoa(len(q.values))
}

// where adds a condition built around one parameter.
func (q *queryArgs) where(format string, value any) {
	q.conditions = append(q.conditions, fmt.Sprintf(format, q.param(value)))
}

func (q *queryArgs) whereSQL() string {
	if len(q.conditions) == 0 {
		return "TRUE"
	}
	return strings.Join(q.conditions, " AND ")
}

// cursorSQL returns the condition c puts on timeColumn and the LIMIT clause.
func (q *queryArgs) cursorSQL(c cursor, timeColumn string) (string, string) {
	condition := "TRUE"
	switch {
	case !c.at.IsZero():
		condition = timeColumn + " = " + q.param(c.at)
	case !c.before.IsZero():
		condition = timeColumn + " < " + q.param(c.before)
	}
	limit := ""
	if c.limit > 0 {
		limit = "LIMIT " + q.param(c.limit)
	}
	return condition, limit
}

// pageWithTies fetches a page and, when it is full, refetches the rows at
// its last time so the page holds every row that shares it.
func pageWithTies[T any](filter Filter, at func(T) time.Time, fetch func(cursor) ([]T, error)) (Page[T], error) {
	rows, err := fetch(cursor{before: filter.Before, limit: filter.Limit})
	if err != nil {
		return Page[T]{}, err
	}
	if rows == nil {
		rows = []T{}
	}
	if len(rows) < filter.Limit {
		return Page[T]{Items: rows}, nil
	}
	last := at(rows[len(rows)-1])
	ties, err := fetch(cursor{at: last})
	if err != nil {
		return Page[T]{}, err
	}
	firstTie := slices.IndexFunc(rows, func(row T) bool { return at(row).Equal(last) })
	return Page[T]{Items: append(rows[:firstTie], ties...), NextBefore: last}, nil
}

func (r *postgresReader) Requests(ctx context.Context, filter Filter) (Page[TraceEvent], error) {
	filter = filter.normalized()
	page, err := pageWithTies(filter, func(e TraceEvent) time.Time { return e.StartedAt }, func(c cursor) ([]TraceEvent, error) {
		var q queryArgs
		if filter.KeyName != "" {
			q.where("key_name = %s", filter.KeyName)
		}
		if filter.SessionID != "" {
			q.where("session_id = %s", filter.SessionID)
		}
		if filter.ErrorsOnly {
			q.conditions = append(q.conditions, "failed")
		}
		condition, limit := q.cursorSQL(c, "started_at")
		q.conditions = append(q.conditions, condition)
		return r.queryEvents(ctx, fmt.Sprintf(selectRequestsSQL, q.whereSQL(), limit), q.values)
	})
	if err != nil {
		return Page[TraceEvent]{}, err
	}
	if err = r.attachToolCalls(ctx, page.Items); err != nil {
		return Page[TraceEvent]{}, err
	}
	return page, nil
}

func (r *postgresReader) queryEvents(ctx context.Context, query string, args []any) ([]TraceEvent, error) {
	rows, err := r.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query trace events: %w", err)
	}
	events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (TraceEvent, error) {
		var e TraceEvent
		var protocol string
		errScan := row.Scan(&e.RequestID, &e.SessionID, &e.ParentSessionID, &e.KeyName, &e.ClientApp,
			&protocol, &e.RequestedModel, &e.ServedModel, &e.Provider, &e.StatusCode, &e.Failed,
			&e.InputTokens, &e.OutputTokens, &e.CachedTokens, &e.ReasoningTokens, &e.LatencyMS, &e.TTFTMS, &e.StartedAt)
		e.ClientProtocol = ClientProtocol(protocol)
		e.StartedAt = storedTime(e.StartedAt)
		e.ToolCalls = []ToolCall{}
		return e, errScan
	})
	if err != nil {
		return nil, fmt.Errorf("read trace events: %w", err)
	}
	return events, nil
}

// attachToolCalls loads the tool calls of events in their recorded order.
func (r *postgresReader) attachToolCalls(ctx context.Context, events []TraceEvent) error {
	if len(events) == 0 {
		return nil
	}
	byID := make(map[string]*TraceEvent, len(events))
	ids := make([]string, len(events))
	for i := range events {
		byID[events[i].RequestID] = &events[i]
		ids[i] = events[i].RequestID
	}
	rows, err := r.pool.Query(ctx, selectRequestToolCallsSQL, ids)
	if err != nil {
		return fmt.Errorf("query trace tool calls: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var requestID, kind string
		var call ToolCall
		if errScan := rows.Scan(&requestID, &kind, &call.CallID, &call.Name, &call.Arguments, &call.Truncated, &call.IsError); errScan != nil {
			return fmt.Errorf("read trace tool calls: %w", errScan)
		}
		call.Kind = ToolCallKind(kind)
		event := byID[requestID]
		event.ToolCalls = append(event.ToolCalls, call)
	}
	if errRows := rows.Err(); errRows != nil {
		return fmt.Errorf("read trace tool calls: %w", errRows)
	}
	return nil
}

func (r *postgresReader) Sessions(ctx context.Context, filter Filter) (Page[SessionSummary], error) {
	filter = filter.normalized()
	return pageWithTies(filter, func(s SessionSummary) time.Time { return s.LastStartedAt }, func(c cursor) ([]SessionSummary, error) {
		var q queryArgs
		if filter.KeyName != "" {
			q.where("e.key_name = %s", filter.KeyName)
		}
		if filter.SessionID != "" {
			q.where("e.session_id = %s", filter.SessionID)
		}
		where := q.whereSQL()
		having := []string{}
		if filter.ErrorsOnly {
			having = append(having, "count(*) FILTER (WHERE e.failed) > 0")
		}
		condition, limit := q.cursorSQL(c, "max(e.started_at)")
		having = append(having, condition)
		rows, err := r.pool.Query(ctx, fmt.Sprintf(selectSessionsSQL, where, strings.Join(having, " AND "), limit), q.values...)
		if err != nil {
			return nil, fmt.Errorf("query trace sessions: %w", err)
		}
		sessions, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (SessionSummary, error) {
			var s SessionSummary
			errScan := row.Scan(&s.SessionID, &s.KeyNames, &s.ClientApps, &s.FirstStartedAt, &s.LastStartedAt,
				&s.RequestCount, &s.ErrorCount, &s.ToolCallCount)
			// Sorted here rather than in SQL so the order is bytewise, as in the file reader.
			slices.Sort(s.KeyNames)
			slices.Sort(s.ClientApps)
			s.FirstStartedAt, s.LastStartedAt = storedTime(s.FirstStartedAt), storedTime(s.LastStartedAt)
			return s, errScan
		})
		if err != nil {
			return nil, fmt.Errorf("read trace sessions: %w", err)
		}
		return sessions, nil
	})
}

func (r *postgresReader) ToolCalls(ctx context.Context, filter Filter) (Page[ToolCallRow], error) {
	filter = filter.normalized()
	return pageWithTies(filter, ToolCallRow.anchor, func(c cursor) ([]ToolCallRow, error) {
		var q queryArgs
		if filter.KeyName != "" {
			q.where("e.key_name = %s", filter.KeyName)
		}
		if filter.SessionID != "" {
			q.where("t.session_id = %s", filter.SessionID)
		}
		if filter.ErrorsOnly {
			q.conditions = append(q.conditions, toolCallErrorSQL)
		}
		condition, limit := q.cursorSQL(c, "e.started_at")
		q.conditions = append(q.conditions, condition)
		rows, err := r.pool.Query(ctx, fmt.Sprintf(selectToolCallsSQL, q.whereSQL(), limit), q.values...)
		if err != nil {
			return nil, fmt.Errorf("query trace tool calls: %w", err)
		}
		toolCalls, err := pgx.CollectRows(rows, scanToolCallRow)
		if err != nil {
			return nil, fmt.Errorf("read trace tool calls: %w", err)
		}
		return toolCalls, nil
	})
}

func scanToolCallRow(row pgx.CollectableRow) (ToolCallRow, error) {
	var out ToolCallRow
	var kind, requestID string
	var startedAt time.Time
	var isError bool
	var resultName, resultRequestID *string
	var resultStartedAt *time.Time
	var resultIsError *bool
	if err := row.Scan(&kind, &out.SessionID, &out.CallID, &out.Name, &out.Arguments, &out.Truncated, &isError,
		&requestID, &startedAt, &resultName, &resultRequestID, &resultStartedAt, &resultIsError); err != nil {
		return ToolCallRow{}, err
	}
	startedAt = storedTime(startedAt)
	if ToolCallKind(kind) != ToolCallKindCall {
		out.ResultRequestID, out.ResultStartedAt, out.IsError = requestID, &startedAt, isError
		return out, nil
	}
	out.CallRequestID, out.CallStartedAt = requestID, &startedAt
	if resultRequestID != nil {
		joinedAt := storedTime(*resultStartedAt)
		out.ResultRequestID, out.ResultStartedAt = *resultRequestID, &joinedAt
		out.IsError, out.Matched = *resultIsError, true
		if out.Name == "" {
			out.Name = *resultName
		}
	}
	return out, nil
}
