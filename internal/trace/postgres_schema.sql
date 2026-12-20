-- Trace sink schema. Every statement is idempotent so the sink can run it on
-- every startup. Column names match the snake_case JSON tags of TraceEvent and
-- ToolCall so the JSONL and Postgres sinks expose the same field names.

CREATE TABLE IF NOT EXISTS trace_events (
    request_id        TEXT PRIMARY KEY,
    session_id        TEXT NOT NULL DEFAULT '',
    parent_session_id TEXT NOT NULL DEFAULT '',
    key_name          TEXT NOT NULL DEFAULT '',
    client_app        TEXT NOT NULL DEFAULT '',
    client_protocol   TEXT NOT NULL DEFAULT '',
    requested_model   TEXT NOT NULL DEFAULT '',
    served_model      TEXT NOT NULL DEFAULT '',
    provider          TEXT NOT NULL DEFAULT '',
    status_code       INTEGER NOT NULL DEFAULT 0,
    failed            BOOLEAN NOT NULL DEFAULT FALSE,
    input_tokens      BIGINT NOT NULL DEFAULT 0,
    output_tokens     BIGINT NOT NULL DEFAULT 0,
    cached_tokens     BIGINT NOT NULL DEFAULT 0,
    reasoning_tokens  BIGINT NOT NULL DEFAULT 0,
    latency_ms        BIGINT NOT NULL DEFAULT 0,
    ttft_ms           BIGINT NOT NULL DEFAULT 0,
    started_at        TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS trace_events_started_at_idx ON trace_events (started_at);
CREATE INDEX IF NOT EXISTS trace_events_session_id_idx ON trace_events (session_id);
CREATE INDEX IF NOT EXISTS trace_events_key_name_idx ON trace_events (key_name);

-- One row per entry of TraceEvent.ToolCalls; ordinal is its position in that
-- slice, so a retried insert of the same event hits the primary key instead of
-- duplicating rows.
--
-- session_id is copied from the event so the call/result join needs no lookup.
-- session_id and call_id are NULL when empty: an equality join never matches
-- NULL, so unmatched calls stay unmatched without a filter in every reader.
CREATE TABLE IF NOT EXISTS trace_tool_calls (
    request_id TEXT NOT NULL REFERENCES trace_events (request_id) ON DELETE CASCADE,
    ordinal    INTEGER NOT NULL,
    session_id TEXT,
    kind       TEXT NOT NULL,
    call_id    TEXT,
    name       TEXT NOT NULL DEFAULT '',
    arguments  TEXT NOT NULL DEFAULT '',
    truncated  BOOLEAN NOT NULL DEFAULT FALSE,
    is_error   BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (request_id, ordinal)
);

CREATE INDEX IF NOT EXISTS trace_tool_calls_session_call_idx ON trace_tool_calls (session_id, call_id);
