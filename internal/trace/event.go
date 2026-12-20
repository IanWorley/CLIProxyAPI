// Package trace records one TraceEvent per model execution and hands batches
// of events to the configured sinks. Events hold metadata and tool calls only.
// Message text and reasoning text are never recorded. Tool-call arguments are
// recorded (capped, not redacted) and can carry sensitive content.
package trace

import (
	"time"
	"unicode/utf8"
)

// ClientProtocol is the API dialect the client spoke to the proxy.
type ClientProtocol string

const (
	ClientProtocolOpenAIChat      ClientProtocol = "openai-chat"
	ClientProtocolOpenAIResponses ClientProtocol = "openai-responses"
	ClientProtocolClaude          ClientProtocol = "claude"
	ClientProtocolGemini          ClientProtocol = "gemini"
)

// ToolCallKind tells a model's tool request apart from the client's answer.
type ToolCallKind string

const (
	// ToolCallKindCall is a tool invocation the model asked for.
	ToolCallKindCall ToolCallKind = "call"
	// ToolCallKindResult is the client's answer to an earlier call.
	ToolCallKindResult ToolCallKind = "result"
)

// maxToolArgumentBytes caps stored tool arguments, which can carry whole file contents.
const maxToolArgumentBytes = 8 * 1024

// ToolCall is one tool call or tool result seen in a request or response.
//
// Correlation: a call in request N and its result in request N+1 share
// CallID within one session. Readers join on (TraceEvent.SessionID, CallID),
// never on CallID alone, because separate conversations reuse ids such as
// "call_1". A call or result with an empty CallID or an empty SessionID stays
// unmatched; readers never guess a pairing.
//
// Replayed history: clients resend the whole conversation on every request.
// Capture records calls only from the model's response, and results only from
// the trailing tool results that answer the latest assistant turn of the
// request. Older results in the history are not re-recorded. This keeps
// capture stateless across requests.
//
// OpenAI Responses input has no per-turn wrapper, so there the trailing
// results are every output in the final run of call and output items, ended
// by a reasoning item or a message. Known limitation: two consecutive
// tool-only turns with nothing between them look the same as one turn whose
// parallel calls were sent back interleaved, so the older turn's results are
// recorded again.
type ToolCall struct {
	Kind   ToolCallKind `json:"kind"`
	CallID string       `json:"call_id"`
	// Name is empty on a result when the protocol does not repeat it.
	Name string `json:"name"`
	// Arguments is the raw JSON text of the call arguments, empty on a result.
	Arguments string `json:"arguments"`
	// Truncated reports that Arguments was cut to maxToolArgumentBytes.
	Truncated bool `json:"truncated"`
	// IsError is set on a result the client reported as failed.
	IsError bool `json:"is_error"`
}

// TraceEvent is one model execution. Durations are integer milliseconds so
// the JSONL and Postgres sinks store the same value.
type TraceEvent struct {
	// RequestID is the unique execution id (usage.Record.RequestID).
	RequestID       string `json:"request_id"`
	SessionID       string `json:"session_id"`
	ParentSessionID string `json:"parent_session_id"`
	KeyName         string `json:"key_name"`
	// ClientApp is the product token parsed from User-Agent, e.g. "claude-cli".
	ClientApp      string         `json:"client_app"`
	ClientProtocol ClientProtocol `json:"client_protocol"`
	RequestedModel string         `json:"requested_model"`
	ServedModel    string         `json:"served_model"`
	Provider       string         `json:"provider"`
	// StatusCode is the upstream execution status: the failure status when
	// Failed, 200 on success, and 0 when unknown. A stream that fails after
	// its headers were sent reports Failed with the failure status here, even
	// though the client already saw 200.
	StatusCode   int   `json:"status_code"`
	Failed       bool  `json:"failed"`
	InputTokens  int64 `json:"input_tokens"`
	OutputTokens int64 `json:"output_tokens"`
	CachedTokens int64 `json:"cached_tokens"`
	// ReasoningTokens is a count only; reasoning text is never stored.
	ReasoningTokens int64      `json:"reasoning_tokens"`
	LatencyMS       int64      `json:"latency_ms"`
	TTFTMS          int64      `json:"ttft_ms"`
	StartedAt       time.Time  `json:"started_at"`
	ToolCalls       []ToolCall `json:"tool_calls"`
}

// capToolArguments limits Arguments to maxToolArgumentBytes, cutting on a
// rune boundary so the stored text stays valid UTF-8.
func capToolArguments(call ToolCall) ToolCall {
	if len(call.Arguments) <= maxToolArgumentBytes {
		return call
	}
	cut := maxToolArgumentBytes
	for cut > 0 && !utf8.RuneStart(call.Arguments[cut]) {
		cut--
	}
	call.Arguments = call.Arguments[:cut]
	call.Truncated = true
	return call
}
