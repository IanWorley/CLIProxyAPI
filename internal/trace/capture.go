package trace

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	coresession "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/session"
	coreusage "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
)

// usagePluginName registers the trace plugin once on the usage manager, so a
// second Start replaces it instead of adding another.
const usagePluginName = "trace"

// maxClientAppBytes bounds the product token kept from a client-supplied User-Agent.
const maxClientAppBytes = 64

// entryProtocols maps the handler's entry protocol to the client protocol.
var entryProtocols = map[string]ClientProtocol{
	"openai":          ClientProtocolOpenAIChat,
	"openai-response": ClientProtocolOpenAIResponses,
	"claude":          ClientProtocolClaude,
	"gemini":          ClientProtocolGemini,
}

// active is the running queue, nil while traces are off. Hooks check it first
// so a disabled build pays one atomic load per call and allocates nothing.
var active atomic.Pointer[queue]

// Start builds the configured sinks and starts capturing. With every sink
// disabled it registers nothing and the hooks stay inert. Config changes take
// effect on restart only.
func Start(cfg config.TracesConfig, logsDir string) error {
	if active.Load() != nil {
		return nil
	}
	sinks, err := newSinks(cfg, logsDir)
	if err != nil {
		return err
	}
	if len(sinks) == 0 {
		return nil
	}
	q := newQueue(newFanOut(sinks), queueCapacity, time.Now)
	q.start()
	coreusage.RegisterNamedPlugin(usagePluginName, usagePlugin{queue: q})
	active.Store(q)
	setActiveReader(readerFor(sinks))
	return nil
}

// Stop writes queued events and closes the sinks.
func Stop() error {
	setActiveReader(nil)
	q := active.Swap(nil)
	if q == nil {
		return nil
	}
	if err := q.Close(); err != nil {
		return fmt.Errorf("close trace sinks: %w", err)
	}
	return nil
}

type captureKey struct{}

// capture joins one model execution's response tap with its usage Records.
// The tap finishes when the request lifecycle completes; Records arrive on
// the usage manager's goroutine in either order relative to that. Records
// that arrive first wait for the finish. At the finish the tool calls go to
// the first successful waiting Record, or else to the last failed one, so a
// failed attempt or a broken stream keeps its calls. A Record arriving after
// the finish emits at once and takes the tool calls only if no Record has.
// Every Record emits exactly once. Nothing outside ctx references a capture,
// so a half that never arrives leaves nothing behind.
//
// Known limit: with a retry, a failed attempt's Record can arrive before the
// finish and the successful attempt's Record after it. The tool calls then go
// to the failed attempt. Waiting longer would need a timer or could strand a
// Record, so this is accepted; readers still pair calls and results by
// (session_id, call_id).
type capture struct {
	queue    *queue
	protocol ClientProtocol

	mu        sync.Mutex
	response  *responseReader
	finished  bool
	toolCalls []ToolCall
	attached  bool
	pending   []TraceEvent
}

// BeginCapture starts a capture for one execution and returns ctx carrying it.
// Tool results are read from requestBody, in the entry protocol, now while the
// caller still owns it. Tool calls are read from the response, which arrives in
// responseProtocol; that differs from entryProtocol only for SDK and plugin
// executions that ask for another output format. The event records the entry
// protocol as its ClientProtocol.
func BeginCapture(ctx context.Context, entryProtocol, responseProtocol string, requestBody []byte) context.Context {
	q := active.Load()
	if q == nil {
		return ctx
	}
	protocol := entryProtocols[entryProtocol]
	requestParser, requestOK := toolCallParsers[protocol]
	responseParser, responseOK := toolCallParsers[entryProtocols[responseProtocol]]
	if !requestOK || !responseOK {
		// Shadow any outer capture so a nested execution never joins it.
		return context.WithValue(ctx, captureKey{}, (*capture)(nil))
	}
	return context.WithValue(ctx, captureKey{}, &capture{
		queue:     q,
		protocol:  protocol,
		response:  newResponseReader(responseParser),
		toolCalls: requestParser.requestResults(requestBody),
	})
}

// ObserveResponse feeds one stream chunk, or a whole non-stream body, in the
// client's protocol to the capture in ctx.
func ObserveResponse(ctx context.Context, payload []byte) {
	if active.Load() == nil {
		return
	}
	if c := captureFrom(ctx); c != nil {
		c.observe(payload)
	}
}

// FinishCapture marks the response complete when the request lifecycle ends.
func FinishCapture(ctx context.Context) {
	if active.Load() == nil {
		return
	}
	if c := captureFrom(ctx); c != nil {
		c.finish()
	}
}

// FinishCaptureOnPanic is deferred by a synchronous handler. A panic skips the
// request lifecycle that normally finishes the capture, which would strand the
// Records it holds, so it finishes the capture and re-panics. Without a panic
// it does nothing, leaving the finish to the lifecycle so late Records still
// join before it.
func FinishCaptureOnPanic(ctx context.Context) {
	recovered := recover()
	if recovered == nil {
		return
	}
	FinishCapture(ctx)
	panic(recovered)
}

// Running reports whether trace sinks are running.
func Running() bool {
	return active.Load() != nil
}

func captureFrom(ctx context.Context) *capture {
	if ctx == nil {
		return nil
	}
	c, _ := ctx.Value(captureKey{}).(*capture)
	return c
}

func (c *capture) observe(payload []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.finished {
		c.response.observe(payload)
	}
}

func (c *capture) finish() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.finished {
		return
	}
	c.finished = true
	c.toolCalls = append(c.toolCalls, c.response.toolCalls()...)
	c.response = nil
	if holder := toolCallHolder(c.pending); holder >= 0 {
		c.attachLocked(&c.pending[holder])
	}
	for _, event := range c.pending {
		c.queue.Enqueue(event)
	}
	c.pending = nil
}

func (c *capture) addRecord(event TraceEvent) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.finished {
		c.pending = append(c.pending, event)
		return
	}
	c.attachLocked(&event)
	c.queue.Enqueue(event)
}

// toolCallHolder picks the Record that carries the tool calls: the first
// successful one, else the last failed one. It returns -1 for no Records.
func toolCallHolder(events []TraceEvent) int {
	holder := -1
	for i, event := range events {
		if !event.Failed {
			return i
		}
		holder = i
	}
	return holder
}

// attachLocked gives event the tool calls unless an earlier Record took them.
func (c *capture) attachLocked(event *TraceEvent) {
	if c.attached {
		return
	}
	c.attached = true
	if len(c.toolCalls) > 0 {
		event.ToolCalls = c.toolCalls
	}
}

// usagePlugin turns each usage Record into a TraceEvent. Records from paths
// with no capture still emit, without protocol or tool calls.
type usagePlugin struct {
	queue *queue
}

func (p usagePlugin) HandleUsage(ctx context.Context, record coreusage.Record) {
	c := captureFrom(ctx)
	if c == nil {
		p.queue.Enqueue(eventFromRecord(ctx, record, ""))
		return
	}
	c.addRecord(eventFromRecord(ctx, record, c.protocol))
}

// eventFromRecord maps a usage Record onto a TraceEvent. RequestedModel is
// the name the client asked for (Alias, which the reporter defaults to
// Model); ServedModel is what the upstream reported (ResponseModel), falling
// back to the model the proxy routed to (Model). Session ids are normalized
// like the usage queue's, so trace and usage records share one id.
func eventFromRecord(ctx context.Context, record coreusage.Record, protocol ClientProtocol) TraceEvent {
	statusCode := http.StatusOK
	if record.Failed {
		statusCode = record.Fail.StatusCode
	}
	sessionID := coresession.NormalizeToCanonicalUUID(record.SessionID)
	parentSessionID := coresession.NormalizeToCanonicalUUID(record.ParentSessionID)
	if parentSessionID == sessionID {
		parentSessionID = ""
	}
	return TraceEvent{
		RequestID:       record.RequestID,
		SessionID:       sessionID,
		ParentSessionID: parentSessionID,
		KeyName:         record.KeyName,
		ClientApp:       clientAppFromUserAgent(logging.GetClientRequestMetadata(ctx).UserAgent),
		ClientProtocol:  protocol,
		RequestedModel:  firstNonEmpty(record.Alias, record.Model),
		ServedModel:     firstNonEmpty(record.ResponseModel, record.Model),
		Provider:        record.Provider,
		StatusCode:      statusCode,
		Failed:          record.Failed,
		InputTokens:     record.Detail.InputTokens,
		OutputTokens:    record.Detail.OutputTokens,
		CachedTokens:    record.Detail.CachedTokens,
		ReasoningTokens: record.Detail.ReasoningTokens,
		LatencyMS:       record.Latency.Milliseconds(),
		TTFTMS:          record.TTFT.Milliseconds(),
		StartedAt:       record.RequestedAt.UTC(),
		ToolCalls:       []ToolCall{},
	}
}

// clientAppFromUserAgent keeps the first product token without its version,
// e.g. "claude-cli/1.0.83 (external, cli)" becomes "claude-cli".
func clientAppFromUserAgent(userAgent string) string {
	product, _, _ := strings.Cut(strings.TrimSpace(userAgent), " ")
	product, _, _ = strings.Cut(product, "/")
	if len(product) > maxClientAppBytes {
		product = product[:maxClientAppBytes]
	}
	return product
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value = strings.TrimSpace(value); value != "" {
			return value
		}
	}
	return ""
}
