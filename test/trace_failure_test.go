package test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/trace"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

const traceFailingModel = "trace-failing-model"

// TestTraceKeepsToolCallsOfFailedExecutions drives executors that fail the
// way real ones do, publishing the failure through their usage reporter. The
// request's tool result, and the call a broken stream already sent, must
// still reach the trace.
func TestTraceKeepsToolCallsOfFailedExecutions(t *testing.T) {
	gin.SetMode(gin.TestMode)
	traceDir := t.TempDir()
	if err := trace.Start(config.TracesConfig{File: config.TraceFileSinkConfig{Enabled: true, Dir: traceDir}}, ""); err != nil {
		t.Fatalf("start traces: %v", err)
	}
	t.Cleanup(func() { _ = trace.Stop() })

	nonStream := `{"model":"` + traceFailingModel + `","max_tokens":64,"messages":[` +
		`{"role":"user","content":"go"},{"role":"assistant","content":[{"type":"tool_use","id":"result_failed","name":"f","input":{}}]},` +
		`{"role":"user","content":[{"type":"tool_result","tool_use_id":"result_failed","content":"ok"}]}]}`
	stream := `{"model":"` + traceFailingModel + `","stream":true,"messages":[{"role":"user","content":"go"}]}`
	for _, request := range []struct{ path, body string }{
		{"/v1/messages", nonStream},
		{"/v1/chat/completions", stream},
	} {
		// A fresh credential per request: the first failure cools the one before.
		router := newTraceGuardRouter(t, &traceFailingExecutor{}, traceFailingModel)
		httpRequest := httptest.NewRequest(http.MethodPost, request.path, strings.NewReader(request.body))
		httpRequest.Header.Set("Content-Type", "application/json")
		router.ServeHTTP(httptest.NewRecorder(), httpRequest)
	}

	events := waitForTraceLines(t, traceDir, 2)
	for _, want := range []struct{ kind, callID string }{{"result", "result_failed"}, {"call", traceBrokenStreamCallID}} {
		var carriers []string
		for _, line := range events {
			if hasToolCall(line, want.kind, want.callID) {
				carriers = append(carriers, line)
			}
		}
		if len(carriers) != 1 || !ojson.Get(carriers[0], "failed").Bool() {
			t.Errorf("%s %s: carried by %v, want one failed event", want.kind, want.callID, carriers)
		}
	}
}

const traceBrokenStreamCallID = "call_before_break"

// traceUpstreamError is an upstream 502; truncated marks a stream that ended
// without its terminal frame.
type traceUpstreamError struct{ truncated bool }

func (e traceUpstreamError) Error() string           { return "upstream failed" }
func (e traceUpstreamError) StatusCode() int         { return http.StatusBadGateway }
func (e traceUpstreamError) IsStreamTruncated() bool { return e.truncated }

// traceFailingExecutor fails every non-stream request, and breaks every
// stream right after sending one tool call.
type traceFailingExecutor struct{}

func (*traceFailingExecutor) Identifier() string { return "trace-failing" }

func (e *traceFailingExecutor) Execute(ctx context.Context, auth *coreauth.Auth, req coreexecutor.Request, _ coreexecutor.Options) (coreexecutor.Response, error) {
	err := traceUpstreamError{}
	helps.NewUsageReporter(ctx, e.Identifier(), req.Model, auth).PublishFailure(ctx, err)
	return coreexecutor.Response{}, err
}

func (e *traceFailingExecutor) ExecuteStream(ctx context.Context, auth *coreauth.Auth, req coreexecutor.Request, _ coreexecutor.Options) (*coreexecutor.StreamResult, error) {
	out := make(chan coreexecutor.StreamChunk)
	go func() {
		defer close(out)
		err := traceUpstreamError{truncated: true}
		defer helps.NewUsageReporter(ctx, e.Identifier(), req.Model, auth).PublishFailure(ctx, err)
		for _, chunk := range []coreexecutor.StreamChunk{
			{Payload: []byte(`{"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"` + traceBrokenStreamCallID + `","type":"function","function":{"name":"f","arguments":"{}"}}]}}]}`)},
			{Err: err},
		} {
			select {
			case out <- chunk:
			case <-ctx.Done():
				return
			}
		}
	}()
	return &coreexecutor.StreamResult{Chunks: out}, nil
}

func (*traceFailingExecutor) Refresh(_ context.Context, auth *coreauth.Auth) (*coreauth.Auth, error) {
	return auth, nil
}

func (*traceFailingExecutor) CountTokens(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, errors.New("not implemented")
}

func (*traceFailingExecutor) HttpRequest(context.Context, *coreauth.Auth, *http.Request) (*http.Response, error) {
	return nil, errors.New("not implemented")
}

const tracePanickingModel = "trace-panicking-model"

// TestTraceEmitsRecordsWhenNonStreamHandlerPanics covers a request whose
// attempt published a failure before the handler panicked. Gin recovery skips
// the request lifecycle, so without a deferred finish the held failure Record
// would never be written.
func TestTraceEmitsRecordsWhenNonStreamHandlerPanics(t *testing.T) {
	gin.SetMode(gin.TestMode)
	traceDir := t.TempDir()
	if err := trace.Start(config.TracesConfig{File: config.TraceFileSinkConfig{Enabled: true, Dir: traceDir}}, ""); err != nil {
		t.Fatalf("start traces: %v", err)
	}
	t.Cleanup(func() { _ = trace.Stop() })

	router := newTraceGuardRouter(t, &tracePanickingExecutor{}, tracePanickingModel)
	body := `{"model":"` + tracePanickingModel + `","messages":[{"role":"user","content":"go"}]}`
	httpRequest := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	httpRequest.Header.Set("Content-Type", "application/json")
	func() {
		defer func() { _ = recover() }()
		router.ServeHTTP(httptest.NewRecorder(), httpRequest)
	}()

	events := waitForTraceLines(t, traceDir, 1)
	if !ojson.Get(events[0], "failed").Bool() {
		t.Fatalf("event = %s, want the failed attempt's Record", events[0])
	}
}

// tracePanickingExecutor publishes a failed attempt, then panics.
type tracePanickingExecutor struct{ traceFailingExecutor }

func (*tracePanickingExecutor) Identifier() string { return "trace-panicking" }

func (e *tracePanickingExecutor) Execute(ctx context.Context, auth *coreauth.Auth, req coreexecutor.Request, _ coreexecutor.Options) (coreexecutor.Response, error) {
	helps.NewUsageReporter(ctx, e.Identifier(), req.Model, auth).PublishFailure(ctx, traceUpstreamError{})
	panic("trace test: executor panicked after a failed attempt")
}
