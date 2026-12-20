package test

import (
	"bufio"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/trace"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers/claude"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers/gemini"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers/openai"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	coreusage "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v8/sdk/config"
)

const (
	traceGuardModel    = "trace-guard-model"
	traceGuardWaitStep = 10 * time.Millisecond
	traceGuardDeadline = 5 * time.Second
)

// traceGuardCase is one client request whose body ends with a tool result and
// whose response asks for a tool call. The executor echoes the call id it
// finds in the request's "tools" description so each case is identifiable.
type traceGuardCase struct {
	name     string
	protocol trace.ClientProtocol
	path     string
	body     string
	resultID string
	callID   string
}

// TestTraceHooksCaptureEveryProtocol exists to catch trace hooks lost in an
// upstream merge. The hooks are one-line calls in sdk/api/handlers
// (BeginCapture, ObserveResponse, FinishCapture); if a merge drops one, this
// test fails instead of traces silently losing tool calls.
func TestTraceHooksCaptureEveryProtocol(t *testing.T) {
	gin.SetMode(gin.TestMode)
	traceDir := t.TempDir()
	if err := trace.Start(config.TracesConfig{File: config.TraceFileSinkConfig{Enabled: true, Dir: traceDir}}, ""); err != nil {
		t.Fatalf("start traces: %v", err)
	}
	t.Cleanup(func() { _ = trace.Stop() })
	router := newTraceGuardRouter(t, &traceGuardExecutor{}, traceGuardModel)

	var cases []traceGuardCase
	for _, stream := range []bool{false, true} {
		mode := "nonstream"
		if stream {
			mode = "stream"
		}
		streamField := `,"stream":` + map[bool]string{false: "false", true: "true"}[stream]
		id := func(protocol string) (string, string) {
			return "result_" + protocol + "_" + mode, "call_" + protocol + "_" + mode
		}
		chatResult, chatCall := id("chat")
		responsesResult, responsesCall := id("responses")
		claudeResult, claudeCall := id("claude")
		geminiResult, geminiCall := id("gemini")
		geminiAction := ":generateContent"
		if stream {
			geminiAction = ":streamGenerateContent?alt=sse"
		}
		cases = append(cases,
			traceGuardCase{
				name: "openai-chat/" + mode, protocol: trace.ClientProtocolOpenAIChat, path: "/v1/chat/completions",
				resultID: chatResult, callID: chatCall,
				body: `{"model":"` + traceGuardModel + `"` + streamField + `,"tools":[{"type":"function","function":{"name":"` + chatCall + `"}}],"messages":[` +
					`{"role":"user","content":"go"},{"role":"assistant","tool_calls":[{"id":"` + chatResult + `","type":"function","function":{"name":"f","arguments":"{}"}}]},` +
					`{"role":"tool","tool_call_id":"` + chatResult + `","content":"ok"}]}`,
			},
			traceGuardCase{
				name: "openai-responses/" + mode, protocol: trace.ClientProtocolOpenAIResponses, path: "/v1/responses",
				resultID: responsesResult, callID: responsesCall,
				body: `{"model":"` + traceGuardModel + `"` + streamField + `,"tools":[{"type":"function","name":"` + responsesCall + `"}],"input":[` +
					`{"role":"user","content":"go"},{"type":"function_call","call_id":"` + responsesResult + `","name":"f","arguments":"{}"},` +
					`{"type":"function_call_output","call_id":"` + responsesResult + `","output":"ok"}]}`,
			},
			traceGuardCase{
				name: "claude/" + mode, protocol: trace.ClientProtocolClaude, path: "/v1/messages",
				resultID: claudeResult, callID: claudeCall,
				body: `{"model":"` + traceGuardModel + `","max_tokens":64` + streamField + `,"tools":[{"name":"` + claudeCall + `","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"user","content":"go"},{"role":"assistant","content":[{"type":"tool_use","id":"` + claudeResult + `","name":"f","input":{}}]},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"` + claudeResult + `","content":"ok"}]}]}`,
			},
			traceGuardCase{
				name: "gemini/" + mode, protocol: trace.ClientProtocolGemini, path: "/v1beta/models/" + traceGuardModel + geminiAction,
				resultID: geminiResult, callID: geminiCall,
				body: `{"tools":[{"functionDeclarations":[{"name":"` + geminiCall + `"}]}],"contents":[` +
					`{"role":"user","parts":[{"text":"go"}]},{"role":"model","parts":[{"functionCall":{"id":"` + geminiResult + `","name":"f","args":{}}}]},` +
					`{"role":"user","parts":[{"functionResponse":{"id":"` + geminiResult + `","name":"f","response":{"output":"ok"}}}]}]}`,
			},
		)
	}

	for _, tc := range cases {
		request := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("User-Agent", "trace-guard/1.0")
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusOK {
			t.Fatalf("%s: status %d, body %s", tc.name, recorder.Code, recorder.Body.String())
		}
	}

	events := waitForTraceLines(t, traceDir, len(cases))
	for _, tc := range cases {
		var matched []string
		for _, line := range events {
			if hasToolCall(line, "call", tc.callID) {
				matched = append(matched, line)
			}
		}
		if len(matched) != 1 {
			t.Errorf("%s: %d trace events carry call %s, want 1", tc.name, len(matched), tc.callID)
			continue
		}
		event := matched[0]
		if !hasToolCall(event, "result", tc.resultID) {
			t.Errorf("%s: event lacks result %s: %s", tc.name, tc.resultID, event)
		}
		if got := ojson.Get(event, "client_protocol").String(); got != string(tc.protocol) {
			t.Errorf("%s: client_protocol = %q, want %q", tc.name, got, tc.protocol)
		}
	}
}

func hasToolCall(line, kind, callID string) bool {
	found := false
	ojson.Get(line, "tool_calls").ForEach(func(_, toolCall ojson.Result) bool {
		found = toolCall.Get("kind").String() == kind && toolCall.Get("call_id").String() == callID
		return !found
	})
	return found
}

// waitForTraceLines polls the day's trace file: usage Records reach the trace
// plugin on the usage manager's goroutine, after the HTTP response completes.
func waitForTraceLines(t *testing.T, dir string, want int) []string {
	t.Helper()
	path := filepath.Join(dir, "traces-"+time.Now().UTC().Format("2006-01-02")+".jsonl")
	deadline := time.Now().Add(traceGuardDeadline)
	var lines []string
	for time.Now().Before(deadline) {
		lines = readCompleteLines(t, path)
		if len(lines) >= want {
			return lines
		}
		time.Sleep(traceGuardWaitStep)
	}
	t.Fatalf("trace file has %d events after %s, want %d: %v", len(lines), traceGuardDeadline, want, lines)
	return nil
}

func readCompleteLines(t *testing.T, path string) []string {
	t.Helper()
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("open trace file: %v", err)
	}
	defer func() { _ = file.Close() }()
	var lines []string
	reader := bufio.NewReader(file)
	for {
		line, errRead := reader.ReadString('\n')
		if errRead != nil {
			return lines
		}
		lines = append(lines, strings.TrimSpace(line))
	}
}

// newTraceGuardRouter serves the four client protocols through the auth
// manager, with executor as the only credential for model.
func newTraceGuardRouter(t *testing.T, executor coreauth.ProviderExecutor, model string) *gin.Engine {
	t.Helper()
	authID := executor.Identifier() + "-auth"
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
	auth := &coreauth.Auth{ID: authID, Provider: executor.Identifier(), Status: coreauth.StatusActive}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(authID, executor.Identifier(), []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(authID) })

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	router := gin.New()
	router.POST("/v1/chat/completions", openai.NewOpenAIAPIHandler(base).ChatCompletions)
	router.POST("/v1/responses", openai.NewOpenAIResponsesAPIHandler(base).Responses)
	router.POST("/v1/messages", claude.NewClaudeCodeAPIHandler(base).ClaudeMessages)
	router.POST("/v1beta/models/*action", gemini.NewGeminiAPIHandler(base).GeminiHandler)
	return router
}

// traceGuardExecutor answers in the client's own protocol with one tool call
// and publishes a usage Record the way real executors do.
type traceGuardExecutor struct{}

func (*traceGuardExecutor) Identifier() string { return "trace-guard" }

func (e *traceGuardExecutor) Execute(ctx context.Context, auth *coreauth.Auth, req coreexecutor.Request, opts coreexecutor.Options) (coreexecutor.Response, error) {
	reporter := helps.NewUsageReporter(ctx, e.Identifier(), req.Model, auth)
	defer reporter.Publish(ctx, coreusage.Detail{InputTokens: 1, OutputTokens: 1})
	callID := guardCallID(opts.OriginalRequest)
	var body string
	switch opts.SourceFormat.String() {
	case "openai":
		body = `{"id":"c","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":"` + callID + `","type":"function","function":{"name":"f","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}`
	case "openai-response":
		body = `{"id":"resp","object":"response","status":"completed","output":[{"type":"function_call","call_id":"` + callID + `","name":"f","arguments":"{}"}]}`
	case "claude":
		body = `{"id":"msg","type":"message","role":"assistant","content":[{"type":"tool_use","id":"` + callID + `","name":"f","input":{}}],"stop_reason":"tool_use"}`
	case "gemini":
		body = guardGeminiResponse(callID)
	default:
		return coreexecutor.Response{}, errors.New("unexpected source format " + opts.SourceFormat.String())
	}
	return coreexecutor.Response{Payload: []byte(body)}, nil
}

func (e *traceGuardExecutor) ExecuteStream(ctx context.Context, auth *coreauth.Auth, req coreexecutor.Request, opts coreexecutor.Options) (*coreexecutor.StreamResult, error) {
	callID := guardCallID(opts.OriginalRequest)
	var chunks []string
	switch opts.SourceFormat.String() {
	case "openai":
		chunks = []string{
			`{"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"` + callID + `","type":"function","function":{"name":"f","arguments":""}}]}}]}`,
			`{"id":"c","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{}"}}]},"finish_reason":"tool_calls"}]}`,
		}
	case "openai-response":
		chunks = []string{
			"event: response.created\ndata: {\"type\":\"response.created\",\"sequence_number\":0,\"response\":{\"id\":\"resp\",\"object\":\"response\",\"status\":\"in_progress\",\"output\":[]}}\n\n",
			"event: response.output_item.done\ndata: {\"type\":\"response.output_item.done\",\"sequence_number\":1,\"output_index\":0,\"item\":{\"type\":\"function_call\",\"call_id\":\"" + callID + "\",\"name\":\"f\",\"arguments\":\"{}\"}}\n\n",
			"event: response.completed\ndata: {\"type\":\"response.completed\",\"sequence_number\":2,\"response\":{\"id\":\"resp\",\"object\":\"response\",\"status\":\"completed\",\"output\":[]}}\n\n",
		}
	case "claude":
		chunks = []string{
			"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[]}}\n\n",
			"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"" + callID + "\",\"name\":\"f\",\"input\":{}}}\n\n",
			"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{}\"}}\n\n",
			"event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
			"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
		}
	case "gemini":
		chunks = []string{guardGeminiResponse(callID)}
	default:
		return nil, errors.New("unexpected source format " + opts.SourceFormat.String())
	}
	out := make(chan coreexecutor.StreamChunk)
	go func() {
		defer close(out)
		reporter := helps.NewUsageReporter(ctx, e.Identifier(), req.Model, auth)
		defer reporter.Publish(ctx, coreusage.Detail{InputTokens: 1, OutputTokens: 1})
		for _, chunk := range chunks {
			select {
			case out <- coreexecutor.StreamChunk{Payload: []byte(chunk)}:
			case <-ctx.Done():
				return
			}
		}
	}()
	return &coreexecutor.StreamResult{Chunks: out}, nil
}

func guardGeminiResponse(callID string) string {
	return `{"candidates":[{"content":{"role":"model","parts":[{"functionCall":{"id":"` + callID + `","name":"f","args":{}}}]},"finishReason":"STOP"}]}`
}

// guardCallID reads the tool name the test planted in the request, which is
// the call id the response must carry.
func guardCallID(request []byte) string {
	for _, path := range []string{"tools.0.function.name", "tools.0.name", "tools.0.functionDeclarations.0.name"} {
		if name := ojson.GetBytesNoCopy(request, path).String(); name != "" {
			return name
		}
	}
	return ""
}

func (*traceGuardExecutor) Refresh(_ context.Context, auth *coreauth.Auth) (*coreauth.Auth, error) {
	return auth, nil
}

func (*traceGuardExecutor) CountTokens(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, errors.New("not implemented")
}

func (*traceGuardExecutor) HttpRequest(context.Context, *coreauth.Auth, *http.Request) (*http.Response, error) {
	return nil, errors.New("not implemented")
}
