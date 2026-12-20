package trace

import (
	"reflect"
	"strings"
	"testing"
)

// Fixtures follow the client-protocol shapes the proxy emitted in the S0 spike
// (spike/stream-toolcalls, spike/s0/tap-output.log): bare JSON chunks for
// OpenAI Chat and Gemini, SSE text for Claude and Responses.

type parserCase struct {
	name        string
	request     string
	response    []string
	wantResults []ToolCall
	wantCalls   []ToolCall
}

func runParserCases(t *testing.T, protocol ClientProtocol, cases []parserCase) {
	t.Helper()
	parser, ok := toolCallParsers[protocol]
	if !ok {
		t.Fatalf("no parser registered for %q", protocol)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := parser.requestResults([]byte(tc.request)); !sameToolCalls(got, tc.wantResults) {
				t.Fatalf("results = %+v, want %+v", got, tc.wantResults)
			}
			reader := newResponseReader(parser)
			for _, chunk := range tc.response {
				reader.observe([]byte(chunk))
			}
			if got := reader.toolCalls(); !sameToolCalls(got, tc.wantCalls) {
				t.Fatalf("calls = %+v, want %+v", got, tc.wantCalls)
			}
		})
	}
}

func sameToolCalls(got, want []ToolCall) bool {
	if len(got) == 0 && len(want) == 0 {
		return true
	}
	return reflect.DeepEqual(got, want)
}

func call(id, name, args string) ToolCall {
	return ToolCall{Kind: ToolCallKindCall, CallID: id, Name: name, Arguments: args}
}

func result(id string) ToolCall {
	return ToolCall{Kind: ToolCallKindResult, CallID: id}
}

func TestOpenAIChatParser(t *testing.T) {
	const callID = "call_c9bfd1ef17b74fcbac50e23b4fb2debe"
	runParserCases(t, ClientProtocolOpenAIChat, []parserCase{
		{
			name:    "stream call assembled from deltas",
			request: `{"model":"m","messages":[{"role":"user","content":"weather in Paris?"}],"tools":[{"type":"function","function":{"name":"get_weather"}}]}`,
			response: []string{
				`{"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":null,"tool_calls":null}}]}`,
				`{"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"` + callID + `","type":"function","function":{"name":"get_weather","arguments":""}}]}}]}`,
				`{"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"city\":"}}]}}]}`,
				`{"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"Paris\"}"}}]}}]}`,
				`{"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":60,"completion_tokens":18}}`,
			},
			wantCalls: []ToolCall{call(callID, "get_weather", `{"city":"Paris"}`)},
		},
		{
			name:      "non-stream call",
			request:   `{"messages":[{"role":"user","content":"weather?"}]}`,
			response:  []string{`{"id":"c2","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":"call_7605","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"Paris\"}"}}]},"finish_reason":"tool_calls"}]}`},
			wantCalls: []ToolCall{call("call_7605", "get_weather", `{"city":"Paris"}`)},
		},
		{
			name:     "null tool_calls records nothing",
			request:  `{"messages":[{"role":"user","content":"hi"}]}`,
			response: []string{`{"id":"c3","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"It is sunny.","tool_calls":null},"finish_reason":"stop"}]}`},
		},
		{
			name: "only the trailing results are recorded",
			request: `{"messages":[` +
				`{"role":"user","content":"start"},` +
				`{"role":"assistant","tool_calls":[{"id":"call_old","type":"function","function":{"name":"ls","arguments":"{}"}}]},` +
				`{"role":"tool","tool_call_id":"call_old","content":"a.txt"},` +
				`{"role":"assistant","tool_calls":[{"id":"call_a","type":"function","function":{"name":"cat","arguments":"{}"}},{"id":"call_b","type":"function","function":{"name":"cat","arguments":"{}"}}]},` +
				`{"role":"tool","tool_call_id":"call_a","content":"x"},` +
				`{"role":"tool","tool_call_id":"call_b","content":"y"}]}`,
			wantResults: []ToolCall{result("call_a"), result("call_b")},
		},
		{
			// With n > 1, each chunk may carry one choice at array position 0.
			name: "multi-choice stream keys calls by the declared choice index",
			response: []string{
				`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_c0","function":{"name":"f","arguments":"{\"a\":"}}]}}]}`,
				`{"choices":[{"index":1,"delta":{"tool_calls":[{"index":0,"id":"call_c1","function":{"name":"g","arguments":"{\"b\":"}}]}}]}`,
				`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"1}"}}]}}]}`,
				`{"choices":[{"index":1,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"2}"}}]}}]}`,
			},
			wantCalls: []ToolCall{call("call_c0", "f", `{"a":1}`), call("call_c1", "g", `{"b":2}`)},
		},
		{
			name:    "a new user turn after the assistant reply carries no results",
			request: `{"messages":[{"role":"assistant","tool_calls":[{"id":"call_a"}]},{"role":"tool","tool_call_id":"call_a"},{"role":"assistant","content":"done"},{"role":"user","content":"thanks"}]}`,
		},
	})
}

func TestOpenAIResponsesParser(t *testing.T) {
	const callID = "call_7f4a8061cd5b476b9914816c6782ab8a"
	runParserCases(t, ClientProtocolOpenAIResponses, []parserCase{
		{
			name:    "stream call from output_item.done split across chunks",
			request: `{"model":"m","input":[{"role":"user","content":"weather in Paris?"}]}`,
			response: []string{
				"event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\",\"output\":[]}}\n\n",
				"event: response.output_item.added\ndata: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"call_id\":\"" + callID + "\",\"name\":\"get_weather\",\"arguments\":\"\"}}\n\n",
				"event: response.function_call_arguments.delta\ndata: {\"type\":\"response.function_call_arguments.delta\",\"delta\":\"{\\\"city\\\":\\\"Paris\\\"}\"}\n\n",
				"event: response.output_item.done\ndata: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"call_id\":\"" + callID,
				"\",\"name\":\"get_weather\",\"arguments\":\"{\\\"city\\\":\\\"Paris\\\"}\"}}\n\n",
				"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"output\":[{\"type\":\"function_call\",\"call_id\":\"" + callID + "\",\"name\":\"get_weather\",\"arguments\":\"{}\"}]}}\n\n",
			},
			wantCalls: []ToolCall{call(callID, "get_weather", `{"city":"Paris"}`)},
		},
		{
			// The native Codex stream hands the hook one SSE line per chunk; the
			// handler adds the framing newlines after the hook.
			name: "stream of unframed one-line chunks",
			response: []string{
				"event: response.output_item.done",
				`data: {"type":"response.output_item.done","output_index":0,"item":{"type":"function_call","call_id":"call_a","name":"cat","arguments":"{}"}}`,
				"",
				"event: response.output_item.done",
				`data: {"type":"response.output_item.done","output_index":1,"item":{"type":"function_call","call_id":"call_b","name":"ls","arguments":"{}"}}`,
				"",
			},
			wantCalls: []ToolCall{call("call_a", "cat", `{}`), call("call_b", "ls", `{}`)},
		},
		{
			name: "a stream broken before output_item.done keeps the call",
			response: []string{
				"data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"function_call\",\"call_id\":\"call_cut\",\"name\":\"cat\",\"arguments\":\"\"}}\n\n",
				"data: {\"type\":\"response.function_call_arguments.delta\",\"output_index\":0,\"delta\":\"{\\\"path\\\":\"}\n\n",
				"data: {\"type\":\"response.function_call_arguments.delta\",\"output_index\":0,\"delta\":\"\\\"a\\\"}\"}\n\n",
			},
			wantCalls: []ToolCall{call("call_cut", "cat", `{"path":"a"}`)},
		},
		{
			name:      "non-stream response object",
			request:   `{"input":"weather?"}`,
			response:  []string{`{"id":"resp_2","object":"response","output":[{"type":"reasoning","summary":[]},{"type":"function_call","call_id":"call_8145","name":"get_weather","arguments":"{\"city\":\"Paris\"}"}]}`},
			wantCalls: []ToolCall{call("call_8145", "get_weather", `{"city":"Paris"}`)},
		},
		{
			name:      "custom tool input is stored as a JSON string",
			response:  []string{`{"object":"response","output":[{"type":"custom_tool_call","call_id":"call_patch","name":"apply_patch","input":"*** Begin Patch"}]}`},
			wantCalls: []ToolCall{call("call_patch", "apply_patch", `"*** Begin Patch"`)},
		},
		{
			name: "only outputs after the latest model turn are recorded",
			request: `{"input":[` +
				`{"role":"user","content":"start"},` +
				`{"type":"function_call","call_id":"call_old","name":"ls","arguments":"{}"},` +
				`{"type":"function_call_output","call_id":"call_old","output":"a.txt"},` +
				`{"type":"reasoning","summary":[]},` +
				`{"type":"function_call","call_id":"call_new","name":"cat","arguments":"{}"},` +
				`{"type":"function_call_output","call_id":"call_new","output":"x"}]}`,
			wantResults: []ToolCall{result("call_new")},
		},
		{
			// Codex CLI sends each parallel call followed by its own output.
			name: "interleaved parallel calls record every output",
			request: `{"input":[` +
				`{"role":"user","content":"read both"},` +
				`{"type":"reasoning","summary":[]},` +
				`{"type":"function_call","call_id":"call_a","name":"cat","arguments":"{}"},` +
				`{"type":"function_call_output","call_id":"call_a","output":"x"},` +
				`{"type":"function_call","call_id":"call_b","name":"cat","arguments":"{}"},` +
				`{"type":"function_call_output","call_id":"call_b","output":"y"}]}`,
			wantResults: []ToolCall{result("call_a"), result("call_b")},
		},
		{
			name: "grouped parallel calls record every output",
			request: `{"input":[` +
				`{"role":"user","content":"read both"},` +
				`{"type":"reasoning","summary":[]},` +
				`{"type":"function_call","call_id":"call_a","name":"cat","arguments":"{}"},` +
				`{"type":"custom_tool_call","call_id":"call_b","name":"apply_patch","input":"*** Begin Patch"},` +
				`{"type":"function_call_output","call_id":"call_a","output":"x"},` +
				`{"type":"custom_tool_call_output","call_id":"call_b","output":"done"}]}`,
			wantResults: []ToolCall{result("call_a"), result("call_b")},
		},
		{
			name: "an assistant message ends the run of outputs",
			request: `{"input":[` +
				`{"type":"function_call","call_id":"call_old","name":"ls","arguments":"{}"},` +
				`{"type":"function_call_output","call_id":"call_old","output":"a.txt"},` +
				`{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Listed."}]},` +
				`{"type":"function_call","call_id":"call_new","name":"cat","arguments":"{}"},` +
				`{"type":"function_call_output","call_id":"call_new","output":"x"}]}`,
			wantResults: []ToolCall{result("call_new")},
		},
		{
			// A user can steer while tools finish; that message is not a model turn.
			name: "a user message after the outputs keeps them",
			request: `{"input":[` +
				`{"type":"reasoning","summary":[]},` +
				`{"type":"function_call","call_id":"call_a","name":"cat","arguments":"{}"},` +
				`{"type":"function_call_output","call_id":"call_a","output":"x"},` +
				`{"type":"message","role":"user","content":[{"type":"input_text","text":"also check b"}]}]}`,
			wantResults: []ToolCall{result("call_a")},
		},
		{
			name: "user steering between parallel outputs keeps every output",
			request: `{"input":[` +
				`{"type":"reasoning","summary":[]},` +
				`{"type":"function_call","call_id":"call_a","name":"cat","arguments":"{}"},` +
				`{"type":"function_call_output","call_id":"call_a","output":"x"},` +
				`{"role":"user","content":"keep going"},` +
				`{"type":"function_call","call_id":"call_b","name":"cat","arguments":"{}"},` +
				`{"type":"function_call_output","call_id":"call_b","output":"y"}]}`,
			wantResults: []ToolCall{result("call_a"), result("call_b")},
		},
		{
			name:    "string input carries no results",
			request: `{"input":"hello"}`,
		},
	})
}

func TestClaudeParser(t *testing.T) {
	const callID = "call_4d995ff4dd3549c5ae64ede192c30d35"
	stream := "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"content\":[]}}\n\n" +
		"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n" +
		"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Checking.\"}}\n\n" +
		"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"" + callID + "\",\"name\":\"get_weather\",\"input\":{}}}\n\n" +
		"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"city\\\":\"}}\n\n" +
		"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"\\\"Paris\\\"}\"}}\n\n" +
		"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":2,\"content_block\":{\"type\":\"tool_use\",\"id\":\"call_noargs\",\"name\":\"now\",\"input\":{}}}\n\n" +
		"event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":2}\n\n" +
		"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
	wantStreamCalls := []ToolCall{call(callID, "get_weather", `{"city":"Paris"}`), call("call_noargs", "now", `{}`)}

	runParserCases(t, ClientProtocolClaude, []parserCase{
		{
			name:      "stream call assembled from input_json_delta",
			request:   `{"model":"m","messages":[{"role":"user","content":"weather in Paris?"}]}`,
			response:  []string{stream},
			wantCalls: wantStreamCalls,
		},
		{
			name:      "stream split at arbitrary byte boundaries",
			response:  splitEvery(stream, 7),
			wantCalls: wantStreamCalls,
		},
		{
			name:      "non-stream message",
			response:  []string{`{"id":"msg_2","type":"message","role":"assistant","content":[{"type":"text","text":"ok"},{"type":"tool_use","id":"call_7333","name":"get_weather","input":{"city":"Paris"}}]}`},
			wantCalls: []ToolCall{call("call_7333", "get_weather", `{"city":"Paris"}`)},
		},
		{
			name: "results from the trailing user message carry is_error",
			request: `{"messages":[` +
				`{"role":"user","content":"start"},` +
				`{"role":"assistant","content":[{"type":"tool_use","id":"call_old","name":"ls","input":{}}]},` +
				`{"role":"user","content":[{"type":"tool_result","tool_use_id":"call_old","content":"a.txt"}]},` +
				`{"role":"assistant","content":[{"type":"tool_use","id":"call_ok","name":"cat","input":{}},{"type":"tool_use","id":"call_bad","name":"cat","input":{}}]},` +
				`{"role":"user","content":[{"type":"tool_result","tool_use_id":"call_ok","content":"x"},{"type":"tool_result","tool_use_id":"call_bad","is_error":true,"content":"denied"},{"type":"text","text":"continue"}]}]}`,
			wantResults: []ToolCall{result("call_ok"), {Kind: ToolCallKindResult, CallID: "call_bad", IsError: true}},
		},
		{
			name:    "string content carries no results",
			request: `{"messages":[{"role":"user","content":"hello"}]}`,
		},
	})
}

func TestGeminiParser(t *testing.T) {
	runParserCases(t, ClientProtocolGemini, []parserCase{
		{
			name:    "stream call arrives whole in the first chunk",
			request: `{"contents":[{"role":"user","parts":[{"text":"weather in Paris?"}]}]}`,
			response: []string{
				`{"candidates":[{"content":{"role":"model","parts":[{"functionCall":{"id":"call_9cb1","name":"get_weather","args":{"city":"Paris"}}}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":60}}`,
			},
			wantCalls: []ToolCall{call("call_9cb1", "get_weather", `{"city":"Paris"}`)},
		},
		{
			name:      "calls without ids keep CallID empty",
			response:  []string{`{"candidates":[{"content":{"role":"model","parts":[{"functionCall":{"name":"a","args":{}}},{"functionCall":{"name":"b","args":{"x":1}}}]}}]}`},
			wantCalls: []ToolCall{call("", "a", `{}`), call("", "b", `{"x":1}`)},
		},
		{
			name: "trailing function responses with name, error, and missing id",
			request: `{"contents":[` +
				`{"role":"user","parts":[{"text":"start"}]},` +
				`{"role":"model","parts":[{"functionCall":{"id":"call_old","name":"ls","args":{}}}]},` +
				`{"role":"user","parts":[{"functionResponse":{"id":"call_old","name":"ls","response":{"output":"a"}}}]},` +
				`{"role":"model","parts":[{"functionCall":{"name":"cat","args":{}}},{"functionCall":{"id":"call_err","name":"rm","args":{}}}]},` +
				`{"role":"user","parts":[{"functionResponse":{"name":"cat","response":{"output":"x"}}},{"functionResponse":{"id":"call_err","name":"rm","response":{"error":"denied"}}}]}]}`,
			wantResults: []ToolCall{
				{Kind: ToolCallKindResult, Name: "cat"},
				{Kind: ToolCallKindResult, CallID: "call_err", Name: "rm", IsError: true},
			},
		},
		{
			// The Gemini request translator accepts snake_case parts too.
			name: "snake_case function responses",
			request: `{"contents":[` +
				`{"role":"model","parts":[{"function_call":{"id":"call_a","name":"cat","args":{}}}]},` +
				`{"role":"user","parts":[{"function_response":{"id":"call_a","name":"cat","response":{"error":"missing"}}}]}]}`,
			wantResults: []ToolCall{{Kind: ToolCallKindResult, CallID: "call_a", Name: "cat", IsError: true}},
		},
	})
}

func TestUnknownProtocolHasNoParser(t *testing.T) {
	if _, ok := toolCallParsers[ClientProtocol("openai-image")]; ok {
		t.Fatal("unexpected parser for an unknown protocol")
	}
}

func TestStreamedArgumentsAreCapped(t *testing.T) {
	reader := newResponseReader(toolCallParsers[ClientProtocolOpenAIChat])
	reader.observe([]byte(`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_big","function":{"name":"write","arguments":""}}]}}]}`))
	fragment := `{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"` + strings.Repeat("a", 1024) + `"}}]}}]}`
	for range 4 * maxToolArgumentBytes / 1024 {
		reader.observe([]byte(fragment))
	}
	calls := reader.toolCalls()
	if len(calls) != 1 || !calls[0].Truncated || len(calls[0].Arguments) != maxToolArgumentBytes {
		t.Fatalf("calls = %d, truncated=%v len=%d; want one truncated call of %d bytes", len(calls), calls[0].Truncated, len(calls[0].Arguments), maxToolArgumentBytes)
	}
	if held := len(reader.calls.order[0].args); held > maxStoredArgumentBytes {
		t.Fatalf("reader held %d argument bytes, want at most %d", held, maxStoredArgumentBytes)
	}
}

func TestOverlongSSELineIsSkippedNotBuffered(t *testing.T) {
	reader := newResponseReader(toolCallParsers[ClientProtocolOpenAIResponses])
	reader.observe([]byte("data: {\"type\":\"response.completed\",\"response\":{\"text\":\""))
	reader.observe([]byte(strings.Repeat("x", maxPendingLineBytes)))
	if len(reader.partial) != 0 {
		t.Fatalf("reader held %d bytes of an overlong line", len(reader.partial))
	}
	reader.observe([]byte("\"}}\n\n" +
		"data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"call_id\":\"call_after\",\"name\":\"f\",\"arguments\":\"{}\"}}\n\n"))
	if got := reader.toolCalls(); !sameToolCalls(got, []ToolCall{call("call_after", "f", `{}`)}) {
		t.Fatalf("calls after skipped line = %+v", got)
	}
}

func splitEvery(s string, size int) []string {
	var parts []string
	for len(s) > size {
		parts = append(parts, s[:size])
		s = s[size:]
	}
	return append(parts, s)
}
