package trace

import (
	"bytes"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/MoeForge/moego/ojson"
	translatorcommon "github.com/router-for-me/CLIProxyAPI/v8/internal/translator/common"
)

// maxPendingLineBytes bounds the partial SSE line held between stream chunks.
// A longer line (for example a Responses "response.completed" event carrying
// the whole output) is skipped up to its newline instead of buffered.
const maxPendingLineBytes = 1 << 20

// maxStoredArgumentBytes is how much argument text a call keeps while it
// streams: enough for capToolArguments to cut at maxToolArgumentBytes on a
// rune boundary and mark the call truncated.
const maxStoredArgumentBytes = maxToolArgumentBytes + utf8.UTFMax

var sseDataPrefix = []byte("data:")

// toolCallParser reads tool activity for one client protocol.
type toolCallParser struct {
	// requestResults returns the tool results a request body sends for the
	// first time: those after the latest turn boundary. Older results are
	// replayed history and were recorded by an earlier request.
	requestResults func(body []byte) []ToolCall
	// responseEvent folds one response JSON object (a whole non-stream body or
	// one stream event) into the calls seen so far.
	responseEvent func(calls *callAccumulator, event ojson.Result)
}

// toolCallParsers maps each client protocol to its parser. A protocol missing
// here records no tool calls.
var toolCallParsers = map[ClientProtocol]toolCallParser{
	ClientProtocolOpenAIChat:      {requestResults: openAIChatResults, responseEvent: openAIChatEvent},
	ClientProtocolOpenAIResponses: {requestResults: openAIResponsesResults, responseEvent: openAIResponsesEvent},
	ClientProtocolClaude:          {requestResults: claudeResults, responseEvent: claudeEvent},
	ClientProtocolGemini:          {requestResults: geminiResults, responseEvent: geminiEvent},
}

// responseReader feeds response bytes to a protocol parser. Bare JSON chunks
// parse directly; SSE text is split into lines, keeping only the partial last
// line between chunks. Some producers (the native Codex stream) send one whole
// SSE line per chunk with no newline and add the framing after the hook, so a
// chunk end can also end a line; settlePartial decides that.
type responseReader struct {
	parser   toolCallParser
	calls    callAccumulator
	partial  []byte
	skipping bool
}

func newResponseReader(parser toolCallParser) *responseReader {
	return &responseReader{parser: parser}
}

func (r *responseReader) observe(chunk []byte) {
	if len(r.partial) == 0 && !r.skipping {
		if trimmed := bytes.TrimSpace(chunk); len(trimmed) > 0 && trimmed[0] == '{' && ojson.ValidBytes(trimmed) {
			r.event(trimmed)
			return
		}
	}
	for len(chunk) > 0 {
		newline := bytes.IndexByte(chunk, '\n')
		if newline < 0 {
			r.holdPartial(chunk)
			r.settlePartial()
			return
		}
		if r.skipping {
			r.skipping = false
		} else if len(r.partial) > 0 {
			r.partial = append(r.partial, chunk[:newline]...)
			r.line(r.partial)
			r.partial = r.partial[:0]
		} else {
			r.line(chunk[:newline])
		}
		chunk = chunk[newline+1:]
	}
}

func (r *responseReader) holdPartial(fragment []byte) {
	if r.skipping {
		return
	}
	if len(r.partial)+len(fragment) > maxPendingLineBytes {
		r.partial = r.partial[:0]
		r.skipping = true
		return
	}
	r.partial = append(r.partial, fragment...)
}

// settlePartial runs when a chunk ends mid-line. A held data line whose JSON
// object is already complete is parsed now. A held line that can no longer
// become an object data line (event:, id:, a comment, data: [DONE]) is dropped
// so it never prefixes the next chunk's line. Anything else may be a fragment
// and waits for more bytes.
func (r *responseReader) settlePartial() {
	if r.skipping || len(r.partial) == 0 {
		return
	}
	held := bytes.TrimSpace(r.partial)
	payload, isData := bytes.CutPrefix(held, sseDataPrefix)
	if !isData {
		if !bytes.HasPrefix(sseDataPrefix, held) {
			r.partial = r.partial[:0]
		}
		return
	}
	payload = bytes.TrimSpace(payload)
	switch {
	case len(payload) == 0:
		return
	case payload[0] != '{':
		r.partial = r.partial[:0]
	case ojson.ValidBytes(payload):
		r.event(payload)
		r.partial = r.partial[:0]
	}
}

func (r *responseReader) line(line []byte) {
	payload, ok := bytes.CutPrefix(bytes.TrimSpace(line), sseDataPrefix)
	if !ok {
		return
	}
	if payload = bytes.TrimSpace(payload); len(payload) > 0 && payload[0] == '{' {
		r.event(payload)
	}
}

func (r *responseReader) event(payload []byte) {
	r.parser.responseEvent(&r.calls, ojson.ParseBytes(payload))
}

// toolCalls returns the calls seen so far, with arguments capped.
func (r *responseReader) toolCalls() []ToolCall {
	return r.calls.toolCalls()
}

// callAccumulator assembles calls whose id, name, and arguments may arrive
// across several stream events. Calls keep first-seen order.
type callAccumulator struct {
	order []*partialCall
	byKey map[string]*partialCall
}

type partialCall struct {
	callID string
	name   string
	args   []byte
	// defaultArgs is used when no argument text streamed in.
	defaultArgs string
}

// call returns the call for key, creating it on first sight.
func (a *callAccumulator) call(key string) *partialCall {
	if existing := a.byKey[key]; existing != nil {
		return existing
	}
	if a.byKey == nil {
		a.byKey = make(map[string]*partialCall)
	}
	created := &partialCall{}
	a.byKey[key] = created
	a.order = append(a.order, created)
	return created
}

// lookup returns the call for key without creating one.
func (a *callAccumulator) lookup(key string) *partialCall {
	return a.byKey[key]
}

// next creates a call for protocols whose calls arrive whole and carry no key.
func (a *callAccumulator) next() *partialCall {
	return a.call("#" + strconv.Itoa(len(a.order)))
}

func (p *partialCall) appendArgs(fragment string) {
	room := maxStoredArgumentBytes - len(p.args)
	if room <= 0 {
		return
	}
	if len(fragment) > room {
		fragment = fragment[:room]
	}
	p.args = append(p.args, fragment...)
}

func (p *partialCall) setArgs(args string) {
	p.args = p.args[:0]
	p.appendArgs(args)
}

func (p *partialCall) setIdentity(callID, name string) {
	if callID != "" {
		p.callID = callID
	}
	if name != "" {
		p.name = name
	}
}

func (a *callAccumulator) toolCalls() []ToolCall {
	calls := make([]ToolCall, 0, len(a.order))
	for _, p := range a.order {
		args := string(p.args)
		if args == "" {
			args = p.defaultArgs
		}
		calls = append(calls, capToolArguments(ToolCall{
			Kind:      ToolCallKindCall,
			CallID:    p.callID,
			Name:      p.name,
			Arguments: args,
		}))
	}
	return calls
}

// resultsAfter walks entries after the last one isBoundary accepts and
// collects what toResults finds in each.
func resultsAfter(entries ojson.Result, isBoundary func(ojson.Result) bool, toResults func(ojson.Result, []ToolCall) []ToolCall) []ToolCall {
	if !entries.IsArray() {
		return nil
	}
	items := entries.Array()
	start := 0
	for i := len(items) - 1; i >= 0; i-- {
		if isBoundary(items[i]) {
			start = i + 1
			break
		}
	}
	var results []ToolCall
	for _, item := range items[start:] {
		results = toResults(item, results)
	}
	return results
}

func hasRole(role string) func(ojson.Result) bool {
	return func(entry ojson.Result) bool { return entry.Get("role").String() == role }
}

// OpenAI Chat Completions.

func openAIChatResults(body []byte) []ToolCall {
	return resultsAfter(ojson.GetBytesNoCopy(body, "messages"), hasRole("assistant"), func(message ojson.Result, results []ToolCall) []ToolCall {
		if message.Get("role").String() != "tool" {
			return results
		}
		return append(results, ToolCall{Kind: ToolCallKindResult, CallID: message.Get("tool_call_id").String()})
	})
}

func openAIChatEvent(calls *callAccumulator, event ojson.Result) {
	event.Get("choices").ForEach(func(position, choice ojson.Result) bool {
		// With n > 1 a stream chunk may carry one choice at position 0, so the
		// declared index is what ties a choice's deltas together.
		choiceIndex := choice.Get("index")
		if !choiceIndex.Exists() {
			choiceIndex = position
		}
		toolCalls := choice.Get("delta.tool_calls")
		if !toolCalls.IsArray() {
			toolCalls = choice.Get("message.tool_calls")
		}
		if !toolCalls.IsArray() {
			return true
		}
		toolCalls.ForEach(func(callPosition, toolCall ojson.Result) bool {
			// Stream deltas carry an index; a non-stream message lists calls in order.
			index := toolCall.Get("index")
			if !index.Exists() {
				index = callPosition
			}
			call := calls.call(choiceIndex.String() + "/" + index.String())
			call.setIdentity(toolCall.Get("id").String(), toolCall.Get("function.name").String())
			call.appendArgs(toolCall.Get("function.arguments").String())
			return true
		})
		return true
	})
}

// OpenAI Responses.

const (
	responsesOutputItemAdded = "response.output_item.added"
	responsesOutputItemDone  = "response.output_item.done"
	responsesArgumentsDelta  = "response.function_call_arguments.delta"
	responsesCallOutputTail  = "_call_output"
	responsesCallTail        = "_call"
	responsesAssistantRole   = "assistant"
)

// openAIResponsesResults records the outputs in the trailing run of call and
// output items. Responses input has no per-turn wrapper, and clients send
// parallel calls either grouped or interleaved with their outputs, so a call
// item cannot mark a turn. The run ends at the latest model-authored item
// that is not a call: reasoning or an assistant message. User, system, and
// developer messages do not end it, because a user can steer while tools
// finish.
func openAIResponsesResults(body []byte) []ToolCall {
	endsToolRun := func(item ojson.Result) bool {
		itemType := item.Get("type").String()
		if strings.HasSuffix(itemType, responsesCallTail) || strings.HasSuffix(itemType, responsesCallOutputTail) {
			return false
		}
		if role := item.Get("role").String(); role != "" {
			return role == responsesAssistantRole
		}
		return true
	}
	return resultsAfter(ojson.GetBytesNoCopy(body, "input"), endsToolRun, func(item ojson.Result, results []ToolCall) []ToolCall {
		if !strings.HasSuffix(item.Get("type").String(), responsesCallOutputTail) {
			return results
		}
		return append(results, ToolCall{Kind: ToolCallKindResult, CallID: item.Get("call_id").String()})
	})
}

// openAIResponsesEvent keys each call by its output index. A stream builds the
// call from output_item.added and its argument deltas, so a stream that breaks
// before output_item.done still keeps it; the done item then replaces the
// arguments with the final text. Custom tool input deltas are raw text, not
// the JSON string Arguments holds, so that input arrives only with done.
func openAIResponsesEvent(calls *callAccumulator, event ojson.Result) {
	switch event.Get("type").String() {
	case responsesOutputItemAdded:
		openAIResponsesItem(calls, event.Get("output_index").String(), event.Get("item"), false)
	case responsesArgumentsDelta:
		if call := calls.lookup(event.Get("output_index").String()); call != nil {
			call.appendArgs(event.Get("delta").String())
		}
	case responsesOutputItemDone:
		openAIResponsesItem(calls, event.Get("output_index").String(), event.Get("item"), true)
	case "":
		// A non-stream body is the response object itself. Stream events always
		// carry a type, so "response.completed" never double-counts calls.
		event.Get("output").ForEach(func(position, item ojson.Result) bool {
			openAIResponsesItem(calls, position.String(), item, true)
			return true
		})
	}
}

// openAIResponsesItem records a call item under key. With complete set, the
// item's arguments are final and replace any streamed so far.
func openAIResponsesItem(calls *callAccumulator, key string, item ojson.Result, complete bool) {
	var args string
	switch item.Get("type").String() {
	case "function_call":
		args = item.Get("arguments").String()
	case "custom_tool_call":
		// Free-form input is stored as a JSON string so Arguments stays JSON.
		args = item.Get("input").Raw
	default:
		return
	}
	call := calls.call(key)
	call.setIdentity(item.Get("call_id").String(), item.Get("name").String())
	if complete {
		call.setArgs(args)
	}
}

// Claude Messages.

func claudeResults(body []byte) []ToolCall {
	return resultsAfter(ojson.GetBytesNoCopy(body, "messages"), hasRole("assistant"), func(message ojson.Result, results []ToolCall) []ToolCall {
		message.Get("content").ForEach(func(_, block ojson.Result) bool {
			if block.Get("type").String() == "tool_result" {
				results = append(results, ToolCall{
					Kind:    ToolCallKindResult,
					CallID:  block.Get("tool_use_id").String(),
					IsError: block.Get("is_error").Bool(),
				})
			}
			return true
		})
		return results
	})
}

func claudeEvent(calls *callAccumulator, event ojson.Result) {
	switch event.Get("type").String() {
	case "content_block_start":
		block := event.Get("content_block")
		if block.Get("type").String() != "tool_use" {
			return
		}
		call := calls.call(event.Get("index").String())
		call.setIdentity(block.Get("id").String(), block.Get("name").String())
		call.defaultArgs = block.Get("input").Raw
	case "content_block_delta":
		delta := event.Get("delta")
		if delta.Get("type").String() != "input_json_delta" {
			return
		}
		if call := calls.lookup(event.Get("index").String()); call != nil {
			call.appendArgs(delta.Get("partial_json").String())
		}
	case "message":
		event.Get("content").ForEach(func(_, block ojson.Result) bool {
			if block.Get("type").String() == "tool_use" {
				call := calls.next()
				call.setIdentity(block.Get("id").String(), block.Get("name").String())
				call.setArgs(block.Get("input").Raw)
			}
			return true
		})
	}
}

// Gemini generateContent. Calls and responses may lack ids; CallID then stays
// empty rather than being synthesized. Request parts may be camelCase or
// snake_case, as the Gemini request translator accepts both.

func geminiResults(body []byte) []ToolCall {
	return resultsAfter(ojson.GetBytesNoCopy(body, "contents"), hasRole("model"), func(content ojson.Result, results []ToolCall) []ToolCall {
		content.Get("parts").ForEach(func(_, part ojson.Result) bool {
			if response := translatorcommon.GeminiPartFunctionResponse(part); response.IsObject() {
				results = append(results, ToolCall{
					Kind:    ToolCallKindResult,
					CallID:  response.Get("id").String(),
					Name:    response.Get("name").String(),
					IsError: response.Get("response.error").Exists(),
				})
			}
			return true
		})
		return results
	})
}

func geminiEvent(calls *callAccumulator, event ojson.Result) {
	event.Get("candidates").ForEach(func(_, candidate ojson.Result) bool {
		candidate.Get("content.parts").ForEach(func(_, part ojson.Result) bool {
			if functionCall := part.Get("functionCall"); functionCall.IsObject() {
				call := calls.next()
				call.setIdentity(functionCall.Get("id").String(), functionCall.Get("name").String())
				call.setArgs(functionCall.Get("args").Raw)
			}
			return true
		})
		return true
	})
}
