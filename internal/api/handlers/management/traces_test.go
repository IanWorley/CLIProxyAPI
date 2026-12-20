package management

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/trace"
)

var traceTestNow = time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

func traceContext(query string) (*gin.Context, *httptest.ResponseRecorder) {
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodGet, "/v8/management/observability/traces/requests?"+query, nil)
	return c, rec
}

func traceRequest(t *testing.T, handle func(*Handler, *gin.Context), query string) *httptest.ResponseRecorder {
	t.Helper()
	c, rec := traceContext(query)
	handle(&Handler{}, c)
	return rec
}

func TestParseTraceFilterReadsEveryParameter(t *testing.T) {
	c, _ := traceContext("key_name=laptop-claude-code&session_id=6F1C0D2E-1A2B-4C3D-8E4F-5A6B7C8D9E0F&errors=true" +
		"&since=2026-12-19T08:00:00.1234567Z&before=2026-12-20T09:30:00.123456Z&limit=25")
	got, err := parseTraceFilter(c, traceTestNow)
	if err != nil {
		t.Fatal(err)
	}
	want := trace.Filter{
		KeyName: "laptop-claude-code",
		// Session ids are matched in the lowercase form capture stores.
		SessionID:  "6f1c0d2e-1a2b-4c3d-8e4f-5a6b7c8d9e0f",
		ErrorsOnly: true,
		// Since is kept at the precision both stores compare at.
		Since:  time.Date(2026, 12, 19, 8, 0, 0, 123456000, time.UTC),
		Before: time.Date(2026, 12, 20, 9, 30, 0, 123456000, time.UTC),
		Limit:  25,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("filter = %+v, want %+v", got, want)
	}
}

func TestTraceEndpointsRejectBadParameters(t *testing.T) {
	for _, query := range []string{
		"errors=maybe",
		"before=yesterday",
		"since=yesterday",
		// Older than the 7-day cap.
		"since=" + time.Now().Add(-trace.MaxTraceWindow-time.Hour).UTC().Format(time.RFC3339),
		"before=2026-12-20",
		"limit=0",
		"limit=-3",
		"limit=ten",
	} {
		rec := traceRequest(t, (*Handler).GetTraceRequests, query)
		param, _, _ := strings.Cut(query, "=")
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), param) {
			t.Errorf("%s: status %d body %s, want 400 naming %s", query, rec.Code, rec.Body.String(), param)
		}
	}
}

func TestTraceEndpointsReturn404WhenTracesAreOff(t *testing.T) {
	for name, handle := range map[string]func(*Handler, *gin.Context){
		"sessions":   (*Handler).GetTraceSessions,
		"requests":   (*Handler).GetTraceRequests,
		"tool-calls": (*Handler).GetTraceToolCalls,
	} {
		rec := traceRequest(t, handle, "limit=1000")
		if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), "observability.traces") {
			t.Errorf("%s: status %d body %s, want 404 naming observability.traces", name, rec.Code, rec.Body.String())
		}
	}
}

func TestParseTraceFilterDefaultsSinceToTheLastDay(t *testing.T) {
	c, _ := traceContext("")
	got, err := parseTraceFilter(c, traceTestNow)
	if err != nil {
		t.Fatal(err)
	}
	if want := traceTestNow.Add(-24 * time.Hour); !got.Since.Equal(want) {
		t.Fatalf("since = %v, want %v", got.Since, want)
	}
}

func TestTraceEndpointsRejectSinceOlderThanSevenDays(t *testing.T) {
	c, _ := traceContext("since=" + traceTestNow.Add(-7*24*time.Hour-time.Second).Format(time.RFC3339))
	if _, err := parseTraceFilter(c, traceTestNow); err == nil || !strings.Contains(err.Error(), "7 days") {
		t.Fatalf("err = %v, want since rejected as older than 7 days", err)
	}
	c, _ = traceContext("since=" + traceTestNow.Add(-7*24*time.Hour).Format(time.RFC3339))
	if _, err := parseTraceFilter(c, traceTestNow); err != nil {
		t.Fatalf("since exactly 7 days ago: %v", err)
	}
}

// pageReader returns one fixed page and records the filter it was asked for.
type pageReader struct {
	filter trace.Filter
	page   trace.Page[trace.TraceEvent]
}

func (r *pageReader) Source() trace.Source { return trace.SourceFile }

func (r *pageReader) Requests(_ context.Context, filter trace.Filter) (trace.Page[trace.TraceEvent], error) {
	r.filter = filter
	return r.page, nil
}

func (r *pageReader) Sessions(context.Context, trace.Filter) (trace.Page[trace.SessionSummary], error) {
	return trace.Page[trace.SessionSummary]{}, nil
}

func (r *pageReader) ToolCalls(context.Context, trace.Filter) (trace.Page[trace.ToolCallRow], error) {
	return trace.Page[trace.ToolCallRow]{}, nil
}

func TestTraceEndpointsEchoTheWindowForTheNextPage(t *testing.T) {
	since := time.Now().Add(-time.Hour).UTC().Truncate(time.Microsecond)
	nextBefore := since.Add(time.Minute)
	reader := &pageReader{page: trace.Page[trace.TraceEvent]{Items: []trace.TraceEvent{}, NextBefore: nextBefore}}
	c, rec := traceContext("since=" + since.Format(time.RFC3339Nano))
	serveTracePage(c, reader, trace.Reader.Requests)
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d body %s", rec.Code, rec.Body.String())
	}
	var body tracePageResponse[trace.TraceEvent]
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if !reader.filter.Since.Equal(since) || body.Since != since.Format(time.RFC3339Nano) ||
		body.NextBefore != nextBefore.Format(time.RFC3339Nano) || body.Source != trace.SourceFile {
		t.Fatalf("read since %v, response %+v; want since %v echoed with next_before %v",
			reader.filter.Since, body, since, nextBefore)
	}
}
