package management

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/trace"
)

func traceRequest(t *testing.T, handle func(*Handler, *gin.Context), query string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodGet, "/v8/management/observability/traces/requests?"+query, nil)
	handle(&Handler{}, c)
	return rec
}

func TestParseTraceFilterReadsEveryParameter(t *testing.T) {
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodGet,
		"/x?key_name=laptop-claude-code&session_id=6F1C0D2E-1A2B-4C3D-8E4F-5A6B7C8D9E0F&errors=true&before=2026-12-20T09:30:00.123456Z&limit=25", nil)
	got, err := parseTraceFilter(c)
	if err != nil {
		t.Fatal(err)
	}
	want := trace.Filter{
		KeyName: "laptop-claude-code",
		// Session ids are matched in the lowercase form capture stores.
		SessionID:  "6f1c0d2e-1a2b-4c3d-8e4f-5a6b7c8d9e0f",
		ErrorsOnly: true,
		Before:     time.Date(2026, 12, 20, 9, 30, 0, 123456000, time.UTC),
		Limit:      25,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("filter = %+v, want %+v", got, want)
	}
}

func TestTraceEndpointsRejectBadParameters(t *testing.T) {
	for _, query := range []string{
		"errors=maybe",
		"before=yesterday",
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
