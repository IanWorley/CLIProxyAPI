package management

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/trace"
	coresession "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/session"
	log "github.com/sirupsen/logrus"
)

const (
	traceKeyNameParam   = "key_name"
	traceSessionIDParam = "session_id"
	traceErrorsParam    = "errors"
	traceSinceParam     = "since"
	traceBeforeParam    = "before"
	traceLimitParam     = "limit"

	tracesDisabledMessage = "agent traces are disabled; enable observability.traces.file or observability.traces.postgres and restart"
)

// tracePageResponse is the envelope of every trace read endpoint.
type tracePageResponse[T any] struct {
	Items []T `json:"items"`
	// NextBefore is the before value for the next page (RFC 3339), empty on the last page.
	NextBefore string `json:"next_before"`
	// Since is the window start the page was read with (RFC 3339). Passing it
	// back with each next_before keeps the window fixed across pages.
	Since  string       `json:"since"`
	Source trace.Source `json:"source"`
}

// GetTraceSessions lists sessions by their last request, newest first.
func (h *Handler) GetTraceSessions(c *gin.Context) {
	serveTracePage(c, trace.ActiveReader(), trace.Reader.Sessions)
}

// GetTraceRequests lists trace events newest first.
func (h *Handler) GetTraceRequests(c *gin.Context) {
	serveTracePage(c, trace.ActiveReader(), trace.Reader.Requests)
}

// GetTraceToolCalls lists tool calls joined to their results, newest first.
func (h *Handler) GetTraceToolCalls(c *gin.Context) {
	serveTracePage(c, trace.ActiveReader(), trace.Reader.ToolCalls)
}

// serveTracePage reads one page from reader, which is nil when traces are off.
func serveTracePage[T any](c *gin.Context, reader trace.Reader, read func(trace.Reader, context.Context, trace.Filter) (trace.Page[T], error)) {
	filter, err := parseTraceFilter(c, time.Now())
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if reader == nil {
		c.JSON(http.StatusNotFound, gin.H{"error": tracesDisabledMessage})
		return
	}
	page, err := read(reader, c.Request.Context(), filter)
	if err != nil {
		log.WithError(err).WithField("source", reader.Source()).Error("read agent traces")
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to read agent traces"})
		return
	}
	nextBefore := ""
	if !page.NextBefore.IsZero() {
		nextBefore = page.NextBefore.UTC().Format(time.RFC3339Nano)
	}
	c.JSON(http.StatusOK, tracePageResponse[T]{Items: page.Items, NextBefore: nextBefore,
		Since: filter.Since.UTC().Format(time.RFC3339Nano), Source: reader.Source()})
}

// parseTraceFilter reads the query parameters shared by the trace endpoints
// and resolves the window a read at now covers.
func parseTraceFilter(c *gin.Context, now time.Time) (trace.Filter, error) {
	filter := trace.Filter{
		KeyName: strings.TrimSpace(c.Query(traceKeyNameParam)),
		// Stored session ids are normalized the same way at capture.
		SessionID: coresession.NormalizeToCanonicalUUID(c.Query(traceSessionIDParam)),
	}
	if raw := strings.TrimSpace(c.Query(traceErrorsParam)); raw != "" {
		errorsOnly, err := strconv.ParseBool(raw)
		if err != nil {
			return trace.Filter{}, fmt.Errorf("%s must be true or false", traceErrorsParam)
		}
		filter.ErrorsOnly = errorsOnly
	}
	var since time.Time
	if raw := strings.TrimSpace(c.Query(traceSinceParam)); raw != "" {
		parsed, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			return trace.Filter{}, fmt.Errorf("%s must be an RFC 3339 time such as 2026-12-20T09:30:00Z", traceSinceParam)
		}
		since = parsed
	}
	windowStart, err := trace.WindowStart(since, now)
	if err != nil {
		return trace.Filter{}, fmt.Errorf("%s %w", traceSinceParam, err)
	}
	filter.Since = windowStart
	if raw := strings.TrimSpace(c.Query(traceBeforeParam)); raw != "" {
		before, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			return trace.Filter{}, fmt.Errorf("%s must be an RFC 3339 time such as 2026-12-20T09:30:00Z", traceBeforeParam)
		}
		filter.Before = before
	}
	if raw := strings.TrimSpace(c.Query(traceLimitParam)); raw != "" {
		limit, err := strconv.Atoi(raw)
		if err != nil || limit < 1 {
			return trace.Filter{}, fmt.Errorf("%s must be a whole number from 1 to %d", traceLimitParam, trace.MaxReadLimit)
		}
		// Larger values are capped by the reader rather than rejected.
		filter.Limit = limit
	}
	return filter, nil
}
