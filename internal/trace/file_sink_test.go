package trace

import (
	"bufio"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

func traceFileName(day string) string { return traceFilePrefix + day + traceFileSuffix }

func writeFileOfSize(t *testing.T, path string, size int) {
	t.Helper()
	if err := os.WriteFile(path, make([]byte, size), traceFileMode); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func dirNames(t *testing.T, dir string) map[string]bool {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	names := make(map[string]bool, len(entries))
	for _, entry := range entries {
		names[entry.Name()] = true
	}
	return names
}

func TestFileSinkWritesOneLinePerEventIntoTheUTCDayFile(t *testing.T) {
	logsDir := t.TempDir()
	// 23:30 at UTC-5 is already the next day in UTC.
	clock := &fakeClock{at: time.Date(2026, 12, 19, 23, 30, 0, 0, time.FixedZone("CDT", -5*60*60))}
	sink, err := openFileSink(config.TraceFileSinkConfig{Enabled: true}, logsDir, clock.now)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	events := []TraceEvent{
		{RequestID: "r1", KeyName: "laptop", ToolCalls: []ToolCall{call("call_1", "get_weather", `{"city":"Paris"}`)}},
		{RequestID: "r2"},
	}
	if err = sink.Write(context.Background(), events); err != nil {
		t.Fatalf("write: %v", err)
	}
	clock.at = clock.at.Add(24 * time.Hour)
	if err = sink.Write(context.Background(), []TraceEvent{{RequestID: "r3"}}); err != nil {
		t.Fatalf("write after rollover: %v", err)
	}
	if err = sink.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	dir := filepath.Join(logsDir, defaultTraceDirName)
	first := readLines(t, filepath.Join(dir, traceFileName("2026-12-20")))
	if len(first) != 2 {
		t.Fatalf("day file has %d lines, want 2", len(first))
	}
	if got := ojson.Get(first[0], "tool_calls.0.call_id").String(); got != "call_1" {
		t.Fatalf("first line tool call id = %q; line=%s", got, first[0])
	}
	if got := ojson.Get(first[0], "key_name").String(); got != "laptop" {
		t.Fatalf("first line key_name = %q", got)
	}
	if second := readLines(t, filepath.Join(dir, traceFileName("2026-12-21"))); len(second) != 1 || ojson.Get(second[0], "request_id").String() != "r3" {
		t.Fatalf("rolled-over file lines = %v", second)
	}
}

func TestFileSinkRetentionDeletesOldThenOversizedFilesOnly(t *testing.T) {
	dir := t.TempDir()
	const kib = 1024
	writeFileOfSize(t, filepath.Join(dir, traceFileName("2026-12-01")), kib) // past max age
	writeFileOfSize(t, filepath.Join(dir, traceFileName("2026-12-15")), 600*kib)
	writeFileOfSize(t, filepath.Join(dir, traceFileName("2026-12-17")), 600*kib)
	writeFileOfSize(t, filepath.Join(dir, traceFileName("2026-12-18")), 300*kib)
	// Never trace files: other names, a lookalike, and a directory.
	writeFileOfSize(t, filepath.Join(dir, "main.log"), 5*bytesPerMB)
	writeFileOfSize(t, filepath.Join(dir, "traces-notes.jsonl"), kib)
	writeFileOfSize(t, filepath.Join(dir, "traces-2026-12-01.jsonl.bak"), kib)
	if err := os.Mkdir(filepath.Join(dir, traceFileName("2026-11-01")), traceDirMode); err != nil {
		t.Fatal(err)
	}

	clock := &fakeClock{at: time.Date(2026, 12, 20, 8, 0, 0, 0, time.UTC)}
	cfg := config.TraceFileSinkConfig{Enabled: true, Dir: dir, MaxAgeDays: 7, MaxTotalSizeMB: 1}
	sink, err := openFileSink(cfg, "", clock.now)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = sink.Close() })

	got := dirNames(t, dir)
	for _, gone := range []string{traceFileName("2026-12-01"), traceFileName("2026-12-15")} {
		if got[gone] {
			t.Errorf("%s survived retention", gone)
		}
	}
	for _, kept := range []string{traceFileName("2026-12-17"), traceFileName("2026-12-18"), traceFileName("2026-12-20"), "main.log", "traces-notes.jsonl", "traces-2026-12-01.jsonl.bak", traceFileName("2026-11-01")} {
		if !got[kept] {
			t.Errorf("%s was deleted", kept)
		}
	}
}

func TestFileSinkSweepsAgainOnDayRollover(t *testing.T) {
	dir := t.TempDir()
	clock := &fakeClock{at: time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)}
	sink, err := openFileSink(config.TraceFileSinkConfig{Enabled: true, Dir: dir, MaxAgeDays: 1}, "", clock.now)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = sink.Close() })
	writeFileOfSize(t, filepath.Join(dir, traceFileName("2026-12-19")), 1)
	writeFileOfSize(t, filepath.Join(dir, traceFileName("2026-12-21")), 1)

	clock.at = clock.at.Add(48 * time.Hour)
	if err = sink.Write(context.Background(), []TraceEvent{{RequestID: "r"}}); err != nil {
		t.Fatalf("write: %v", err)
	}
	got := dirNames(t, dir)
	if got[traceFileName("2026-12-19")] || got[traceFileName("2026-12-20")] {
		t.Errorf("files past max age survived the rollover sweep: %v", got)
	}
	if !got[traceFileName("2026-12-21")] || !got[traceFileName("2026-12-22")] {
		t.Errorf("files within max age were deleted: %v", got)
	}
}

func TestFileSinkSweepsWhenWritesPushTheTotalOverBudget(t *testing.T) {
	dir := t.TempDir()
	const kib = 1024
	// 1000 KiB of older files: just under the 1 MiB budget.
	writeFileOfSize(t, filepath.Join(dir, traceFileName("2026-12-18")), 700*kib)
	writeFileOfSize(t, filepath.Join(dir, traceFileName("2026-12-19")), 300*kib)
	clock := &fakeClock{at: time.Date(2026, 12, 20, 8, 0, 0, 0, time.UTC)}
	sink, err := openFileSink(config.TraceFileSinkConfig{Enabled: true, Dir: dir, MaxTotalSizeMB: 1}, "", clock.now)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = sink.Close() })
	if got := dirNames(t, dir); !got[traceFileName("2026-12-18")] {
		t.Fatalf("startup sweep deleted a file while under budget: %v", got)
	}

	big := TraceEvent{RequestID: "big", ToolCalls: []ToolCall{call("call_big", "write", strings.Repeat("a", 64*kib))}}
	if err = sink.Write(context.Background(), []TraceEvent{big}); err != nil {
		t.Fatalf("write: %v", err)
	}

	got := dirNames(t, dir)
	if got[traceFileName("2026-12-18")] {
		t.Errorf("oldest file survived a write that pushed the total over budget: %v", got)
	}
	if !got[traceFileName("2026-12-19")] || !got[traceFileName("2026-12-20")] {
		t.Errorf("sweep deleted more than needed: %v", got)
	}
}

func TestFileSinkRestrictsAnExistingDayFileAndDefaultDir(t *testing.T) {
	logsDir := t.TempDir()
	dir := filepath.Join(logsDir, defaultTraceDirName)
	const sharedDirMode, sharedFileMode os.FileMode = 0o755, 0o644
	if err := os.Mkdir(dir, sharedDirMode); err != nil {
		t.Fatal(err)
	}
	clock := &fakeClock{at: time.Date(2026, 12, 20, 8, 0, 0, 0, time.UTC)}
	today := filepath.Join(dir, traceFileName("2026-12-20"))
	if err := os.WriteFile(today, nil, sharedFileMode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(today, sharedFileMode); err != nil {
		t.Fatal(err)
	}

	sink, err := openFileSink(config.TraceFileSinkConfig{Enabled: true}, logsDir, clock.now)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = sink.Close() })

	for path, want := range map[string]os.FileMode{dir: traceDirMode, today: traceFileMode} {
		info, errStat := os.Stat(path)
		if errStat != nil {
			t.Fatal(errStat)
		}
		if got := info.Mode().Perm(); got != want {
			t.Errorf("%s mode = %o, want %o", path, got, want)
		}
	}
}

func TestNewFileSinkDisabledReturnsNil(t *testing.T) {
	sink, err := newFileSink(config.TraceFileSinkConfig{}, t.TempDir())
	if sink != nil || err != nil {
		t.Fatalf("disabled sink = %v, %v; want nil, nil", sink, err)
	}
}

func readLines(t *testing.T, path string) []string {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer func() { _ = file.Close() }()
	var lines []string
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		lines = append(lines, scanner.Text())
	}
	return lines
}
