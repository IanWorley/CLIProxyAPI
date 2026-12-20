package trace

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	log "github.com/sirupsen/logrus"
)

const (
	// defaultTraceDirName is the trace directory under the logs directory.
	defaultTraceDirName = "traces"
	traceFilePrefix     = "traces-"
	traceFileSuffix     = ".jsonl"
	traceFileDayLayout  = "2006-01-02"
	// Trace files hold tool arguments, so only the proxy's user may read them.
	traceDirMode  os.FileMode = 0o700
	traceFileMode os.FileMode = 0o600
	bytesPerMB                = 1024 * 1024
)

// fileSink appends one JSON line per event to <dir>/traces-YYYY-MM-DD.jsonl,
// one file per UTC day. Only the queue's drain goroutine calls it, so it
// takes no lock.
type fileSink struct {
	dir           string
	maxAgeDays    int
	maxTotalBytes int64
	now           func() time.Time

	day  string
	file *os.File
	// totalBytes is the size of all trace files: as listed by the last sweep,
	// plus what this sink wrote since.
	totalBytes int64
}

func newFileSink(cfg config.TraceFileSinkConfig, logsDir string) (Sink, error) {
	if !cfg.Enabled {
		return nil, nil
	}
	sink, err := openFileSink(cfg, logsDir, time.Now)
	if err != nil {
		return nil, err
	}
	return sink, nil
}

func openFileSink(cfg config.TraceFileSinkConfig, logsDir string, now func() time.Time) (*fileSink, error) {
	dir := strings.TrimSpace(cfg.Dir)
	isDefaultDir := dir == ""
	if isDefaultDir {
		dir = filepath.Join(logsDir, defaultTraceDirName)
	}
	if err := os.MkdirAll(dir, traceDirMode); err != nil {
		return nil, fmt.Errorf("create trace dir: %w", err)
	}
	// The default dir holds only trace files, so an existing one is narrowed.
	// An operator-chosen dir may be shared and keeps its mode.
	if isDefaultDir {
		if err := restrictMode(dir, traceDirMode); err != nil {
			return nil, err
		}
	}
	sink := &fileSink{
		dir:           dir,
		maxAgeDays:    cfg.MaxAgeDays,
		maxTotalBytes: int64(cfg.MaxTotalSizeMB) * bytesPerMB,
		now:           now,
	}
	if err := sink.rollTo(sink.today()); err != nil {
		return nil, err
	}
	return sink, nil
}

func (s *fileSink) today() string {
	return s.now().UTC().Format(traceFileDayLayout)
}

func (s *fileSink) Write(_ context.Context, events []TraceEvent) error {
	if today := s.today(); today != s.day {
		if err := s.rollTo(today); err != nil {
			return err
		}
	}
	var lines []byte
	for _, event := range events {
		line, err := json.Marshal(event)
		if err != nil {
			return fmt.Errorf("encode trace event %s: %w", event.RequestID, err)
		}
		lines = append(append(lines, line...), '\n')
	}
	written, err := s.file.Write(lines)
	before := s.totalBytes
	s.totalBytes += int64(written)
	if err != nil {
		return fmt.Errorf("write trace file: %w", err)
	}
	// Sweep when this write pushes the total over budget. A total still over
	// budget after a sweep is made of files it may not or could not delete,
	// such as the current day's, so the next size sweep waits for the rollover.
	if s.maxTotalBytes > 0 && before <= s.maxTotalBytes && s.totalBytes > s.maxTotalBytes {
		if errSweep := s.sweep(); errSweep != nil {
			log.WithError(errSweep).Warn("trace file retention sweep failed")
		}
	}
	return nil
}

// rollTo switches to the file for day and applies retention.
func (s *fileSink) rollTo(day string) error {
	if err := s.Close(); err != nil {
		log.WithError(err).Warn("close previous trace file")
	}
	path := filepath.Join(s.dir, traceFilePrefix+day+traceFileSuffix)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, traceFileMode)
	if err != nil {
		return fmt.Errorf("open trace file: %w", err)
	}
	// The create mode only applies to a new file; a day file left by an older
	// run or another tool may be wider.
	if errRestrict := restrictMode(path, traceFileMode); errRestrict != nil {
		if errClose := file.Close(); errClose != nil {
			log.WithError(errClose).Warn("close trace file")
		}
		return errRestrict
	}
	s.file, s.day = file, day
	if errSweep := s.sweep(); errSweep != nil {
		log.WithError(errSweep).Warn("trace file retention sweep failed")
	}
	return nil
}

// restrictMode sets path to mode when its permissions grant anything more.
func restrictMode(path string, mode os.FileMode) error {
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("stat %s: %w", path, err)
	}
	if info.Mode().Perm()&^mode == 0 {
		return nil
	}
	if err = os.Chmod(path, mode); err != nil {
		return fmt.Errorf("%s has mode %o, wider than %o, and could not be restricted: %w", path, info.Mode().Perm(), mode, err)
	}
	return nil
}

type traceFile struct {
	path string
	day  time.Time
	size int64
}

// sweep deletes trace files older than maxAgeDays, then the oldest files
// until the total fits maxTotalBytes, and records the total that remains. The
// current day's file is never deleted.
func (s *fileSink) sweep() error {
	files, err := s.listTraceFiles()
	if err != nil {
		return err
	}
	var errs []error
	// remove deletes file and reports whether it is gone.
	remove := func(file traceFile) bool {
		if errRemove := os.Remove(file.path); errRemove != nil {
			errs = append(errs, errRemove)
			return false
		}
		return true
	}
	current := filepath.Join(s.dir, traceFilePrefix+s.day+traceFileSuffix)
	if s.maxAgeDays > 0 {
		today, _ := time.Parse(traceFileDayLayout, s.day)
		cutoff := today.AddDate(0, 0, -s.maxAgeDays)
		kept := files[:0]
		for _, file := range files {
			if file.day.Before(cutoff) && file.path != current && remove(file) {
				continue
			}
			kept = append(kept, file)
		}
		files = kept
	}
	s.totalBytes = 0
	for _, file := range files {
		s.totalBytes += file.size
	}
	if s.maxTotalBytes > 0 {
		for _, file := range files {
			if s.totalBytes <= s.maxTotalBytes {
				break
			}
			if file.path != current && remove(file) {
				s.totalBytes -= file.size
			}
		}
	}
	return errors.Join(errs...)
}

// listTraceFiles returns regular files named like trace files, oldest first.
func (s *fileSink) listTraceFiles() ([]traceFile, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, fmt.Errorf("list trace dir: %w", err)
	}
	var files []traceFile
	for _, entry := range entries {
		day, ok := traceFileDay(entry.Name())
		if !ok || !entry.Type().IsRegular() {
			continue
		}
		info, errInfo := entry.Info()
		if errInfo != nil {
			continue
		}
		files = append(files, traceFile{path: filepath.Join(s.dir, entry.Name()), day: day, size: info.Size()})
	}
	slices.SortFunc(files, func(a, b traceFile) int { return a.day.Compare(b.day) })
	return files, nil
}

// traceFileDay parses the day out of a trace file name, rejecting any other name.
func traceFileDay(name string) (time.Time, bool) {
	stamp, ok := strings.CutPrefix(name, traceFilePrefix)
	if !ok {
		return time.Time{}, false
	}
	if stamp, ok = strings.CutSuffix(stamp, traceFileSuffix); !ok {
		return time.Time{}, false
	}
	day, err := time.Parse(traceFileDayLayout, stamp)
	return day, err == nil
}

func (s *fileSink) Close() error {
	if s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	return err
}
