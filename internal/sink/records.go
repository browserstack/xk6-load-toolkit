package sink

import (
	"bufio"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/browserstack/xk6-load-toolkit/internal/failflag"
)

const (
	errorLevel            = "ERROR"
	requestLevel          = "DEBUG"
	checksPassedLevel     = "INFO"
	cappedLevel           = "WARN"
	httpReqDurationMetric = "http_req_duration"
	httpReqFailedMetric   = "http_req_failed"
	recordTimeLayout      = "2006-01-02T15:04:05.000Z"
)

// RecordsConfig turns on the per-sample records and the cross-VU failure flag.
// Either key alone is valid; with neither, the section is an error.
type RecordsConfig struct {
	// Path receives one line per failed check (ERROR) and per request (DEBUG),
	// and the running count of passed checks (INFO) at each flush where it rose:
	// "<UTC time, three fractional digits> <LEVEL> <message>".
	Path string `json:"path,omitempty"`
	// MaxBytes bounds the records file; 0 means no bound. Request lines stop at
	// half of it, so failures always have room, and failure lines stop at all of
	// it. The passed-check count goes on: it is one short line per flush.
	MaxBytes int64 `json:"maxBytes,omitempty"`
	// FailureFlag raises the failure flag, read by the k6/x/load-toolkit/failure
	// module, when a failed check or a failed request reaches the sink.
	FailureFlag bool `json:"failureFlag,omitempty"`
	// FailureMarker shares the flag between k6 processes on one host: the first
	// failure creates this file, and the flag also reads true once it exists.
	FailureMarker string `json:"failureMarker,omitempty"`
}

func (r *RecordsConfig) validate() error {
	if r != nil && r.Path == "" && !r.FailureFlag {
		return fmt.Errorf("sink.records: set path, failureFlag or both")
	}
	if r != nil && r.FailureMarker != "" && !r.FailureFlag {
		return fmt.Errorf("sink.records: failureMarker needs failureFlag")
	}
	if r != nil && r.MaxBytes < 0 {
		return fmt.Errorf("sink.records: maxBytes must not be negative")
	}
	if r != nil && r.MaxBytes > 0 && r.Path == "" {
		return fmt.Errorf("sink.records: maxBytes needs path")
	}
	return nil
}

// recordWriter appends lines to the records file. It is buffered and flushed
// with the sink's batches. After close every call is a no-op, since a sample
// can still arrive while the run stops.
type recordWriter struct {
	mu       sync.Mutex
	f        *os.File
	w        *bufio.Writer
	maxBytes int64
	written  int64
	capped   bool
	closed   bool
}

// openRecords replaces whatever sits at path, so a stale file is never
// appended to and a planted symlink is never followed.
func openRecords(path string, maxBytes int64) (*recordWriter, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, err
	}
	return &recordWriter{f: f, w: bufio.NewWriter(f), maxBytes: maxBytes}, nil
}

func (r *recordWriter) write(at time.Time, level, msg string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return
	}
	line := recordLine(at, level, msg)
	if !r.fits(level, len(line)) {
		if !r.capped {
			r.capped = true
			r.append(recordLine(at, cappedLevel, "records file limit reached: some later lines are not written"))
		}
		return
	}
	r.append(line)
}

func recordLine(at time.Time, level, msg string) string {
	return fmt.Sprintf("%s %s %s\n", at.UTC().Format(recordTimeLayout), level, msg)
}

// fits reports whether a line of n bytes is within its level's share of
// maxBytes. The caller holds mu.
func (r *recordWriter) fits(level string, n int) bool {
	limit := r.maxBytes
	if limit == 0 || level == checksPassedLevel {
		return true
	}
	if level == requestLevel {
		limit /= 2
	}
	return r.written+int64(n) <= limit
}

// append writes one line to the buffer. The caller holds mu.
func (r *recordWriter) append(line string) {
	n, _ := r.w.WriteString(line) // a write error sticks to the buffer and is logged by flush
	r.written += int64(n)
}

func (r *recordWriter) flush() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.flushLocked()
}

func (r *recordWriter) flushLocked() {
	if r.closed {
		return
	}
	if err := r.w.Flush(); err != nil {
		logf("failed to write records: %v", err)
	}
}

func (r *recordWriter) close() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return
	}
	r.flushLocked()
	r.closed = true
	if err := r.f.Close(); err != nil {
		logf("failed to close records: %v", err)
	}
}

// observeRecords raises the failure flag and writes the records for one sample.
// It never changes how the sample is otherwise handled.
func (s *sink) observeRecords(metric string, at time.Time, value float64, tags map[string]string) {
	switch metric {
	case s.cfg.Correlation.CheckMetric:
		if value != 0 {
			s.checksPassed.Add(1)
			return
		}
		s.records.write(at, errorLevel, "check failed: "+oneLine(tags["check"]))
		s.raiseFailure()
	case httpReqFailedMetric:
		if value == 0 {
			return
		}
		s.records.write(at, errorLevel, fmt.Sprintf("request failed: %s %s %s",
			tags["method"], stripQueryValues(nonEmpty(tags["url"], tags["name"])), tags["status"]))
		s.raiseFailure()
	case httpReqDurationMetric:
		s.records.write(at, requestLevel, fmt.Sprintf("%s %s %s %.2fms",
			tags["method"], stripQueryValues(nonEmpty(tags["url"], tags["name"])), tags["status"], value))
	}
}

// writeChecksPassed appends the running count of passed checks when it rose
// since the last such line: one line per flush, never one per check. Called
// by the flusher and, once it has stopped, by Stop. The line carries the time it
// is written, while the other lines carry their sample's time.
func (s *sink) writeChecksPassed() {
	n := s.checksPassed.Load()
	if n == s.checksPassedWritten {
		return
	}
	s.checksPassedWritten = n
	s.records.write(time.Now(), checksPassedLevel, fmt.Sprintf("checks passed: %d", n))
}

// raiseFailure raises the flag (creating the shared marker first) after the
// failure record that caused it is on disk, so a reader of the records files
// that sees a flag-driven line has already been able to read that failure.
// Later failures stay buffered.
func (s *sink) raiseFailure() {
	if s.recordsCfg.FailureFlag && !failflag.IsSet() {
		s.records.flush()
		if err := failflag.Set(); err != nil {
			logf("failed to create the failure marker: %v", err)
		}
	}
}

// oneLine keeps a name set by the script on one record line.
func oneLine(v string) string {
	return strings.NewReplacer("\r\n", " ", "\n", " ", "\r", " ").Replace(v)
}

// stripQueryValues drops credentials, the fragment and every query value,
// keeping only the names of "key=value" parts ("?a=1&b=2" becomes "?a&b"). A part with no literal '=' could be a
// bare secret, so it is dropped, as is an empty part; '&' and ';' both separate
// parts. A URL that does not parse is cut at '?'.
func stripQueryValues(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		base, _, _ := strings.Cut(raw, "?")
		return oneLine(base)
	}
	u.User, u.Fragment, u.RawFragment = nil, "", ""
	var keys []string
	for _, part := range strings.FieldsFunc(u.RawQuery, func(r rune) bool { return r == '&' || r == ';' }) {
		if key, _, ok := strings.Cut(part, "="); ok {
			keys = append(keys, key)
		}
	}
	u.RawQuery = strings.Join(keys, "&")
	return oneLine(u.String())
}
