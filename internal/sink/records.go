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
	checkFailedLevel      = "ERROR"
	requestLevel          = "DEBUG"
	checksPassedLevel     = "INFO"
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
	return nil
}

// recordWriter appends lines to the records file. It is buffered and flushed
// with the sink's batches. ponytail: no size cap; the reader of the file caps it.
type recordWriter struct {
	mu sync.Mutex
	f  *os.File
	w  *bufio.Writer
}

// openRecords replaces whatever sits at path, so a stale file is never
// appended to and a planted symlink is never followed.
func openRecords(path string) (*recordWriter, error) {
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
	return &recordWriter{f: f, w: bufio.NewWriter(f)}, nil
}

func (r *recordWriter) write(at time.Time, level, msg string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	fmt.Fprintf(r.w, "%s %s %s\n", at.UTC().Format(recordTimeLayout), level, msg)
}

func (r *recordWriter) flush() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.w.Flush(); err != nil {
		logf("failed to write records: %v", err)
	}
}

func (r *recordWriter) close() {
	if r == nil {
		return
	}
	r.flush()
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
		s.records.write(at, checkFailedLevel, "check failed: "+oneLine(tags["check"]))
		s.raiseFailure()
	case httpReqFailedMetric:
		if value == 0 {
			return
		}
		s.records.write(at, checkFailedLevel, fmt.Sprintf("request failed: %s %s %s",
			tags["method"], stripQueryValues(nonEmpty(tags["url"], tags["name"])), tags["status"]))
		s.raiseFailure()
	case httpReqDurationMetric:
		s.records.write(at, requestLevel, fmt.Sprintf("%s %s %s %.2fms",
			tags["method"], stripQueryValues(nonEmpty(tags["url"], tags["name"])), tags["status"], value))
	}
}

// writeChecksPassed appends the running count of passed checks when it rose
// since the last such line: one line per flush, never one per check. Called
// by the flusher and, once it has stopped, by Stop.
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

// oneLine keeps a customer-chosen name on one record line.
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
