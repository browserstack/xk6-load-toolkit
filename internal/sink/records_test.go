package sink

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.k6.io/k6/v2/metrics"

	"github.com/browserstack/xk6-load-toolkit/internal/failflag"
)

func recordsSink(t *testing.T, rc *RecordsConfig) *sink {
	t.Helper()
	s, _ := testSink(t, newRecorder(t).srv.URL, func(c *Config) { c.Records = rc })
	return s
}

func TestRecords_AbsentSectionWritesNothingAndRaisesNoFlag(t *testing.T) {
	failflag.Reset()
	t.Cleanup(failflag.Reset)
	s := recordsSink(t, nil)
	reg := metrics.NewRegistry()
	at := time.Unix(1700000000, 0)
	s.AddMetricSamples(samples(
		mkSample(reg, "checks", map[string]string{"check": "ok", "vu": "1", "iter": "0"}, at, 0),
		mkSample(reg, "http_req_failed", map[string]string{"vu": "1"}, at, 1),
	))
	if failflag.IsSet() {
		t.Fatal("flag raised without a records section")
	}
}

func TestRecords_FailureFlagRaisedByFailedCheckOrFailedRequestOnly(t *testing.T) {
	failflag.Reset()
	t.Cleanup(failflag.Reset)
	s := recordsSink(t, &RecordsConfig{FailureFlag: true})
	reg := metrics.NewRegistry()
	at := time.Unix(1700000000, 0)
	s.AddMetricSamples(samples(
		mkSample(reg, "checks", map[string]string{"check": "ok", "vu": "1"}, at, 1),
		mkSample(reg, "http_req_failed", map[string]string{"vu": "1"}, at, 0),
	))
	if failflag.IsSet() {
		t.Fatal("flag raised by passing samples")
	}
	s.AddMetricSamples(samples(mkSample(reg, "http_req_failed", map[string]string{"vu": "1"}, at, 1)))
	if !failflag.IsSet() {
		t.Fatal("flag not raised by a failed request")
	}

	failflag.Reset()
	s.AddMetricSamples(samples(mkSample(reg, "checks", map[string]string{"check": "bad", "vu": "1"}, at, 0)))
	if !failflag.IsSet() {
		t.Fatal("flag not raised by a failed check")
	}
}

func TestRecords_FileHoldsFailedChecksAndRequests(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sub", "records.log")
	s := recordsSink(t, &RecordsConfig{Path: path})
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	reg := metrics.NewRegistry()
	at := time.Date(2026, 12, 10, 8, 30, 15, 123_000_000, time.UTC)
	s.AddMetricSamples(samples(
		mkSample(reg, "checks", map[string]string{"check": "status is 200", "vu": "3", "iter": "12"}, at, 0),
		mkSample(reg, "checks", map[string]string{"check": "fine", "vu": "3", "iter": "12"}, at, 1),
		mkSample(reg, "checks", map[string]string{"check": "two\nlines"}, at, 0),
		mkSample(reg, "http_req_duration", map[string]string{
			"method": "GET", "url": "https://user:pw@example.test/a/b?token=secret&x=1#frag", "status": "500",
		}, at, 12.345),
	))
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// The passed check has no line of its own; the count written at stop is
	// stamped with the stop time, so only its message is compared.
	lines := strings.Split(strings.TrimSuffix(string(got), "\n"), "\n")
	body, count := strings.Join(lines[:len(lines)-1], "\n"), lines[len(lines)-1]
	want := strings.Join([]string{
		"2026-12-10T08:30:15.123Z ERROR check failed: status is 200",
		"2026-12-10T08:30:15.123Z ERROR check failed: two lines",
		"2026-12-10T08:30:15.123Z DEBUG GET https://example.test/a/b?token&x 500 12.35ms",
	}, "\n")
	if body != want || !regexp.MustCompile(`^\S+Z INFO checks passed: 1$`).MatchString(count) {
		t.Fatalf("records:\n%s\nwant:\n%s\n<stop time> INFO checks passed: 1", got, want)
	}
}

func TestRecords_StartReplacesAStaleFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records.log")
	if err := os.WriteFile(path, []byte("stale\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	s := recordsSink(t, &RecordsConfig{Path: path})
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(path); len(got) != 0 {
		t.Fatalf("stale content kept: %q", got)
	}
}

func TestRecords_ConfigIsValidated(t *testing.T) {
	cfg := testSinkConfig()
	cfg.Records = &RecordsConfig{}
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "sink.records") {
		t.Fatalf("empty records section: err = %v", err)
	}
	cfg.Records = &RecordsConfig{FailureFlag: true}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("flag-only section: %v", err)
	}
	cfg.Records = &RecordsConfig{Path: "/r.log", FailureMarker: "/failed.marker"}
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "failureMarker needs failureFlag") {
		t.Fatalf("marker without the flag: err = %v", err)
	}
	cfg.Records = &RecordsConfig{Path: "/r.log", MaxBytes: -1}
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "maxBytes must not be negative") {
		t.Fatalf("negative maxBytes: err = %v", err)
	}
	cfg.Records = &RecordsConfig{FailureFlag: true, MaxBytes: 1024}
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "maxBytes needs path") {
		t.Fatalf("maxBytes without a path: err = %v", err)
	}
}

func TestRecords_MaxBytesBoundsTheFileAndKeepsRoomForFailures(t *testing.T) {
	const maxBytes = 4096
	path := filepath.Join(t.TempDir(), "records.log")
	s := recordsSink(t, &RecordsConfig{Path: path, MaxBytes: maxBytes})
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	reg := metrics.NewRegistry()
	at := time.Unix(1700000000, 0)
	request := map[string]string{"method": "GET", "url": "https://example.test/p", "status": "200"}
	check := map[string]string{"check": "late failure"}
	for range 500 {
		s.AddMetricSamples(samples(mkSample(reg, "http_req_duration", request, at, 1)))
	}
	s.AddMetricSamples(samples(mkSample(reg, "checks", check, at, 0)))
	s.records.flush()
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	requests, notices := strings.Count(string(got), " DEBUG "), strings.Count(string(got), " WARN ")
	if requests == 0 || requests == 500 || notices != 1 {
		t.Fatalf("%d request lines and %d notices, want some but not all of 500 and one notice", requests, notices)
	}
	if !strings.HasSuffix(string(got), "ERROR check failed: late failure\n") {
		t.Fatalf("a failure after the request limit is missing:\n%s", got)
	}

	for range 500 {
		s.AddMetricSamples(samples(mkSample(reg, "checks", check, at, 0)))
	}
	s.AddMetricSamples(samples(mkSample(reg, "checks", map[string]string{"check": "ok"}, at, 1)))
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}
	if got, err = os.ReadFile(path); err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(string(got), " WARN "); n != 1 {
		t.Fatalf("%d notices, want one", n)
	}
	// The notice and the count line may go past the bound; nothing else does.
	if len(got) > maxBytes+200 {
		t.Fatalf("file is %d bytes, bound %d", len(got), maxBytes)
	}
	if !strings.HasSuffix(string(got), "INFO checks passed: 1\n") {
		t.Fatalf("the passed-check count is missing after the bound:\n%s", got)
	}
}

func TestRecords_ASeenMetricIsStillRecorded(t *testing.T) {
	failflag.Reset()
	t.Cleanup(failflag.Reset)
	path := filepath.Join(t.TempDir(), "records.log")
	s := recordsSink(t, &RecordsConfig{Path: path, FailureFlag: true})
	var sawChecks atomic.Bool
	s.seenByMetric = map[string][]*atomic.Bool{"checks": {&sawChecks}}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	s.AddMetricSamples(samples(mkSample(metrics.NewRegistry(), "checks", map[string]string{"check": "bad"}, time.Unix(1700000000, 0), 0)))
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(got), "ERROR check failed: bad") || !failflag.IsSet() || !sawChecks.Load() {
		t.Fatalf("records %q, flag %v, seen %v", got, failflag.IsSet(), sawChecks.Load())
	}
}

func TestRecords_ALateSampleAfterCloseIsIgnored(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records.log")
	w, err := openRecords(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Unix(1700000000, 0)
	w.write(at, errorLevel, "before")
	w.close()
	w.write(at, errorLevel, "after")
	w.flush()
	w.close()
	if w.w.Buffered() != 0 {
		t.Fatal("a line written after close is still buffered")
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if want := "2023-11-14T22:13:20.000Z ERROR before\n"; string(got) != want {
		t.Fatalf("records = %q, want %q", got, want)
	}
}

func TestRecords_FirstFailureWritesItsRecordThenCreatesTheMarker(t *testing.T) {
	failflag.Reset()
	t.Cleanup(failflag.Reset)
	dir := t.TempDir()
	path, marker := filepath.Join(dir, "records.log"), filepath.Join(dir, "failed.marker")
	s := recordsSink(t, &RecordsConfig{Path: path, FailureFlag: true, FailureMarker: marker})
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	reg := metrics.NewRegistry()
	at := time.Date(2026, 12, 10, 8, 30, 15, 123_000_000, time.UTC)

	s.AddMetricSamples(samples(mkSample(reg, "checks", map[string]string{"check": "ok"}, at, 1)))
	if _, err := os.Lstat(marker); !os.IsNotExist(err) {
		t.Fatalf("marker created before any failure: %v", err)
	}

	s.AddMetricSamples(samples(mkSample(reg, "http_req_failed", map[string]string{
		"method": "GET", "url": "https://example.test/p?session=s3cr3t;tok", "status": "500",
	}, at, 1)))
	if _, err := os.Lstat(marker); err != nil {
		t.Fatalf("marker not created by the first failure: %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if want := "2026-12-10T08:30:15.123Z ERROR request failed: GET https://example.test/p?session 500\n"; string(got) != want {
		t.Fatalf("records before the next flush = %q, want %q", got, want)
	}
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}
}

func TestStripQueryValues(t *testing.T) {
	for in, want := range map[string]string{
		"https://h/p?abc123secret": "https://h/p",
		"https://h/p?a=1&secret":   "https://h/p?a",
		"https://h/p?a=1&&b=2":     "https://h/p?a&b",
		"https://h/p?a=1;tok;b=2":  "https://h/p?a&b",
		"https://h/p?a%3Db=1":      "https://h/p?a%3Db",
		"https://h/p?a%3Dsecret":   "https://h/p",
		"https://h/p?=v&a=":        "https://h/p?&a",
		"https://h/p":              "https://h/p",
	} {
		if got := stripQueryValues(in); got != want {
			t.Errorf("stripQueryValues(%q) = %q, want %q", in, got, want)
		}
	}
}
