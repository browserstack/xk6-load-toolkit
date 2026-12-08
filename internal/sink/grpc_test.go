package sink

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"go.k6.io/k6/v2/metrics"
)

// k6's gRPC metric names, as a caller would configure them.
const (
	grpcCall         = "grpc_req_duration"
	grpcStreams      = "grpc_streams"
	grpcMsgsSent     = "grpc_streams_msgs_sent"
	grpcMsgsReceived = "grpc_streams_msgs_received"
	reflectionName   = defaultGRPCReflectionName
)

// grpcColumnsJSON are the gRPC-only columns; omitEmpty keeps them off HTTP and
// WebSocket rows.
const grpcColumnsJSON = `[
	{"name": "protocol", "from": "computed:protocol", "omitEmpty": true},
	{"name": "streamsOpened", "from": "computed:streamsOpened", "omitEmpty": true},
	{"name": "msgsSent", "from": "computed:msgsSent", "omitEmpty": true},
	{"name": "msgsReceived", "from": "computed:msgsReceived", "omitEmpty": true}
]`

// withGRPC configures gRPC call and stream rows and their columns.
func withGRPC(c *Config) {
	c.Correlation.GRPCCallMetric = grpcCall
	c.Correlation.GRPCStreamMetrics = &GRPCStreamMetrics{
		StreamsOpened: grpcStreams, MsgsSent: grpcMsgsSent, MsgsReceived: grpcMsgsReceived,
	}
	c.Columns = append(c.Columns, mustColumns(grpcColumnsJSON)...)
}

// grpcRow decodes a row rendered with the base columns plus grpcColumnsJSON.
type grpcRow struct {
	testRow
	Protocol      string `json:"protocol"`
	StreamsOpened int64  `json:"streamsOpened"`
	MsgsSent      int64  `json:"msgsSent"`
	MsgsReceived  int64  `json:"msgsReceived"`
}

func decodeGRPCRows(t *testing.T, rows []row) []grpcRow {
	t.Helper()
	out := make([]grpcRow, len(rows))
	for i, r := range rows {
		if err := json.Unmarshal(r, &out[i]); err != nil {
			t.Fatalf("row %d is not JSON: %v (%s)", i, err, r)
		}
	}
	return out
}

func newGRPCBuffer(t *testing.T, maxEntries int) *metricBuffer {
	t.Helper()
	cfg := testSinkConfig()
	withGRPC(cfg)
	if err := cfg.Validate(); err != nil {
		t.Fatalf("config: %v", err)
	}
	return newMetricBuffer(newRowEngine(cfg), maxEntries, time.Minute)
}

// callTags are k6's tags on a finished call; an empty value in extra removes the tag.
func callTags(extra map[string]string) map[string]string {
	tags := map[string]string{
		"vu": "3", "scenario": "default", "group": "::checkout",
		"name": "/shop.Cart/Add", "url": "cart:50051/shop.Cart/Add", "status": "0",
	}
	for k, v := range extra {
		if v == "" {
			delete(tags, k)
			continue
		}
		tags[k] = v
	}
	return tags
}

// drainNow drains every row a flush tick would send.
func drainNow(b *metricBuffer) []row { return b.drainReady(time.Now().Add(time.Hour)) }

func grpcByKey(rows []grpcRow) map[string]grpcRow {
	out := map[string]grpcRow{}
	for _, r := range rows {
		out[r.RequestName+"|"+r.Status] = r
	}
	return out
}

// ---- Call rows ----

func TestGRPC_CallRow(t *testing.T) {
	reg := metrics.NewRegistry()
	b := newGRPCBuffer(t, 0)
	end := time.UnixMilli(1_700_000_000_500)
	b.add(mkSample(reg, grpcCall, callTags(nil), end, 120.4))

	raw := drainNow(b)
	rows := decodeGRPCRows(t, raw)
	if len(rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(rows))
	}
	r := rows[0]
	if r.Protocol != "grpc" || r.RequestName != "/shop.Cart/Add" || r.URL != "cart:50051/shop.Cart/Add" {
		t.Errorf("protocol/name/url = %q/%q/%q", r.Protocol, r.RequestName, r.URL)
	}
	if r.Status != "0" || r.StatusMessage != "OK" || r.ErrorCount != 0 {
		t.Errorf("status = %q %q err=%d, want 0 OK 0", r.Status, r.StatusMessage, r.ErrorCount)
	}
	if r.Duration != 120 || r.Group != "::checkout" || r.Scenario != "default" || r.VUs != 3 {
		t.Errorf("duration/group/scenario/vus = %d/%q/%q/%d", r.Duration, r.Group, r.Scenario, r.VUs)
	}
	// Stamped at the send instant, as request rows are.
	if r.Timestamp != end.UnixMilli()-120 {
		t.Errorf("timestamp = %d, want %d", r.Timestamp, end.UnixMilli()-120)
	}
	for _, field := range []string{"streamsOpened", "msgsSent", "msgsReceived"} {
		if strings.Contains(string(raw[0]), `"`+field+`"`) {
			t.Errorf("call row carries %q: %s", field, raw[0])
		}
	}
}

func TestGRPC_CallRowNotReStampedWhenRestampIsOff(t *testing.T) {
	cfg := testSinkConfig()
	withGRPC(cfg)
	cfg.SendTimeRestamp = false
	b := newMetricBuffer(newRowEngine(cfg), 0, time.Minute)
	end := time.UnixMilli(1_700_000_000_500)
	b.add(mkSample(metrics.NewRegistry(), grpcCall, callTags(nil), end, 120))
	if r := decodeGRPCRows(t, drainNow(b))[0]; r.Timestamp != end.UnixMilli() {
		t.Fatalf("timestamp = %d, want %d", r.Timestamp, end.UnixMilli())
	}
}

func TestGRPC_StatusNamesAndErrorCount(t *testing.T) {
	reg := metrics.NewRegistry()
	b := newGRPCBuffer(t, 0)
	for _, code := range []string{"14", "4", "16", "17"} {
		b.add(mkSample(reg, grpcCall, callTags(map[string]string{"status": code}), time.Now(), 5))
	}
	got := grpcByKey(decodeGRPCRows(t, drainNow(b)))
	for code, want := range map[string]string{"14": "UNAVAILABLE", "4": "DEADLINE_EXCEEDED", "16": "UNAUTHENTICATED", "17": "17"} {
		r := got["/shop.Cart/Add|"+code]
		if r.StatusMessage != want || r.ErrorCount != 1 {
			t.Errorf("status %s = %q err=%d, want %s 1", code, r.StatusMessage, r.ErrorCount, want)
		}
	}
}

func TestGRPC_StatusMessage(t *testing.T) {
	cases := map[string]string{
		"0": "OK", "1": "CANCELLED", "2": "UNKNOWN", "12": "UNIMPLEMENTED", "16": "UNAUTHENTICATED",
		"17": "17", "-1": "-1", "01": "01", "NO_STATUS": "NO_STATUS", "": "",
	}
	for code, want := range cases {
		if got := grpcStatusMessage(code); got != want {
			t.Errorf("grpcStatusMessage(%q) = %q, want %q", code, got, want)
		}
	}
}

func TestGRPC_MissingStatusIsNoStatusError(t *testing.T) {
	b := newGRPCBuffer(t, 0)
	b.add(mkSample(metrics.NewRegistry(), grpcCall, callTags(map[string]string{"status": ""}), time.Now(), 5))
	rows := decodeGRPCRows(t, drainNow(b))
	if len(rows) != 1 || rows[0].Status != "NO_STATUS" || rows[0].StatusMessage != "NO_STATUS" || rows[0].ErrorCount != 1 {
		t.Fatalf("rows = %+v, want one NO_STATUS error row", rows)
	}
}

func TestGRPC_MissingStatusIsConfigurable(t *testing.T) {
	cfg := testSinkConfig()
	withGRPC(cfg)
	cfg.Correlation.GRPCMissingStatus = "UNSET"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("config: %v", err)
	}
	b := newMetricBuffer(newRowEngine(cfg), 0, time.Minute)
	b.add(mkSample(metrics.NewRegistry(), grpcCall, callTags(map[string]string{"status": ""}), time.Now(), 5))
	rows := decodeGRPCRows(t, drainNow(b))
	if len(rows) != 1 || rows[0].Status != "UNSET" || rows[0].StatusMessage != "UNSET" || rows[0].ErrorCount != 1 {
		t.Fatalf("rows = %+v, want one UNSET error row", rows)
	}

	bad := testSinkConfig()
	bad.Correlation.GRPCMissingStatus = "UNSET"
	if err := bad.Validate(); err == nil || !strings.Contains(err.Error(), "grpcMissingStatus: requires") {
		t.Fatalf("Validate() = %v, want grpcMissingStatus to require grpcCallMetric", err)
	}
}

// When the run disables every system tag a call name comes from, no call can be
// told apart from the reflection call: calls take a distinct unnamed label and a
// CANCELLED call is kept as an error, not dropped as the reflection stream's.
func TestGRPC_UnnamedCallsWhenNamingTagsAreDisabled(t *testing.T) {
	b := newGRPCBuffer(t, 0)
	st := metrics.NewSystemTagSet(metrics.TagStatus, metrics.TagScenario, metrics.TagVU, metrics.TagGroup)
	b.engine.grpc.setSystemTags(st)
	unnamed := callTags(map[string]string{"name": "", "url": "", "status": "1"})
	b.add(mkSample(metrics.NewRegistry(), grpcCall, unnamed, time.Now(), 5))
	rows := decodeGRPCRows(t, drainNow(b))
	if len(rows) != 1 || rows[0].RequestName != grpcUnnamedName || rows[0].StatusMessage != "CANCELLED" || rows[0].ErrorCount != 1 {
		t.Fatalf("rows = %+v, want one %s CANCELLED error row", rows, grpcUnnamedName)
	}

	// With k6's default system tags the reflection call's CANCELLED is still dropped.
	b = newGRPCBuffer(t, 0)
	b.engine.grpc.setSystemTags(&metrics.DefaultSystemTagSet)
	b.add(mkSample(metrics.NewRegistry(), grpcCall, unnamed, time.Now(), 5))
	if rows := drainNow(b); len(rows) != 0 {
		t.Fatalf("reflection CANCELLED formed %d rows with default tags, want 0", len(rows))
	}
}

// Key parts are escaped, not folded: values that differ only in "|" vs "_" (or
// empty vs "unknown") stay in separate stream rows.
func TestSanitizeKeyPartIsInjective(t *testing.T) {
	vals := []string{"a|b", "a_b", `a\|b`, `a\\|b`, "", "unknown", `\-`, "a|", "a\\"}
	seen := map[string]string{}
	for _, v := range vals {
		k := sanitizeKeyPart(v)
		if prev, dup := seen[k]; dup {
			t.Fatalf("sanitizeKeyPart(%q) == sanitizeKeyPart(%q) == %q", v, prev, k)
		}
		seen[k] = v
	}
	b := newGRPCBuffer(t, 0)
	reg := metrics.NewRegistry()
	at := time.UnixMilli(1_700_000_000_000)
	b.add(mkSample(reg, grpcStreams, callTags(map[string]string{"name": "/s.S/a|b"}), at, 1))
	b.add(mkSample(reg, grpcStreams, callTags(map[string]string{"name": "/s.S/a_b"}), at, 1))
	if rows := drainNow(b); len(rows) != 2 {
		t.Fatalf("stream rows = %d, want 2 (a|b and a_b are different streams)", len(rows))
	}
}

func TestGRPC_RowName(t *testing.T) {
	g := &grpcEngine{reflectionName: reflectionName}
	cases := []struct {
		desc string
		tags map[string]string
		want string
	}{
		{"name tag wins", map[string]string{"name": "place order", "service": "s.S", "method": "M", "url": "h:1/s.S/M"}, "place order"},
		{"service and method", map[string]string{"service": "hello.HelloService", "method": "SayHello", "url": "h:1/x"}, "/hello.HelloService/SayHello"},
		{"service without method uses url", map[string]string{"service": "hello.HelloService", "url": "h:1/hello.HelloService/SayHello"}, "/hello.HelloService/SayHello"},
		{"url path", map[string]string{"url": "host:9001/hello.HelloService/SayHello"}, "/hello.HelloService/SayHello"},
		{"url without a path", map[string]string{"url": "host:9001"}, "host:9001"},
		{"reflection call", map[string]string{"status": "12"}, reflectionName},
	}
	for _, c := range cases {
		if got := g.rowName(c.tags); got != c.want {
			t.Errorf("%s: rowName = %q, want %q", c.desc, got, c.want)
		}
	}
}

func TestGRPC_ReflectionRow(t *testing.T) {
	b := newGRPCBuffer(t, 0)
	b.add(mkSample(metrics.NewRegistry(), grpcCall, map[string]string{"vu": "1", "scenario": "default", "status": "12"}, time.Now(), 3))
	rows := decodeGRPCRows(t, drainNow(b))
	if len(rows) != 1 || rows[0].RequestName != reflectionName || rows[0].URL != "" {
		t.Fatalf("rows = %+v, want the reflection row with an empty url", rows)
	}
	if rows[0].StatusMessage != "UNIMPLEMENTED" || rows[0].ErrorCount != 1 {
		t.Errorf("reflection status = %q err=%d", rows[0].StatusMessage, rows[0].ErrorCount)
	}
}

func TestGRPC_ReflectionNameIsConfigurable(t *testing.T) {
	cfg := testSinkConfig()
	withGRPC(cfg)
	cfg.Correlation.GRPCReflectionName = "reflect"
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	b := newMetricBuffer(newRowEngine(cfg), 0, time.Minute)
	reg := metrics.NewRegistry()
	b.add(mkSample(reg, grpcCall, map[string]string{"status": "12"}, time.Now(), 3))
	b.add(mkSample(reg, grpcCall, map[string]string{"status": "1"}, time.Now(), 3))
	rows := decodeGRPCRows(t, drainNow(b))
	if len(rows) != 1 || rows[0].RequestName != "reflect" || rows[0].Status != "12" {
		t.Fatalf("rows = %+v, want one row named reflect, status 12", rows)
	}
}

// The reflection call ending CANCELLED forms no row: k6 cancels the reflection
// stream when connect() returns, and native k6 reports no sample for it.
func TestGRPC_ReflectionCancelledFormsNoRow(t *testing.T) {
	b := newGRPCBuffer(t, 0)
	b.add(mkSample(metrics.NewRegistry(), grpcCall, map[string]string{"vu": "1", "scenario": "default", "status": "1"}, time.Now(), 390))
	if rows := drainNow(b); len(rows) != 0 {
		t.Fatalf("rows = %s, want none", rows)
	}
	if p := b.pending(); p != 0 {
		t.Fatalf("pending = %d, want 0", p)
	}
}

// A failed lookup ends UNIMPLEMENTED, then the same connect() cancels the
// stream: exactly one error row, never an error plus an OK.
func TestGRPC_FailedReflectionLookupCountsOnce(t *testing.T) {
	reg := metrics.NewRegistry()
	b := newGRPCBuffer(t, 0)
	at := time.Now()
	b.add(mkSample(reg, grpcCall, map[string]string{"scenario": "default", "status": "12"}, at, 3))
	b.add(mkSample(reg, grpcCall, map[string]string{"scenario": "default", "status": "1"}, at.Add(time.Millisecond), 4))
	rows := decodeGRPCRows(t, drainNow(b))
	if len(rows) != 1 {
		t.Fatalf("rows = %+v, want exactly one", rows)
	}
	if r := rows[0]; r.RequestName != reflectionName || r.Status != "12" || r.StatusMessage != "UNIMPLEMENTED" || r.ErrorCount != 1 {
		t.Errorf("row = %+v, want one UNIMPLEMENTED reflection error row", r)
	}
}

// Only the reflection call's CANCELLED is dropped: a named call ending
// CANCELLED stays an error, and every other reflection status is written.
func TestGRPC_CancelledOutsideReflectionStaysError(t *testing.T) {
	reg := metrics.NewRegistry()
	b := newGRPCBuffer(t, 0)
	b.add(mkSample(reg, grpcCall, callTags(map[string]string{"status": "1"}), time.Now(), 5))
	for _, code := range []string{"14", "4", "16"} {
		b.add(mkSample(reg, grpcCall, map[string]string{"vu": "1", "status": code}, time.Now(), 5))
	}
	b.add(mkSample(reg, grpcCall, map[string]string{"vu": "1"}, time.Now(), 5))
	got := grpcByKey(decodeGRPCRows(t, drainNow(b)))
	if len(got) != 5 {
		t.Fatalf("rows = %v, want 5", got)
	}
	if r := got["/shop.Cart/Add|1"]; r.StatusMessage != "CANCELLED" || r.ErrorCount != 1 {
		t.Errorf("named CANCELLED call = %q err=%d, want CANCELLED 1", r.StatusMessage, r.ErrorCount)
	}
	for _, code := range []string{"14", "4", "16", "NO_STATUS"} {
		if r := got[reflectionName+"|"+code]; r.ErrorCount != 1 {
			t.Errorf("reflection status %s = %+v, want an error row", code, r)
		}
	}
}

func TestGRPC_DropsCall(t *testing.T) {
	g := &grpcEngine{callMetric: grpcCall, reflectionName: reflectionName}
	cases := []struct {
		desc   string
		metric string
		tags   map[string]string
		want   bool
	}{
		{"reflection CANCELLED", grpcCall, map[string]string{"scenario": "default", "status": "1"}, true},
		{"reflection UNIMPLEMENTED", grpcCall, map[string]string{"status": "12"}, false},
		{"reflection DEADLINE_EXCEEDED", grpcCall, map[string]string{"status": "4"}, false},
		{"reflection without status", grpcCall, map[string]string{}, false},
		{"named call CANCELLED", grpcCall, map[string]string{"name": "/a.B/C", "status": "1"}, false},
		{"not the call metric", grpcStreams, map[string]string{"status": "1"}, false},
	}
	for _, c := range cases {
		if got := g.dropsCall(c.metric, c.tags); got != c.want {
			t.Errorf("%s: dropsCall = %v, want %v", c.desc, got, c.want)
		}
	}
	var off *grpcEngine
	if off.dropsCall(grpcCall, map[string]string{"status": "1"}) || off.isRowMetric(grpcCall) || off.isCall(grpcCall) {
		t.Error("an unconfigured engine must match nothing")
	}
}

// ---- Stream rows ----

func TestGRPC_StreamCountersSumPerKey(t *testing.T) {
	reg := metrics.NewRegistry()
	b := newGRPCBuffer(t, 0)
	tags := callTags(map[string]string{"name": "/chat.Room/Talk", "status": ""})
	now := time.Unix(1_700_000_001, 0)
	b.add(mkSample(reg, grpcStreams, tags, now, 1))
	b.add(mkSample(reg, grpcStreams, tags, now, 1))
	for i := 0; i < 5; i++ {
		b.add(mkSample(reg, grpcMsgsSent, tags, now, 1))
	}
	for i := 0; i < 7; i++ {
		b.add(mkSample(reg, grpcMsgsReceived, tags, now, 1))
	}
	b.add(mkSample(reg, grpcStreams, callTags(map[string]string{"name": "/chat.Room/Listen"}), now, 1))

	raw := drainNow(b)
	rows := decodeGRPCRows(t, raw)
	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2 (one per row name)", len(rows))
	}
	by := map[string]grpcRow{}
	for _, r := range rows {
		by[r.RequestName] = r
	}
	talk := by["/chat.Room/Talk"]
	if talk.Protocol != "grpc_stream" || talk.StreamsOpened != 2 || talk.MsgsSent != 5 || talk.MsgsReceived != 7 {
		t.Errorf("talk = %+v", talk)
	}
	if talk.Status != "" || talk.StatusMessage != "" || talk.Duration != 0 || talk.ErrorCount != 0 {
		t.Errorf("stream row status/message/duration/err = %q/%q/%d/%d, want empty/empty/0/0",
			talk.Status, talk.StatusMessage, talk.Duration, talk.ErrorCount)
	}
	if talk.Timestamp != now.UnixMilli() || talk.URL != "cart:50051/shop.Cart/Add" || talk.Group != "::checkout" {
		t.Errorf("talk timestamp/url/group = %d/%q/%q", talk.Timestamp, talk.URL, talk.Group)
	}
	if listen := by["/chat.Room/Listen"]; listen.StreamsOpened != 1 || listen.MsgsSent != 0 {
		t.Errorf("listen = %+v", listen)
	}
	// A zero counter is left out, like on HTTP rows.
	for _, r := range raw {
		if strings.Contains(string(r), `"/chat.Room/Listen"`) && strings.Contains(string(r), `"msgsSent"`) {
			t.Errorf("a zero counter was written: %s", r)
		}
	}
	if again := drainNow(b); len(again) != 0 {
		t.Errorf("second drain = %d rows, want 0 (counters reset per flush)", len(again))
	}
}

// A flush that crosses a bucket boundary keeps each bucket's counters apart.
func TestGRPC_StreamCountersSplitAtBucketBoundary(t *testing.T) {
	reg := metrics.NewRegistry()
	b := newGRPCBuffer(t, 0)
	tags := callTags(map[string]string{"name": "/chat.Room/Talk", "status": ""})
	first, second := time.Unix(1_700_000_008, 0), time.Unix(1_700_000_011, 0)
	b.add(mkSample(reg, grpcMsgsSent, tags, first, 1))
	b.add(mkSample(reg, grpcMsgsSent, tags, first.Add(time.Second), 1))
	b.add(mkSample(reg, grpcMsgsSent, tags, second, 1))

	sent := map[int64]int64{}
	for _, r := range decodeGRPCRows(t, drainNow(b)) {
		sent[r.Timestamp] = r.MsgsSent
	}
	if len(sent) != 2 || sent[first.UnixMilli()] != 2 || sent[second.UnixMilli()] != 1 {
		t.Errorf("msgsSent by row timestamp = %v, want {%d:2, %d:1}", sent, first.UnixMilli(), second.UnixMilli())
	}
}

func TestGRPC_StreamBucketIsConfigurable(t *testing.T) {
	cfg := testSinkConfig()
	withGRPC(cfg)
	cfg.Correlation.GRPCStreamBucket = Duration(time.Minute)
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	b := newMetricBuffer(newRowEngine(cfg), 0, time.Minute)
	reg := metrics.NewRegistry()
	tags := callTags(map[string]string{"status": ""})
	b.add(mkSample(reg, grpcMsgsSent, tags, time.Unix(1_700_000_008, 0), 1))
	b.add(mkSample(reg, grpcMsgsSent, tags, time.Unix(1_700_000_011, 0), 1))
	if rows := decodeGRPCRows(t, drainNow(b)); len(rows) != 1 || rows[0].MsgsSent != 2 {
		t.Fatalf("rows = %+v, want one row summing 2", rows)
	}
}

// Samples that differ on a tag a column reads, directly or through a computed
// value (computed:vus reads the vu tag), sum into separate rows, so a summed
// row never mixes two values of that column.
func TestGRPC_StreamKeyIncludesColumnTags(t *testing.T) {
	reg := metrics.NewRegistry()
	b := newGRPCBuffer(t, 0)
	at := time.Unix(1_700_000_001, 0)
	b.add(mkSample(reg, grpcStreams, callTags(map[string]string{"instance": "a"}), at, 1))
	b.add(mkSample(reg, grpcStreams, callTags(map[string]string{"instance": "b"}), at, 1))
	b.add(mkSample(reg, grpcStreams, callTags(map[string]string{"instance": "b"}), at, 1))
	b.add(mkSample(reg, grpcStreams, callTags(map[string]string{"instance": "b", "vu": "9"}), at, 1))
	got := map[string]int64{}
	for _, r := range decodeGRPCRows(t, drainNow(b)) {
		got[fmt.Sprintf("%s/%d", r.Instance, r.VUs)] = r.StreamsOpened
	}
	if len(got) != 3 || got["a/3"] != 1 || got["b/3"] != 2 || got["b/9"] != 1 {
		t.Fatalf("streamsOpened by instance/vus = %v, want {a/3:1, b/3:2, b/9:1}", got)
	}
}

func TestGRPC_OnlyConfiguredStreamCountersFormRows(t *testing.T) {
	cfg := testSinkConfig()
	cfg.Correlation.GRPCStreamMetrics = &GRPCStreamMetrics{MsgsSent: grpcMsgsSent}
	cfg.Columns = append(cfg.Columns, mustColumns(grpcColumnsJSON)...)
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	b := newMetricBuffer(newRowEngine(cfg), 0, time.Minute)
	reg := metrics.NewRegistry()
	b.add(mkSample(reg, grpcCall, callTags(nil), time.Now(), 5))
	b.add(mkSample(reg, grpcStreams, callTags(nil), time.Now(), 1))
	b.add(mkSample(reg, grpcMsgsSent, callTags(nil), time.Now(), 3))
	rows := decodeGRPCRows(t, drainNow(b))
	if len(rows) != 1 || rows[0].Protocol != "grpc_stream" || rows[0].MsgsSent != 3 || rows[0].StreamsOpened != 0 {
		t.Fatalf("rows = %+v, want one stream row with msgsSent 3", rows)
	}
}

// ---- Buffering ----

// gRPC rows are complete on arrival, so they leave on every tick, even one
// that holds back request rows still settling.
func TestGRPC_DrainsOnEveryTick(t *testing.T) {
	reg := metrics.NewRegistry()
	b := newGRPCBuffer(t, 0)
	b.add(mkSample(reg, "http_reqs", reqTags("1"), time.Now(), 1))
	b.add(mkSample(reg, grpcCall, callTags(nil), time.Now(), 5))
	b.add(mkSample(reg, grpcStreams, callTags(nil), time.Now(), 1))
	rows := decodeGRPCRows(t, b.drainReady(time.Now().Add(-time.Hour)))
	if len(rows) != 2 || rows[0].Protocol == "" || rows[1].Protocol == "" {
		t.Fatalf("rows = %+v, want the two gRPC rows only", rows)
	}
	if p := b.pending(); p != 1 {
		t.Fatalf("pending = %d, want 1 (the request)", p)
	}
}

func TestGRPC_DrainAllAndPending(t *testing.T) {
	reg := metrics.NewRegistry()
	b := newGRPCBuffer(t, 0)
	b.add(mkSample(reg, grpcCall, callTags(nil), time.Now(), 5))
	b.add(mkSample(reg, grpcStreams, callTags(nil), time.Now(), 1))
	b.add(mkSample(reg, grpcMsgsSent, callTags(nil), time.Now(), 1))
	if p := b.pending(); p != 2 {
		t.Errorf("pending = %d, want 2", p)
	}
	if rows := b.drainAll(); len(rows) != 2 {
		t.Errorf("drainAll = %d rows, want 2", len(rows))
	}
	if p := b.pending(); p != 0 {
		t.Errorf("pending after drain = %d, want 0", p)
	}
}

func TestGRPC_CapShedsNewRows(t *testing.T) {
	reg := metrics.NewRegistry()
	b := newGRPCBuffer(t, 1)
	b.add(mkSample(reg, grpcCall, callTags(nil), time.Now(), 5))
	b.add(mkSample(reg, grpcCall, callTags(nil), time.Now(), 5))
	at := time.Unix(1_700_000_001, 0)
	b.add(mkSample(reg, grpcStreams, callTags(nil), at, 1))
	b.add(mkSample(reg, grpcStreams, callTags(nil), at, 1))                                     // same key: summed
	b.add(mkSample(reg, grpcStreams, callTags(map[string]string{"name": "/other.S/M"}), at, 1)) // new key: shed
	if d := b.droppedCount(); d != 2 {
		t.Errorf("dropped = %d, want 2", d)
	}
	rows := decodeGRPCRows(t, b.drainAll())
	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2", len(rows))
	}
}

// With no gRPC configuration gRPC samples form no rows, as before.
func TestGRPC_UnconfiguredFormsNoRows(t *testing.T) {
	reg := metrics.NewRegistry()
	b := newTestBuffer(t, 0)
	for _, name := range []string{grpcCall, grpcStreams, grpcMsgsSent, grpcMsgsReceived} {
		b.add(mkSample(reg, name, callTags(nil), time.Now(), 5))
	}
	if rows := b.drainAll(); len(rows) != 0 {
		t.Errorf("rows = %s, want none", rows)
	}
	if p := b.pending(); p != 0 {
		t.Errorf("pending = %d, want 0", p)
	}
}

// A script's own metric starting with grpc_ is not a gRPC row metric.
func TestGRPC_CustomGRPCPrefixedMetricIgnored(t *testing.T) {
	b := newGRPCBuffer(t, 0)
	b.add(mkSample(metrics.NewRegistry(), "grpc_custom_latency", callTags(nil), time.Now(), 5))
	if rows := drainNow(b); len(rows) != 0 {
		t.Errorf("rows = %s, want none", rows)
	}
}

// ---- HTTP and WebSocket rows are unchanged with the gRPC configuration set ----

const (
	goldenGRPCCallRow = `{"timestamp":1699999999988,"job":"job-const","scenario":"default","status":"0","statusMessage":"OK",` +
		`"url":"cart:50051/shop.Cart/Add","requestName":"/shop.Cart/Add","group":"::checkout","vus":3,"bytesReceived":0,"bytesSent":0,` +
		`"latency":0,"connect":0,"duration":12,"errorCount":0,"instance":"main","protocol":"grpc"}`
	goldenGRPCStreamRow = `{"timestamp":1700000000000,"job":"job-const","scenario":"default","status":"","statusMessage":"",` +
		`"url":"cart:50051/shop.Cart/Add","requestName":"/shop.Cart/Add","group":"::checkout","vus":3,"bytesReceived":0,"bytesSent":0,` +
		`"latency":0,"connect":0,"duration":0,"errorCount":0,"instance":"main","protocol":"grpc_stream","streamsOpened":1,"msgsSent":2}`
)

func grpcFeatureSamples(reg *metrics.Registry) []metrics.Sample {
	at := time.UnixMilli(1_700_000_000_000)
	stream := callTags(map[string]string{"status": ""})
	return append(featureSamples(reg),
		mkSample(reg, grpcCall, callTags(nil), at, 12),
		mkSample(reg, grpcCall, map[string]string{"status": "1"}, at, 4), // dropped
		mkSample(reg, grpcStreams, stream, at, 1),
		mkSample(reg, grpcMsgsSent, stream, at, 2),
	)
}

func TestGRPC_ConfiguredBufferKeepsHTTPAndWSRowsByteIdentical(t *testing.T) {
	reg := metrics.NewRegistry()
	b := newConfiguredBuffer(t, withGRPC)
	for _, s := range grpcFeatureSamples(reg) {
		b.add(s)
	}
	got := map[string]bool{}
	for _, r := range drainNow(b) {
		got[string(r)] = true
	}
	for _, want := range []string{goldenRequestRow, goldenWSRow, goldenGRPCCallRow, goldenGRPCStreamRow} {
		if !got[want] {
			t.Errorf("missing row\n%s\nin\n%v", want, sortedRows(got))
		}
	}
	if len(got) != 4 {
		t.Errorf("rows = %d, want 4:\n%v", len(got), sortedRows(got))
	}
}

func TestGRPC_ConfiguredSinkKeepsHTTPAndWSPayloadsByteIdentical(t *testing.T) {
	rec := newRecorder(t)
	s, _ := testSink(t, rec.srv.URL, withGRPC)
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	s.AddMetricSamples(samples(grpcFeatureSamples(metrics.NewRegistry())...))
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(strings.Join(rec.bodies["requests"], ""), "\n"), "\n")
	want := []string{goldenRequestRow, goldenGRPCCallRow, goldenGRPCStreamRow, goldenWSRow}
	sort.Strings(lines)
	sort.Strings(want)
	if strings.Join(lines, "\n") != strings.Join(want, "\n") {
		t.Fatalf("request payload =\n%s\nwant\n%s", strings.Join(lines, "\n"), strings.Join(want, "\n"))
	}
	if got, want := strings.Join(rec.bodies["checks"], ""), goldenCheckRow+"\n"; got != want {
		t.Fatalf("check payload =\n%s\nwant\n%s", got, want)
	}
}

func sortedRows(set map[string]bool) []string {
	out := make([]string, 0, len(set))
	for r := range set {
		out = append(out, r)
	}
	sort.Strings(out)
	return out
}

// ---- Data marker and check correlation ----

func TestGRPC_DataMarker(t *testing.T) {
	cases := []struct {
		desc   string
		mutate func(*Config)
		metric string
		tags   map[string]string
		want   bool
	}{
		{"call", withGRPC, grpcCall, callTags(nil), true},
		{"stream counter", withGRPC, grpcStreams, callTags(nil), true},
		{"reflection CANCELLED", withGRPC, grpcCall, map[string]string{"vu": "1", "status": "1"}, false},
		{"reflection UNIMPLEMENTED", withGRPC, grpcCall, map[string]string{"vu": "1", "status": "12"}, true},
		{"custom grpc_ metric", withGRPC, "grpc_custom_latency", callTags(nil), false},
		{"unconfigured", nil, grpcCall, callTags(nil), false},
	}
	for _, c := range cases {
		t.Run(c.desc, func(t *testing.T) {
			s, dir := testSink(t, "http://127.0.0.1:1", c.mutate)
			s.AddMetricSamples(samples(mkSample(metrics.NewRegistry(), c.metric, c.tags, time.Unix(1700000000, 0), 1)))
			if got := exists(filepath.Join(dir, "data")); got != c.want {
				t.Fatalf("script data marked = %v, want %v", got, c.want)
			}
		})
	}
}

// Even a data prefix covering grpc_ does not let the dropped sample mark data.
func TestGRPC_DroppedSampleNeverMarksData(t *testing.T) {
	s, dir := testSink(t, "http://127.0.0.1:1", func(c *Config) {
		withGRPC(c)
		c.Markers.DataMetricPrefixes = append(c.Markers.DataMetricPrefixes, "grpc_")
	})
	s.AddMetricSamples(samples(mkSample(metrics.NewRegistry(), grpcCall, map[string]string{"status": "1"}, time.Unix(1700000000, 0), 1)))
	if exists(filepath.Join(dir, "data")) {
		t.Fatal("the reflection call's CANCELLED marked script data")
	}
}

// checkFeed pushes samples one at a time, each a millisecond after the last.
type checkFeed struct {
	t   *testing.T
	s   *sink
	reg *metrics.Registry
	at  time.Time
}

func newCheckFeed(t *testing.T, mutate func(*Config)) *checkFeed {
	s, _ := testSink(t, "http://127.0.0.1:1", mutate)
	return &checkFeed{t: t, s: s, reg: metrics.NewRegistry(), at: time.Unix(1700000000, 0)}
}

func (f *checkFeed) push(name string, tags map[string]string) {
	f.at = f.at.Add(time.Millisecond)
	f.s.AddMetricSamples(samples(mkSample(f.reg, name, tags, f.at, 12)))
}

func (f *checkFeed) http(vu, name, status string) {
	f.push("http_reqs", map[string]string{"vu": vu, "method": "GET", "name": name, "status": status})
}

func (f *checkFeed) call(vu string, tags map[string]string) {
	merged := map[string]string{"vu": vu}
	for k, v := range tags {
		merged[k] = v
	}
	f.push(grpcCall, merged)
}

func (f *checkFeed) check(vu, name string) {
	f.push("checks", map[string]string{"vu": vu, "check": name})
}

// labels returns "check=label/status" for every check row, in order.
func (f *checkFeed) labels() string {
	var out []string
	for _, a := range decodeAssertions(f.t, f.s.assertions.drain()) {
		out = append(out, a.Name+"="+a.Label+"/"+a.Status)
	}
	return strings.Join(out, " ")
}

var sayHello = map[string]string{
	"name": "/hello.HelloService/SayHello", "service": "hello.HelloService", "method": "SayHello",
	"url": "grpcbin.example:9001/hello.HelloService/SayHello", "status": "0",
}

func TestGRPC_CheckCorrelation(t *testing.T) {
	cases := []struct {
		desc string
		feed func(f *checkFeed)
		want string
	}{
		{"gRPC call after HTTP", func(f *checkFeed) {
			f.http("1", "GET /orders", "200")
			f.call("1", sayHello)
			f.check("1", "ok")
		}, "ok=/hello.HelloService/SayHello/0"},
		{"custom name and error status", func(f *checkFeed) {
			f.call("1", map[string]string{"name": "place order", "service": "shop.Orders", "method": "Place", "status": "14"})
			f.check("1", "ok")
		}, "ok=place order/14"},
		{"no status uses the sentinel", func(f *checkFeed) {
			f.http("1", "GET /orders", "200")
			f.call("1", map[string]string{"name": "/hello.HelloService/SayHello"})
			f.check("1", "ok")
		}, "ok=/hello.HelloService/SayHello/NO_STATUS"},
		{"interleaved VUs", func(f *checkFeed) {
			f.http("1", "GET /orders", "200")
			f.call("2", sayHello)
			f.check("1", "a")
			f.check("2", "b")
			f.call("1", map[string]string{"name": "place order", "status": "3"})
			f.http("2", "GET /cart", "404")
			f.check("2", "c")
			f.check("1", "d")
		}, "a=GET /orders/200 b=/hello.HelloService/SayHello/0 c=GET /cart/404 d=place order/3"},
		{"stream counters do not relabel; the stream's end does", func(f *checkFeed) {
			f.http("1", "GET /before", "200")
			f.push(grpcStreams, map[string]string{"vu": "1", "name": "/route.Guide/RouteChat"})
			f.check("1", "a")
			f.call("1", map[string]string{"name": "/route.Guide/RouteChat", "status": "0"})
			f.check("1", "b")
			f.http("1", "GET /after", "200")
			f.check("1", "c")
		}, "a=GET /before/200 b=/route.Guide/RouteChat/0 c=GET /after/200"},
		{"reflection CANCELLED labels nothing", func(f *checkFeed) {
			f.call("1", sayHello)
			f.call("1", map[string]string{"status": "1"})
			f.check("1", "a")
		}, "a=/hello.HelloService/SayHello/0"},
		{"failed reflection then check", func(f *checkFeed) {
			f.call("1", map[string]string{"status": "12"})
			f.call("1", map[string]string{"status": "1"})
			f.check("1", "a")
		}, "a=" + reflectionName + "/12"},
		{"no vu tag leaves checks unlabelled", func(f *checkFeed) {
			f.push("http_reqs", map[string]string{"name": "GET /orders", "status": "200"})
			f.push(grpcCall, sayHello)
			f.push("checks", map[string]string{"check": "a"})
		}, "a=/"},
	}
	for _, c := range cases {
		t.Run(c.desc, func(t *testing.T) {
			f := newCheckFeed(t, withGRPC)
			c.feed(f)
			if got := f.labels(); got != c.want {
				t.Fatalf("checks = %q, want %q", got, c.want)
			}
		})
	}
}

func TestGRPC_UnconfiguredLeavesCheckCorrelationAlone(t *testing.T) {
	f := newCheckFeed(t, nil)
	f.http("1", "GET /orders", "200")
	f.call("1", sayHello)
	f.check("1", "ok")
	if got := f.labels(); got != "ok=GET /orders/200" {
		t.Fatalf("checks = %q, want the HTTP request's label", got)
	}
}

// ---- Configuration ----

func TestGRPC_ConfigIsValidated(t *testing.T) {
	cases := map[string]struct {
		mutate func(*Config)
		want   string
	}{
		"call is a request metric": {func(c *Config) { c.Correlation.GRPCCallMetric = "http_reqs" }, "grpcCallMetric"},
		"call is the check metric": {func(c *Config) { c.Correlation.GRPCCallMetric = "checks" }, "the check metric"},
		"stream is a WebSocket metric": {func(c *Config) {
			c.Correlation.GRPCStreamMetrics = &GRPCStreamMetrics{MsgsSent: "ws_msgs_sent"}
		}, "WebSocket"},
		"stream equals call": {func(c *Config) {
			c.Correlation.GRPCCallMetric = grpcCall
			c.Correlation.GRPCStreamMetrics = &GRPCStreamMetrics{StreamsOpened: grpcCall}
		}, "the gRPC call metric"},
		"duplicate stream metric": {func(c *Config) {
			c.Correlation.GRPCStreamMetrics = &GRPCStreamMetrics{MsgsSent: "m", MsgsReceived: "m"}
		}, "a gRPC stream metric"},
		"empty stream metrics": {func(c *Config) { c.Correlation.GRPCStreamMetrics = &GRPCStreamMetrics{} }, "at least one"},
		"reflection name without call": {func(c *Config) {
			c.Correlation.GRPCStreamMetrics = &GRPCStreamMetrics{StreamsOpened: grpcStreams}
			c.Correlation.GRPCReflectionName = "r"
		}, "grpcReflectionName"},
		"bucket without streams": {func(c *Config) {
			c.Correlation.GRPCCallMetric = grpcCall
			c.Correlation.GRPCStreamBucket = Duration(time.Second)
		}, "grpcStreamBucket"},
		"protocol without gRPC": {func(c *Config) {
			c.Columns = append(c.Columns, mustColumns(`[{"name":"p","from":"computed:protocol"}]`)...)
		}, "computed:protocol requires"},
		"stream counter without streams": {func(c *Config) {
			c.Correlation.GRPCCallMetric = grpcCall
			c.Columns = append(c.Columns, mustColumns(`[{"name":"s","from":"computed:msgsSent"}]`)...)
		}, "computed:msgsSent requires sink.correlation.grpcStreamMetrics"},
		"stream counter on checks": {func(c *Config) {
			withGRPC(c)
			c.AssertionColumns = append(c.AssertionColumns, mustColumns(`[{"name":"s","from":"computed:msgsSent"}]`)...)
		}, "unknown computed"},
		"verdict is the call metric": {func(c *Config) {
			withGRPC(c)
			c.Correlation.VerdictMetric = grpcCall
		}, "the gRPC call metric"},
		"join is a stream metric": {func(c *Config) {
			withGRPC(c)
			c.Correlation.JoinMetrics = []string{grpcStreams}
		}, "a gRPC stream metric"},
		"seen is the call metric": {func(c *Config) {
			withGRPC(c)
			c.Summary = baseSummary(filepath.Join(string(filepath.Separator), "tmp", "summary"))
			c.Summary.Keys.Seen = map[string]string{"x": grpcCall}
		}, "never becomes a row"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := testSinkConfig()
			tc.mutate(cfg)
			if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want it to mention %q", err, tc.want)
			}
		})
	}
	cfg := testSinkConfig()
	withGRPC(cfg)
	cfg.Correlation.GRPCReflectionName = "r"
	cfg.Correlation.GRPCStreamBucket = Duration(5 * time.Second)
	if err := cfg.Validate(); err != nil {
		t.Fatalf("full gRPC configuration rejected: %v", err)
	}
}

func TestGRPC_ConfigDecodesStrictly(t *testing.T) {
	var c CorrelationConfig
	dec := json.NewDecoder(strings.NewReader(`{"grpcStreamMetrics": {"streamsOpened": "a", "streams": "b"}}`))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err == nil || !strings.Contains(err.Error(), "unknown field") {
		t.Fatalf("err = %v, want an unknown field error", err)
	}
	dec = json.NewDecoder(strings.NewReader(`{"grpcStreamBucket": "soon"}`))
	if err := dec.Decode(&c); err == nil || !strings.Contains(err.Error(), "duration") {
		t.Fatalf("err = %v, want a duration error", err)
	}
}

// omitEmpty leaves an empty column out; without it the column is always written.
func TestColumn_OmitEmpty(t *testing.T) {
	cols, err := compileColumns(mustColumns(`[
		{"name":"a","from":"tag:a","omitEmpty":true},
		{"name":"b","from":"tag:b"},
		{"name":"n","from":"computed:duration","omitEmpty":true},
		{"name":"u","from":"tag:u","type":"uint","max":9,"omitEmpty":true}
	]`), requestBuiltins, nil, "c")
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		tags     map[string]string
		duration int64
		want     string
	}{
		{map[string]string{}, 0, `{"b":""}`},
		{map[string]string{"a": "x", "u": "3"}, 5, `{"a":"x","b":"","n":5,"u":3}`},
		{map[string]string{"b": "y", "u": "99"}, 0, `{"b":"y"}`},
	}
	for _, c := range cases {
		v := rowView{tags: c.tags, duration: c.duration}
		if got := string(cols.appendRow(nil, &v)); got != c.want {
			t.Errorf("row = %s, want %s", got, c.want)
		}
	}
	only, _ := compileColumns(mustColumns(`[{"name":"a","from":"tag:a","omitEmpty":true}]`), requestBuiltins, nil, "c")
	if got := string(only.appendRow(nil, &rowView{tags: map[string]string{}})); got != `{}` {
		t.Errorf("all-omitted row = %s, want {}", got)
	}
}
