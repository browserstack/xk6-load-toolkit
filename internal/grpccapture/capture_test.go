package grpccapture

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	grpcstats "google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

// Plain `go test ./...` runs against stock k6 (the recorder is tested directly; hook.go needs
// the patched k6 and the k6patched tag, which only build.sh sets). Validate rejects a section on a
// binary without the hooks, so the tests validate as a patched build would; one test checks the
// stock behaviour explicitly.
func TestMain(m *testing.M) {
	hooksAvailable = true
	os.Exit(m.Run())
}

func ip(n int) *int { return &n }

func baseEnv() *Config {
	return &Config{File: "/tmp/unused", TotalVUs: 1, MaxSuccess: ip(20), MaxErrors: ip(30)}
}

type memSink struct{ bytes.Buffer }

func newTestRecorder(t *testing.T, env *Config) (*recorder, *memSink) {
	t.Helper()
	if err := env.Validate(); err != nil {
		t.Fatalf("invalid test config: %v", err)
	}
	r := newRecorder(resolve(env, io.Discard))
	sink := &memSink{}
	r.open = func(string) (io.Writer, error) { return sink, nil }
	r.now = func() time.Time { return time.UnixMilli(1762761712010) }
	return r, sink
}

func (m *memSink) samples(t *testing.T) []sample {
	t.Helper()
	var out []sample
	for _, line := range strings.Split(strings.TrimSpace(m.String()), "\n") {
		if line == "" {
			continue
		}
		var s sample
		if err := json.Unmarshal([]byte(line), &s); err != nil {
			t.Fatalf("bad line %q: %v", line, err)
		}
		out = append(out, s)
	}
	return out
}

// runCall drives one RPC through the recorder the way k6's stats handler does.
func runCall(t *testing.T, r *recorder, vu uint64, method string, tags map[string]string, callErr error) {
	t.Helper()
	ctx := r.TagRPC(context.Background(), &grpcstats.RPCTagInfo{FullMethodName: method}, vu)
	c := grpcCall{tags: func() map[string]string { return tags }}
	req, _ := structpb.NewStruct(map[string]any{"orderId": "A-1001"})
	resp, _ := structpb.NewStruct(map[string]any{"ok": true})
	r.HandleRPC(ctx, &grpcstats.OutHeader{FullMethod: method, Header: metadata.Pairs("authorization", "Bearer x", "tenant", "acme")}, c)
	r.HandleRPC(ctx, &grpcstats.OutPayload{Payload: req}, c)
	r.HandleRPC(ctx, &grpcstats.InHeader{Header: metadata.Pairs("content-type", "application/grpc")}, c)
	if callErr == nil {
		r.HandleRPC(ctx, &grpcstats.InPayload{Payload: resp}, c)
	}
	r.HandleRPC(ctx, &grpcstats.InTrailer{Trailer: metadata.Pairs("grpc-status", "0")}, c)
	r.HandleRPC(ctx, &grpcstats.End{BeginTime: time.UnixMilli(1762761700000), Error: callErr}, c)
}

// The VU-selection shuffle is part of this extension's documented behaviour (see
// selectCapturingVUIDs): these golden vectors pin it, so a change to the algorithm fails here
// instead of silently capturing a different set of VUs for the same seed.
func TestSelectCapturingVUIDsGoldenVectors(t *testing.T) {
	const limit = 20
	cases := []struct {
		n    int
		seed uint32
		want []uint64
	}{
		{5, 0, []uint64{1, 2, 3, 4, 5}},
		{50, 12345, []uint64{1, 5, 8, 10, 12, 16, 17, 22, 24, 27, 30, 33, 34, 36, 41, 42, 43, 46, 47, 50}},
		{1000, 32767, []uint64{16, 18, 34, 36, 54, 92, 118, 162, 180, 208, 230, 238, 254, 286, 459, 486, 545, 576, 699, 729}},
		{30, 4294967295, []uint64{1, 2, 3, 6, 7, 8, 10, 11, 12, 14, 16, 17, 19, 20, 21, 22, 24, 25, 27, 29}},
	}
	for _, tc := range cases {
		got := make([]uint64, 0, limit)
		for id := range selectCapturingVUIDs(tc.n, tc.seed, limit) {
			got = append(got, id)
		}
		sort.Slice(got, func(i, j int) bool { return got[i] < got[j] })
		if strings.Join(strings.Fields(strings.Trim(jsonOf(got), "[]")), "") != strings.Trim(jsonOf(tc.want), "[]") {
			t.Errorf("n=%d seed=%d: got %v want %v", tc.n, tc.seed, got, tc.want)
		}
	}
}

func jsonOf(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func TestConfigValidateAndResolve(t *testing.T) {
	c := &Config{
		File: "/x", TotalVUs: 40, VUSeed: -1, MaxSuccess: ip(10), MaxErrors: ip(15),
		Exclude: []ExcludeRule{{Pattern: "/a.B/C"}, {Pattern: "(", Regex: true}, {Pattern: "^/pay\\.", Regex: true}},
	}
	// A regex that does not compile does not fail validation: an exclude rule only trims capture.
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() = %v, want nil (resolve skips the rule with a warning)", err)
	}
	var warn bytes.Buffer
	cfg := resolve(c, &warn)
	if cfg.totalVUs != 40 || cfg.seed != 4294967295 || cfg.maxUniqueSuccess != 10 || cfg.maxUniqueError != 15 {
		t.Fatalf("unexpected cfg %+v", cfg)
	}
	// Absent caps: every VU captures and there is no per-scenario error cap.
	if cfg.maxCapturingVUs != noLimit || cfg.maxErrorsPerScenario != noLimit || !cfg.captureMessages {
		t.Fatalf("defaults %+v", cfg)
	}
	// resolve skips the rule that does not compile with one warning naming its index.
	if len(cfg.exclude) != 2 || cfg.exclude[0].pattern != "/a.B/C" || cfg.exclude[1].regex == nil {
		t.Fatalf("exclude %+v", cfg.exclude)
	}
	if got := warn.String(); strings.Count(got, "\n") != 1 || !strings.Contains(got, "exclude[1]") {
		t.Fatalf("warning %q, want one line naming exclude[1]", got)
	}
	if resolve(&Config{File: "/x"}, nil).totalVUs != 1 {
		t.Fatal("totalVUs must default to 1")
	}
	// Explicit values, including 0 where it is allowed, are kept as given.
	explicit := resolve(&Config{File: "/x", MaxCapturingVUs: ip(3), MaxSuccess: ip(0), MaxErrors: ip(0), MaxErrorsPerScenario: ip(2)}, nil)
	if explicit.maxCapturingVUs != 3 || explicit.maxUniqueSuccess != 0 || explicit.maxUniqueError != 0 || explicit.maxErrorsPerScenario != 2 {
		t.Fatalf("explicit %+v", explicit)
	}

	for name, bad := range map[string]*Config{
		"no file":                   {},
		"negative cap":              {File: "/x", MaxErrors: ip(-1)},
		"negative totalVUs":         {File: "/x", TotalVUs: -1},
		"zero maxCapturingVUs":      {File: "/x", MaxCapturingVUs: ip(0)},
		"zero maxErrorsPerScenario": {File: "/x", MaxErrorsPerScenario: ip(0)},
		"empty pattern":             {File: "/x", Exclude: []ExcludeRule{{}}},
		"empty redact key":          {File: "/x", RedactKeys: []string{" "}},
	} {
		if bad.Validate() == nil {
			t.Errorf("%s: want a validation error", name)
		}
	}
}

// A stock k6 build has no gRPC hooks: the section must fail validation rather than be accepted
// and record nothing.
func TestValidateRejectsTheSectionWithoutHooks(t *testing.T) {
	hooksAvailable = false
	defer func() { hooksAvailable = true }()
	err := (&Config{File: "/x"}).Validate()
	if err == nil || !strings.Contains(err.Error(), "no gRPC hooks") {
		t.Fatalf("Validate() = %v, want the missing-hooks error", err)
	}
}

// A section with only a file captures with the default caps.
func TestFileOnlySectionCaptures(t *testing.T) {
	r, sink := newTestRecorder(t, &Config{File: "/tmp/unused"})
	runCall(t, r, 1, "/a.B/C", map[string]string{}, nil)
	runCall(t, r, 1, "/a.B/C", map[string]string{}, status.Error(codes.Internal, "x"))
	if got := sink.samples(t); len(got) != 2 {
		t.Fatalf("file-only section kept %d samples, want 2", len(got))
	}
	if r.cfg.maxUniqueSuccess != defaultMaxSuccess || r.cfg.maxUniqueError != defaultMaxErrors || defaultMaxSuccess < 1 || defaultMaxErrors < 1 {
		t.Fatalf("defaults %+v", r.cfg)
	}
}

// With maxCapturingVUs absent every VU captures.
func TestEveryVUCapturesWithoutACap(t *testing.T) {
	env := baseEnv()
	env.TotalVUs = 50
	r, _ := newTestRecorder(t, env)
	if len(r.capturing) != 50 {
		t.Fatalf("%d capturing VUs, want all 50", len(r.capturing))
	}
}

func TestCapturesAnOKAndAnErrorCall(t *testing.T) {
	r, sink := newTestRecorder(t, baseEnv())
	tags := map[string]string{"scenario": "orders", "name": "place-order"}
	runCall(t, r, 1, "/orders.OrderService/PlaceOrder", tags, nil)
	runCall(t, r, 1, "/orders.OrderService/PlaceOrder", tags, status.Error(codes.Unavailable, "connection refused"))

	got := sink.samples(t)
	if len(got) != 2 {
		t.Fatalf("want 2 samples, got %d", len(got))
	}
	ok, failed := got[0], got[1]
	if ok.Code != 0 || ok.Name != "place-order" || ok.Scenario != "orders" || ok.Method != "/orders.OrderService/PlaceOrder" {
		t.Fatalf("ok sample %+v", ok)
	}
	if ok.TS != 1762761700000 {
		t.Fatalf("ts %d", ok.TS)
	}
	if ok.Request.Message == nil || *ok.Request.Message != `{"orderId":"A-1001"}` {
		t.Fatalf("request message %v", ok.Request.Message)
	}
	if ok.Response.Message == nil || *ok.Response.Message != `{"ok":true}` || ok.Response.Error != nil {
		t.Fatalf("response %+v", ok.Response)
	}
	// Metadata is written as received; redact it before it leaves the machine.
	if ok.Request.Metadata["tenant"] != "acme" || ok.Response.Headers["content-type"] != "application/grpc" ||
		ok.Response.Trailers["grpc-status"] != "0" {
		t.Fatalf("metadata %+v / %+v", ok.Request, ok.Response)
	}
	if failed.Code != 14 || failed.Response.Message != nil || failed.Response.Error == nil ||
		*failed.Response.Error != "connection refused" {
		t.Fatalf("error sample %+v", failed)
	}
}

func TestSkipsNonCapturingVUsAndReflection(t *testing.T) {
	env := baseEnv()
	env.TotalVUs = 50
	env.VUSeed = 12345
	env.MaxCapturingVUs = ip(20)
	r, sink := newTestRecorder(t, env)
	// VU 2 is not in the seed-12345 selection; VU 1 is.
	runCall(t, r, 2, "/a.B/C", map[string]string{}, nil)
	runCall(t, r, 1, "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo", map[string]string{}, nil)
	if sink.Len() != 0 {
		t.Fatalf("captured %q", sink.String())
	}
	runCall(t, r, 1, "/a.B/C", map[string]string{}, nil)
	if got := sink.samples(t); len(got) != 1 || got[0].Name != "/a.B/C" || got[0].Scenario != "default" {
		t.Fatalf("got %+v", got)
	}
}

func TestDedupesAndCaps(t *testing.T) {
	env := baseEnv()
	env.MaxSuccess, env.MaxErrors = ip(2), ip(3)
	r, sink := newTestRecorder(t, env)
	for i := 0; i < 3; i++ {
		runCall(t, r, 1, "/a.B/One", map[string]string{}, nil) // one OK combination, deduped
	}
	runCall(t, r, 1, "/a.B/Two", map[string]string{}, nil)
	runCall(t, r, 1, "/a.B/Three", map[string]string{}, nil) // over the success cap
	for _, code := range []codes.Code{codes.Internal, codes.NotFound, codes.Aborted, codes.DataLoss} {
		runCall(t, r, 1, "/a.B/One", map[string]string{}, status.Error(code, "x")) // 4th error is over the cap
	}
	var ok, failed int
	for _, s := range sink.samples(t) {
		if s.Code == 0 {
			ok++
		} else {
			failed++
		}
	}
	if ok != 2 || failed != 3 {
		t.Fatalf("ok=%d failed=%d", ok, failed)
	}
	if !r.full() {
		t.Fatal("both caps reached but recorder not full")
	}
	// A full recorder attaches no per-call state at all.
	if ctx := r.TagRPC(context.Background(), &grpcstats.RPCTagInfo{FullMethodName: "/a.B/C"}, 1); ctx.Value(callKey{}) != nil {
		t.Fatal("full recorder still tracks calls")
	}
}

// The dedupe key is (scenario, name, code) as a tuple: a scenario or name containing the old
// "|" separator does not collide with another pair.
func TestDedupeKeyDoesNotCollideOnTheSeparator(t *testing.T) {
	r, sink := newTestRecorder(t, baseEnv())
	runCall(t, r, 1, "/x", map[string]string{"scenario": "a|b", "name": "c"}, nil)
	runCall(t, r, 1, "/x", map[string]string{"scenario": "a", "name": "b|c"}, nil)
	if got := len(sink.samples(t)); got != 2 {
		t.Fatalf("kept %d samples, want 2: (a|b, c) and (a, b|c) are different calls", got)
	}
}

// Once full, a call costs one atomic load in TagRPC: no allocation and no lock.
func TestFullRecorderTagRPCDoesNotAllocate(t *testing.T) {
	env := baseEnv()
	env.MaxSuccess, env.MaxErrors = ip(0), ip(0)
	r, _ := newTestRecorder(t, env)
	if !r.full() {
		t.Fatal("a recorder with both caps at 0 must start full")
	}
	ctx, info := context.Background(), &grpcstats.RPCTagInfo{FullMethodName: "/a.B/C"}
	if n := testing.AllocsPerRun(100, func() { _ = r.TagRPC(ctx, info, 1) }); n != 0 {
		t.Fatalf("TagRPC on a full recorder allocated %v times per call", n)
	}
}

// A call that cannot win a slot ends without the recorder mutex, even while the recorder is not
// full: a duplicate key (the steady state of a healthy run with fewer distinct names than
// maxSuccess), an OK call once the success cap is reached, and an error once the error cap is.
func TestCallThatCannotBeKeptSkipsTheMutex(t *testing.T) {
	env := baseEnv()
	env.MaxSuccess, env.MaxErrors = ip(2), ip(1)
	r, sink := newTestRecorder(t, env)
	// lockedCall runs one call while the test holds the recorder mutex: a call that took the
	// mutex would block there.
	lockedCall := func(name, method string, err error) {
		t.Helper()
		r.mu.Lock()
		done := make(chan struct{})
		go func() { runCall(t, r, 1, method, map[string]string{}, err); close(done) }()
		select {
		case <-done:
			r.mu.Unlock()
		case <-time.After(2 * time.Second):
			r.mu.Unlock()
			<-done
			t.Fatalf("%s: the call waited for the recorder mutex", name)
		}
	}

	runCall(t, r, 1, "/a.B/One", map[string]string{}, nil)
	if r.successFull.Load() {
		t.Fatal("one OK of two must not fill the success cap")
	}
	lockedCall("duplicate OK before the cap", "/a.B/One", nil)

	runCall(t, r, 1, "/a.B/Two", map[string]string{}, nil) // fills the success cap
	if r.full() || !r.successFull.Load() || r.errorsFull.Load() {
		t.Fatalf("full=%v successFull=%v errorsFull=%v", r.full(), r.successFull.Load(), r.errorsFull.Load())
	}
	lockedCall("OK past the success cap", "/a.B/Three", nil)

	runCall(t, r, 1, "/a.B/One", map[string]string{}, status.Error(codes.Internal, "x")) // fills the error cap
	if !r.full() {
		t.Fatal("both caps reached but recorder not full")
	}
	if got := len(sink.samples(t)); got != 3 {
		t.Fatalf("kept %d samples, want 3", got)
	}
}

func TestPerScenarioErrorCap(t *testing.T) {
	env := baseEnv()
	env.MaxSuccess, env.MaxErrors, env.MaxErrorsPerScenario = ip(100), ip(150), ip(7)
	r, sink := newTestRecorder(t, env)
	for i := 0; i < 20; i++ {
		runCall(t, r, 1, "/a.B/M"+strings.Repeat("x", i), map[string]string{"scenario": "s1"}, status.Error(codes.Internal, "x"))
	}
	runCall(t, r, 1, "/a.B/M", map[string]string{"scenario": "s2"}, status.Error(codes.Internal, "x"))
	counts := map[string]int{}
	for _, s := range sink.samples(t) {
		counts[s.Scenario]++
	}
	if counts["s1"] != 7 || counts["s2"] != 1 {
		t.Fatalf("counts %+v", counts)
	}
}

func TestExclusionDropsOnlyOKCalls(t *testing.T) {
	env := baseEnv()
	env.Exclude = []ExcludeRule{{Pattern: "/a.B/Health"}}
	r, sink := newTestRecorder(t, env)
	runCall(t, r, 1, "/a.B/Health", map[string]string{}, nil)
	runCall(t, r, 1, "/a.B/Health", map[string]string{}, status.Error(codes.Unavailable, "down"))
	got := sink.samples(t)
	if len(got) != 1 || got[0].Code != 14 {
		t.Fatalf("got %+v", got)
	}
}

// k6 names a call "/pkg.Service/Method"; rules are usually written without the leading
// slash. Either spelling must match either side.
func TestExcludeRuleMatchesWithOrWithoutLeadingSlash(t *testing.T) {
	exact := func(p string) excludeRule { return excludeRule{pattern: p} }
	re := func(p string) excludeRule { return excludeRule{pattern: p, regex: regexp.MustCompile(p)} }
	cases := []struct {
		desc string
		rule excludeRule
		name string
		want bool
	}{
		{"exact, rule without slash", exact("quickpizza.GRPC/RatePizza"), "/quickpizza.GRPC/RatePizza", true},
		{"exact, rule with slash", exact("/quickpizza.GRPC/RatePizza"), "/quickpizza.GRPC/RatePizza", true},
		{"exact, rule with slash, name without", exact("/quickpizza.GRPC/RatePizza"), "quickpizza.GRPC/RatePizza", true},
		{"exact, different method", exact("quickpizza.GRPC/RatePizza"), "/quickpizza.GRPC/GetPizza", false},
		{"exact, only one slash trimmed", exact("quickpizza.GRPC/RatePizza"), "//quickpizza.GRPC/RatePizza", false},
		{"exact, empty name", exact("quickpizza.GRPC/RatePizza"), "", false},
		{"regex anchored without slash", re(`^quickpizza\.GRPC/Rate.*$`), "/quickpizza.GRPC/RatePizza", true},
		{"regex anchored with slash", re(`^/quickpizza\.GRPC/Rate.*$`), "/quickpizza.GRPC/RatePizza", true},
		{"regex, non-matching name", re(`^quickpizza\.GRPC/Rate.*$`), "/quickpizza.GRPC/GetPizza", false},
		{"regex, empty name", re(`.*`), "", false},
	}
	for _, tc := range cases {
		if got := tc.rule.matches(tc.name); got != tc.want {
			t.Errorf("%s: matches(%q) with pattern %q = %v, want %v", tc.desc, tc.name, tc.rule.pattern, got, tc.want)
		}
	}
}

func TestExclusionWithoutLeadingSlashDropsTheOKCall(t *testing.T) {
	env := baseEnv()
	env.Exclude = []ExcludeRule{{Pattern: "quickpizza.GRPC/RatePizza"}}
	r, sink := newTestRecorder(t, env)
	runCall(t, r, 1, "/quickpizza.GRPC/RatePizza", map[string]string{}, nil)
	runCall(t, r, 1, "/quickpizza.GRPC/GetPizza", map[string]string{}, nil)
	got := sink.samples(t)
	if len(got) != 1 || got[0].Method != "/quickpizza.GRPC/GetPizza" {
		t.Fatalf("got %+v", got)
	}
}

func TestMessagesAreCutAt64KB(t *testing.T) {
	r, sink := newTestRecorder(t, baseEnv())
	ctx := r.TagRPC(context.Background(), &grpcstats.RPCTagInfo{FullMethodName: "/a.B/C"}, 1)
	big, _ := structpb.NewStruct(map[string]any{"blob": strings.Repeat("é", messageLimit)})
	c := grpcCall{}
	r.HandleRPC(ctx, &grpcstats.OutPayload{Payload: big}, c)
	r.HandleRPC(ctx, &grpcstats.End{Error: status.Error(codes.Internal, strings.Repeat("e", messageLimit+10))}, c)
	s := sink.samples(t)[0]
	if !s.Truncated || len(*s.Request.Message) > messageLimit || len(*s.Response.Error) != messageLimit {
		t.Fatalf("not truncated: %d / %d", len(*s.Request.Message), len(*s.Response.Error))
	}
	if !strings.HasPrefix(*s.Request.Message, `{"blob":"é`) {
		t.Fatalf("prefix %q", (*s.Request.Message)[:20])
	}
}

func TestUntrackedContextAndUnknownPayloadsAreIgnored(t *testing.T) {
	r, sink := newTestRecorder(t, baseEnv())
	r.HandleRPC(context.Background(), &grpcstats.End{}, grpcCall{})
	ctx := r.TagRPC(context.Background(), &grpcstats.RPCTagInfo{FullMethodName: "/a.B/C"}, 1)
	r.HandleRPC(ctx, &grpcstats.OutPayload{Payload: "not a proto"}, grpcCall{})
	r.HandleRPC(ctx, &grpcstats.End{}, grpcCall{})
	got := sink.samples(t)
	if len(got) != 1 || got[0].Request.Message != nil {
		t.Fatalf("got %+v", got)
	}
}

func TestOpenFailureTurnsCaptureOff(t *testing.T) {
	r, _ := newTestRecorder(t, baseEnv())
	r.open = func(string) (io.Writer, error) { return nil, errors.New("nope") }
	runCall(t, r, 1, "/a.B/C", map[string]string{}, nil)
	if !r.full() {
		t.Fatal("broken recorder still accepts calls")
	}
}

func TestOpenCaptureFileNeverCreatesOrFollowsLinks(t *testing.T) {
	dir := t.TempDir()
	if _, err := openCaptureFile(filepath.Join(dir, "missing.jsonl")); err == nil {
		t.Fatal("created a capture file that the caller did not pre-create")
	}
	target := filepath.Join(dir, "target")
	if err := os.WriteFile(target, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link.jsonl")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	if _, err := openCaptureFile(link); err == nil {
		t.Fatal("followed a symlink")
	}
	w, err := openCaptureFile(target)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("x\n")); err != nil {
		t.Fatal(err)
	}
	_ = w.(io.Closer).Close()
	if b, _ := os.ReadFile(target); string(b) != "x\n" {
		t.Fatalf("content %q", b)
	}
}

func TestRowName(t *testing.T) {
	cases := []struct {
		tags map[string]string
		want string
	}{
		{map[string]string{"name": "tagged"}, "tagged"},
		{map[string]string{"service": "a.B", "method": "C"}, "/a.B/C"},
		{map[string]string{"url": "host:443/a.B/C"}, "/a.B/C"},
		{map[string]string{"url": "host"}, "host"},
		{map[string]string{}, "/full/Method"},
	}
	for _, tc := range cases {
		if got := rowName(tc.tags, "/full/Method"); got != tc.want {
			t.Errorf("rowName(%v) = %q, want %q", tc.tags, got, tc.want)
		}
	}
}

func TestMetadataCapsTotalSize(t *testing.T) {
	md := metadata.MD{}
	for i := 0; i < 40; i++ {
		md.Set("k"+strings.Repeat("x", i), strings.Repeat("v", 1024))
	}
	out, cut := redactor{}.metadata(md)
	total := 0
	for k, v := range out {
		total += len(k) + len(v)
	}
	if total > metadataLimit || len(out) == 0 || len(out) == 40 || !cut {
		t.Fatalf("total %d entries %d cut %v", total, len(out), cut)
	}
	if _, cut := (redactor{}).metadata(metadata.Pairs("a", "b")); cut {
		t.Fatal("small metadata reported as cut")
	}
}

func TestMetadataKeepsTheSameEntriesEveryTime(t *testing.T) {
	md := metadata.MD{}
	for i := 0; i < 40; i++ {
		md.Set("k"+strings.Repeat("x", i), strings.Repeat("v", 1024))
	}
	first, _ := redactor{}.metadata(md)
	for i := 0; i < 20; i++ {
		got, _ := redactor{}.metadata(md)
		if len(got) != len(first) {
			t.Fatalf("run %d kept %d entries, first run kept %d", i, len(got), len(first))
		}
		for k := range first {
			if _, ok := got[k]; !ok {
				t.Fatalf("run %d dropped %q", i, k)
			}
		}
	}
	if _, ok := first["k"]; !ok {
		t.Fatalf("the smallest key in sort order must be kept: %v", first)
	}
}

func TestMetadataRedactsCredentials(t *testing.T) {
	md := metadata.MD{}
	secrets := []string{"authorization", "cookie", "set-cookie", "proxy-authorization",
		"x-api-key", "x-auth-token", "client-secret", "x-session-id", "db-password",
		"x-access-key", "access-key", "x-accesskey", "x-authorization", "x-auth", "auth",
		"x-auth-user", "x_auth", "x-amz-credential", "client-credentials", "x-amz-signature",
		"x-request-signature", "authorization-bin", "x-auth-bin", "token-bin", "x-private-key",
		"X-Custom-Token", "x-functions-key", "ocp-apim-subscription-key", "jwt", "x-jwt-assertion",
		"x-service-key", "client_key", "key", "x-tenant-secretish"}
	for _, k := range secrets {
		md.Set(k, "s3cr3t")
	}
	plain := map[string]string{
		"content-type": "application/grpc", "x-request-id": "abc", ":authority": "api.example.com",
		"x-author": "jane", "author": "jane", "x-authority-zone": "eu", "x-keyspace": "orders",
		"user-agent": "k6", "grpc-timeout": "5S", "x-tenant": "acme",
	}
	for k, v := range plain {
		md.Set(k, v)
	}
	out, _ := redactor{}.metadata(md)
	for k, v := range out {
		if strings.Contains(v, "s3cr3t") {
			t.Errorf("%s leaked its value", k)
		}
	}
	for _, k := range secrets {
		if k = strings.ToLower(k); out[k] != redacted {
			t.Errorf("%s = %q, want %q", k, out[k], redacted)
		}
	}
	for k, v := range plain {
		if out[k] != v {
			t.Errorf("non-credential %s = %q, want %q unchanged", k, out[k], v)
		}
	}
}

// A -bin key carries binary data: it is written base64-encoded, not as mangled UTF-8.
func TestBinaryMetadataIsBase64(t *testing.T) {
	out, _ := redactor{}.metadata(metadata.MD{"x-trace-bin": {"\x01\x02\x03", "\xff"}})
	if got := out["x-trace-bin"]; got != "AQID, /w==" {
		t.Fatalf("x-trace-bin = %q, want %q", got, "AQID, /w==")
	}
}

func TestRedactKeysAddsKeysAndFields(t *testing.T) {
	red := newRedactor([]string{"X-Tenant-PIN", "otp-bin", "cardNumber"}, nil, true)
	out, _ := red.metadata(metadata.Pairs("x-tenant-pin", "1234", "otp-bin", "\x01", "x-tenant", "acme"))
	if out["x-tenant-pin"] != redacted || out["otp-bin"] != redacted || out["x-tenant"] != "acme" {
		t.Fatalf("metadata %v", out)
	}
	msg := string(red.message([]byte(`{"cardNumber":"4111","amount":"10"}`)))
	if msg != `{"amount":"10","cardNumber":"[REDACTED]"}` {
		t.Fatalf("message %s", msg)
	}
}

// A redactKeys entry matches every spelling of the field: protojson writes lowerCamelCase, so
// card_number must also catch cardNumber (and card-number, CARD_NUMBER).
func TestRedactKeysMatchProtojsonNames(t *testing.T) {
	red := newRedactor([]string{"card_number", "x.tenant.pin"}, nil, true)
	msg := string(red.message([]byte(`{"cardNumber":"4111","card_number":"4111","amount":"10"}`)))
	if msg != `{"amount":"10","cardNumber":"[REDACTED]","card_number":"[REDACTED]"}` {
		t.Fatalf("message %s", msg)
	}
	if out, _ := red.metadata(metadata.Pairs("x-tenant-pin", "1", "card-number", "2", "cardnumbers", "3")); out["x-tenant-pin"] != redacted || out["card-number"] != redacted || out["cardnumbers"] != "3" {
		t.Fatalf("metadata %v", out)
	}
}

// redactBuiltinKeys: false drops the built-in key list (pageToken, sessionId, key stay visible);
// redactKeys and the value patterns still apply.
func TestRedactBuiltinKeysOff(t *testing.T) {
	env := baseEnv()
	off := false
	env.RedactBuiltinKeys, env.RedactKeys = &off, []string{"password"}
	r, _ := newTestRecorder(t, env)
	red := r.cfg.redact
	msg := string(red.message([]byte(`{"nextPageToken":"p2","sessionId":"s1","key":"k","password":"x","note":"Bearer abcdef-123456"}`)))
	if want := `{"key":"k","nextPageToken":"p2","note":"Bearer [REDACTED]","password":"[REDACTED]","sessionId":"s1"}`; msg != want {
		t.Fatalf("message\n got %s\nwant %s", msg, want)
	}
	if on := resolve(baseEnv(), nil).redact; !on.key("nextPageToken") {
		t.Fatal("the built-in list must apply by default")
	}
}

// allowKeys keeps only the named built-in matches: authorization, cookie and the rest of the list
// stay masked, redactKeys still apply, and the value patterns still run on a kept value.
func TestAllowKeysKeepsOnlyTheNamedFields(t *testing.T) {
	env := baseEnv()
	env.AllowKeys, env.RedactKeys = []string{"next_page_token", "sessionId"}, []string{"password"}
	r, _ := newTestRecorder(t, env)
	red := r.cfg.redact
	msg := string(red.message([]byte(`{"nextPageToken":"p2","sessionId":"Bearer abcdef-123456","accessToken":"t","password":"x"}`)))
	if want := `{"accessToken":"[REDACTED]","nextPageToken":"p2","password":"[REDACTED]","sessionId":"Bearer [REDACTED]"}`; msg != want {
		t.Fatalf("message\n got %s\nwant %s", msg, want)
	}
	md, _ := red.metadata(metadata.Pairs("authorization", "a", "cookie", "c", "x-api-key", "k", "session-id", "s1"))
	if md["authorization"] != redacted || md["cookie"] != redacted || md["x-api-key"] != redacted || md["session-id"] != "s1" {
		t.Fatalf("metadata %v: only session-id may be kept", md)
	}

	bad := baseEnv()
	bad.AllowKeys, bad.RedactKeys = []string{"Card-Number"}, []string{"cardNumber"}
	if err := bad.Validate(); err == nil || !strings.Contains(err.Error(), "allowKeys[0]") {
		t.Fatalf("a key in both allowKeys and redactKeys: err = %v", err)
	}
	empty := baseEnv()
	empty.AllowKeys = []string{" "}
	if err := empty.Validate(); err == nil {
		t.Fatal("an empty allowKeys entry must fail validation")
	}
	// Keys whose value is always a credential cannot be kept, in any spelling normalizeKey folds.
	for _, k := range []string{"authorization", "Proxy-Authorization", "cookie", "set_cookie", "password", "secret", "X-API-Key", "x-api-key-bin",
		"client_secret", "db_password", "passwd", "private-key", "credential", "x-goog-api-key"} {
		core := baseEnv()
		core.AllowKeys = []string{"pageToken", k}
		if err := core.Validate(); err == nil || !strings.Contains(err.Error(), "allowKeys[1]") {
			t.Fatalf("allowKeys %q: err = %v, want a rejection naming allowKeys[1]", k, err)
		}
	}
	// Token-named and other documented keys stay allowable.
	ok := baseEnv()
	ok.AllowKeys = []string{"pageToken", "sessionId", "key", "x-session-token"}
	if err := ok.Validate(); err != nil {
		t.Fatalf("documented allowKeys rejected: %v", err)
	}
}

// "bearer" in prose is not a credential; a token-shaped word after it is.
func TestBearerPatternSkipsProse(t *testing.T) {
	red := redactor{}
	for in, want := range map[string]string{
		"the bearer of bad news":                   "the bearer of bad news",
		"Bearer instruments are transferable":      "Bearer instruments are transferable",
		"auth: Bearer abc.def-123":                 "auth: Bearer [REDACTED]",
		"Bearer AbCdEfGhIjKlMnOpQrStUvWx":          "Bearer [REDACTED]",
		"Authorization: bearer 0123456789abcdef==": "Authorization: bearer [REDACTED]",
		"invalid bearer credentials.":              "invalid bearer credentials.",
		"missing bearer authorization...":          "missing bearer authorization...",
		"rejected Bearer abc.def-123.":             "rejected Bearer [REDACTED].",
		"rejected Basic dXNlcjpwYXNz.":             "rejected Basic [REDACTED].",
	} {
		if got := red.text(in); got != want {
			t.Errorf("text(%q) = %q, want %q", in, got, want)
		}
	}
}

// Credential-shaped values are masked wherever they appear: metadata under an innocent key,
// message bodies (by field name and by value), and status error text.
func TestValuePatternsAreRedactedEverywhere(t *testing.T) {
	const jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.c2lnbmF0dXJl"
	env := baseEnv()
	r, sink := newTestRecorder(t, env)
	ctx := r.TagRPC(context.Background(), &grpcstats.RPCTagInfo{FullMethodName: "/auth.Login/Login"}, 1)
	c := grpcCall{}
	req, _ := structpb.NewStruct(map[string]any{
		"user": "jane", "password": "hunter2", "note": "use Bearer abc.def-123 please",
		"nested": map[string]any{"accessToken": "t0k", "list": []any{jwt, 3}},
	})
	resp, _ := structpb.NewStruct(map[string]any{"idToken": jwt, "greeting": "hi <jane> & co"})
	r.HandleRPC(ctx, &grpcstats.OutHeader{Header: metadata.Pairs("x-forwarded", "Basic dXNlcjpwYXNz", "x-ctx", jwt)}, c)
	r.HandleRPC(ctx, &grpcstats.OutPayload{Payload: req}, c)
	r.HandleRPC(ctx, &grpcstats.InPayload{Payload: resp}, c)
	r.HandleRPC(ctx, &grpcstats.End{}, c)
	ctx = r.TagRPC(context.Background(), &grpcstats.RPCTagInfo{FullMethodName: "/auth.Login/Login"}, 1)
	r.HandleRPC(ctx, &grpcstats.End{Error: status.Error(codes.Unauthenticated, "token "+jwt+" rejected for Bearer xyz-7890")}, c)

	out := sink.String()
	for _, leak := range []string{"hunter2", "t0k", "abc.def-123", "dXNlcjpwYXNz", jwt, "xyz"} {
		if strings.Contains(out, leak) {
			t.Errorf("capture file leaked %q:\n%s", leak, out)
		}
	}
	got := sink.samples(t)
	if len(got) != 2 {
		t.Fatalf("want 2 samples, got %d", len(got))
	}
	ok, failed := got[0], got[1]
	if ok.Request.Metadata["x-forwarded"] != "Basic "+redacted || ok.Request.Metadata["x-ctx"] != redacted {
		t.Errorf("metadata %v", ok.Request.Metadata)
	}
	if want := `{"nested":{"accessToken":"[REDACTED]","list":["[REDACTED]",3]},"note":"use Bearer [REDACTED] please","password":"[REDACTED]","user":"jane"}`; *ok.Request.Message != want {
		t.Errorf("request message\n got %s\nwant %s", *ok.Request.Message, want)
	}
	if want := `{"greeting":"hi <jane> & co","idToken":"[REDACTED]"}`; *ok.Response.Message != want {
		t.Errorf("response message\n got %s\nwant %s", *ok.Response.Message, want)
	}
	if want := "token [REDACTED] rejected for Bearer [REDACTED]"; *failed.Response.Error != want {
		t.Errorf("error text %q, want %q", *failed.Response.Error, want)
	}
}

// captureMessages: false keeps metadata, status and error text, and no message body.
func TestCaptureMessagesOff(t *testing.T) {
	env := baseEnv()
	off := false
	env.CaptureMessages = &off
	r, sink := newTestRecorder(t, env)
	runCall(t, r, 1, "/a.B/C", map[string]string{}, nil)
	runCall(t, r, 1, "/a.B/C", map[string]string{}, status.Error(codes.Internal, "boom"))
	got := sink.samples(t)
	if len(got) != 2 {
		t.Fatalf("want 2 samples, got %d", len(got))
	}
	for _, s := range got {
		if s.Request.Message != nil || s.Response.Message != nil {
			t.Fatalf("message body captured with captureMessages off: %+v", s)
		}
		if s.Request.Metadata["tenant"] != "acme" {
			t.Fatalf("metadata dropped: %+v", s.Request)
		}
	}
	if got[1].Response.Error == nil || *got[1].Response.Error != "boom" {
		t.Fatalf("error text dropped: %+v", got[1].Response)
	}
}

// A metadata map cut at the cap marks the sample truncated.
func TestMetadataCapMarksTruncated(t *testing.T) {
	r, sink := newTestRecorder(t, baseEnv())
	ctx := r.TagRPC(context.Background(), &grpcstats.RPCTagInfo{FullMethodName: "/a.B/C"}, 1)
	md := metadata.MD{}
	for i := 0; i < 40; i++ {
		md.Set("k"+strings.Repeat("x", i), strings.Repeat("v", 1024))
	}
	c := grpcCall{}
	r.HandleRPC(ctx, &grpcstats.OutHeader{Header: md}, c)
	r.HandleRPC(ctx, &grpcstats.End{}, c)
	if s := sink.samples(t)[0]; !s.Truncated {
		t.Fatal("metadata cut at the cap but the sample is not marked truncated")
	}
}
