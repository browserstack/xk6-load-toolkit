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
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	grpcstats "google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

// Plain `go test ./...` runs against stock k6 (the recorder is tested directly; hook.go needs
// the patched k6 and the k6patched tag, which only build.sh sets).

func baseEnv() *Config {
	return &Config{File: "/tmp/unused", TotalVUs: 1, MaxSuccess: 20, MaxErrors: 30}
}

type memSink struct{ bytes.Buffer }

func newTestRecorder(t *testing.T, env *Config) (*recorder, *memSink) {
	t.Helper()
	if err := env.Validate(); err != nil {
		t.Fatalf("invalid test config: %v", err)
	}
	r := newRecorder(resolve(env))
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

func TestSelectCapturingVUIDsIsTheReferenceShuffle(t *testing.T) {
	// Expected sets computed by a JavaScript implementation of the same seeded shuffle.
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
		got := make([]uint64, 0, defaultMaxCapturingVUs)
		for id := range selectCapturingVUIDs(tc.n, tc.seed, defaultMaxCapturingVUs) {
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
		File: "/x", TotalVUs: 40, VUSeed: -1, MaxSuccess: 10, MaxErrors: 15,
		Exclude: []ExcludeRule{{Pattern: "/a.B/C"}, {Pattern: "(", Regex: true}, {Pattern: "^/pay\\.", Regex: true}},
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	cfg := resolve(c)
	if cfg.totalVUs != 40 || cfg.seed != 4294967295 || cfg.maxUniqueSuccess != 10 || cfg.maxUniqueError != 15 {
		t.Fatalf("unexpected cfg %+v", cfg)
	}
	if cfg.maxCapturingVUs != defaultMaxCapturingVUs || cfg.maxErrorsPerScenario != defaultMaxErrorsPerScenario {
		t.Fatalf("defaults %+v", cfg)
	}
	// The regex that does not compile is skipped, not an error.
	if len(cfg.exclude) != 2 || cfg.exclude[0].pattern != "/a.B/C" || cfg.exclude[1].regex == nil {
		t.Fatalf("exclude %+v", cfg.exclude)
	}
	if resolve(&Config{File: "/x"}).totalVUs != 1 {
		t.Fatal("totalVUs must default to 1")
	}

	for name, bad := range map[string]*Config{
		"no file":       {},
		"negative cap":  {File: "/x", MaxErrors: -1},
		"empty pattern": {File: "/x", Exclude: []ExcludeRule{{}}},
	} {
		if bad.Validate() == nil {
			t.Errorf("%s: want a validation error", name)
		}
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
	env.MaxSuccess, env.MaxErrors = 2, 3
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

func TestPerScenarioErrorCap(t *testing.T) {
	env := baseEnv()
	env.MaxSuccess, env.MaxErrors = 100, 150
	r, sink := newTestRecorder(t, env)
	for i := 0; i < 20; i++ {
		runCall(t, r, 1, "/a.B/M"+strings.Repeat("x", i), map[string]string{"scenario": "s1"}, status.Error(codes.Internal, "x"))
	}
	runCall(t, r, 1, "/a.B/M", map[string]string{"scenario": "s2"}, status.Error(codes.Internal, "x"))
	counts := map[string]int{}
	for _, s := range sink.samples(t) {
		counts[s.Scenario]++
	}
	if counts["s1"] != defaultMaxErrorsPerScenario || counts["s2"] != 1 {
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
		t.Fatal("created a capture file that the entrypoint did not pre-create")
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

func TestFlattenMDCapsTotalSize(t *testing.T) {
	md := metadata.MD{}
	for i := 0; i < 40; i++ {
		md.Set("k"+strings.Repeat("x", i), strings.Repeat("v", 1024))
	}
	out := flattenMD(md)
	total := 0
	for k, v := range out {
		total += len(k) + len(v)
	}
	if total > metadataLimit || len(out) == 0 || len(out) == 40 {
		t.Fatalf("total %d entries %d", total, len(out))
	}
}

func TestFlattenMDKeepsTheSameEntriesEveryTime(t *testing.T) {
	md := metadata.MD{}
	for i := 0; i < 40; i++ {
		md.Set("k"+strings.Repeat("x", i), strings.Repeat("v", 1024))
	}
	first := flattenMD(md)
	for i := 0; i < 20; i++ {
		got := flattenMD(md)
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

func TestFlattenMDRedactsCredentials(t *testing.T) {
	md := metadata.MD{}
	secrets := []string{"authorization", "cookie", "set-cookie", "proxy-authorization",
		"x-api-key", "x-auth-token", "client-secret", "x-session-id", "db-password",
		"x-access-key", "access-key", "x-accesskey", "x-authorization", "x-auth", "auth",
		"x-auth-user", "x_auth", "x-amz-credential", "client-credentials", "x-amz-signature",
		"x-request-signature", "authorization-bin", "x-auth-bin", "token-bin", "x-private-key",
		"X-Custom-Token"}
	for _, k := range secrets {
		md.Set(k, "s3cr3t")
	}
	plain := map[string]string{
		"content-type": "application/grpc", "x-request-id": "abc", ":authority": "api.example.com",
		"x-author": "jane", "author": "jane", "x-authority-zone": "eu", "x-trace-bin": "AQID",
		"user-agent": "k6", "grpc-timeout": "5S", "x-tenant": "acme",
	}
	for k, v := range plain {
		md.Set(k, v)
	}
	out := flattenMD(md)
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

func TestOpenCaptureFileRefusesNonRegularFiles(t *testing.T) {
	if _, err := openCaptureFile(t.TempDir()); err == nil {
		t.Fatal("opened a directory as the capture file")
	}
	fifo := filepath.Join(t.TempDir(), "fifo.jsonl")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Skipf("mkfifo: %v", err)
	}
	if _, err := openCaptureFile(fifo); err == nil {
		t.Fatal("opened a FIFO as the capture file")
	}
}
