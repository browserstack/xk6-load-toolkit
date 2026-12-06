package grpccapture

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	protov1 "github.com/golang/protobuf/proto" //nolint:staticcheck // k6 still hands v1 messages to stats handlers
	"google.golang.org/grpc/metadata"
	grpcstats "google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const (
	// messageLimit is the per-message cap (bytes).
	messageLimit = 64 * 1024
	// metadataLimit caps the serialized size of one metadata / header / trailer map.
	metadataLimit = 16 * 1024
	// reflectionPrefix marks k6's own server-reflection RPC, which is never a script call.
	reflectionPrefix = "/grpc.reflection."
)

// sample is one captured call, one JSON line in the capture file.
type sample struct {
	TS        int64          `json:"ts"`
	Scenario  string         `json:"scenario"`
	Name      string         `json:"name"`
	Method    string         `json:"method"`
	Code      int            `json:"code"`
	Request   sampleRequest  `json:"request"`
	Response  sampleResponse `json:"response"`
	Truncated bool           `json:"truncated"`
}

type sampleRequest struct {
	Metadata map[string]string `json:"metadata"`
	Message  *string           `json:"message"`
}

type sampleResponse struct {
	Headers  map[string]string `json:"headers"`
	Trailers map[string]string `json:"trailers"`
	Message  *string           `json:"message"`
	Error    *string           `json:"error"`
}

// call accumulates one RPC's stats between TagRPC and End.
type call struct {
	mu          sync.Mutex
	fullMethod  string
	begin       time.Time
	reqMD       metadata.MD
	reqPayload  any
	respMD      metadata.MD
	respPayload any
	trailer     metadata.MD
}

type callKey struct{}

// recorder is the grpccapture.Handler the extension registers.
type recorder struct {
	cfg       config
	capturing map[uint64]struct{}
	open      func(path string) (io.Writer, error)
	now       func() time.Time

	mu          sync.Mutex
	out         io.Writer
	broken      bool
	seenSuccess map[string]struct{}
	errorsBySc  map[string]map[string]struct{}
	errorCount  int
}

func newRecorder(cfg config) *recorder {
	return &recorder{
		cfg:         cfg,
		capturing:   selectCapturingVUIDs(cfg.totalVUs, cfg.seed, cfg.maxCapturingVUs),
		open:        openCaptureFile,
		now:         time.Now,
		seenSuccess: map[string]struct{}{},
		errorsBySc:  map[string]map[string]struct{}{},
	}
}

// openCaptureFile opens the pre-created capture file for appending. It never creates the file,
// never follows a symlink, and refuses anything but a regular file (a FIFO or device would
// block or swallow writes): the caller creates the file, and only that file is trusted.
// O_NONBLOCK keeps the open itself from blocking on a FIFO before the mode check runs.
func openCaptureFile(path string) (io.Writer, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0) //nolint:gosec // path supplied by the caller
	if err != nil {
		return nil, err
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		_ = f.Close()
		return nil, fmt.Errorf("grpccapture: %s is not a regular file", path)
	}
	return f, nil
}

// full reports whether both caps are reached; a full recorder ignores every later call.
func (r *recorder) full() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.broken || (len(r.seenSuccess) >= r.cfg.maxUniqueSuccess && r.errorCount >= r.cfg.maxUniqueError)
}

// TagRPC implements the k6 grpccapture.Handler seam.
func (r *recorder) TagRPC(ctx context.Context, info *grpcstats.RPCTagInfo, vuID uint64) context.Context {
	if _, ok := r.capturing[vuID]; !ok || info == nil {
		return ctx
	}
	if strings.HasPrefix(info.FullMethodName, reflectionPrefix) || r.full() {
		return ctx
	}
	return context.WithValue(ctx, callKey{}, &call{fullMethod: info.FullMethodName, begin: r.now()})
}

// HandleRPC implements the k6 grpccapture.Handler seam.
func (r *recorder) HandleRPC(ctx context.Context, stat grpcstats.RPCStats, c grpcCall) {
	rec, ok := ctx.Value(callKey{}).(*call)
	if !ok || rec == nil {
		return
	}
	rec.mu.Lock()
	switch s := stat.(type) {
	case *grpcstats.OutHeader:
		rec.reqMD = s.Header.Copy()
		if s.FullMethod != "" {
			rec.fullMethod = s.FullMethod
		}
	case *grpcstats.OutPayload:
		// Keep the message, not its JSON: protojson runs in finish, only for a call that wins a
		// slot, so duplicates and calls past the caps cost no conversion on the load generator.
		if rec.reqPayload == nil {
			rec.reqPayload = s.Payload
		}
	case *grpcstats.InHeader:
		rec.respMD = s.Header.Copy()
	case *grpcstats.InPayload:
		if rec.respPayload == nil {
			rec.respPayload = s.Payload
		}
	case *grpcstats.InTrailer:
		rec.trailer = s.Trailer.Copy()
	case *grpcstats.End:
		if !s.BeginTime.IsZero() {
			rec.begin = s.BeginTime
		}
		rec.mu.Unlock()
		tags := map[string]string{}
		if c.tags != nil {
			tags = c.tags()
		}
		r.finish(rec, s.Error, tags)
		return
	}
	rec.mu.Unlock()
}

// grpcCall is the slice of k6's grpccapture.Call the recorder reads, so the logic is testable
// without the patched k6.
type grpcCall struct {
	tags func() map[string]string
}

// marshal renders a request / response message as protojson, cut at messageLimit. The bool
// reports a cut.
func marshal(payload any) (*string, bool) {
	msg, ok := payload.(proto.Message)
	if !ok {
		v1, ok1 := payload.(protov1.Message)
		if !ok1 {
			return nil, false
		}
		msg = protov1.MessageV2(v1)
	}
	b, err := protojson.Marshal(msg)
	if err != nil {
		return nil, false
	}
	text, cut := truncateUTF8(string(b), messageLimit)
	return &text, cut
}

// finish decides whether the ended call is kept and appends it.
func (r *recorder) finish(rec *call, callErr error, tags map[string]string) {
	st := status.Convert(callErr)
	code := int(st.Code())
	scenario := tags["scenario"]
	if scenario == "" {
		scenario = "default"
	}
	name := rowName(tags, rec.fullMethod)
	if code == 0 && r.excluded(name, rec.fullMethod) {
		return
	}
	key := scenario + "|" + name + "|" + strconv.Itoa(code)
	if !r.reserve(code, scenario, key) {
		return
	}

	rec.mu.Lock()
	reqMsg, reqCut := marshal(rec.reqPayload)
	s := sample{
		TS:        rec.begin.UnixMilli(),
		Scenario:  scenario,
		Name:      name,
		Method:    rec.fullMethod,
		Code:      code,
		Request:   sampleRequest{Metadata: flattenMD(rec.reqMD), Message: reqMsg},
		Response:  sampleResponse{Headers: flattenMD(rec.respMD), Trailers: flattenMD(rec.trailer)},
		Truncated: reqCut,
	}
	if code == 0 {
		respMsg, respCut := marshal(rec.respPayload)
		s.Response.Message = respMsg
		s.Truncated = s.Truncated || respCut
	} else {
		text, cut := truncateUTF8(st.Message(), messageLimit)
		s.Response.Error = &text
		s.Truncated = s.Truncated || cut
	}
	rec.mu.Unlock()
	r.write(s)
}

// excluded reports whether an OK call is named by a GRPC exclusion rule.
func (r *recorder) excluded(name, fullMethod string) bool {
	for _, rule := range r.cfg.exclude {
		if rule.matches(name) || rule.matches(fullMethod) {
			return true
		}
	}
	return false
}

// reserve claims a slot for the call under the caps; false when it is a duplicate or a cap is
// reached. OK (0) is the only success, as for every gRPC read.
func (r *recorder) reserve(code int, scenario, key string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.broken {
		return false
	}
	if code == 0 {
		if _, seen := r.seenSuccess[key]; seen || len(r.seenSuccess) >= r.cfg.maxUniqueSuccess {
			return false
		}
		r.seenSuccess[key] = struct{}{}
		return true
	}
	set := r.errorsBySc[scenario]
	if set == nil {
		set = map[string]struct{}{}
		r.errorsBySc[scenario] = set
	}
	if _, seen := set[key]; seen || len(set) >= r.cfg.maxErrorsPerScenario || r.errorCount >= r.cfg.maxUniqueError {
		return false
	}
	set[key] = struct{}{}
	r.errorCount++
	return true
}

// write appends one JSON line. A failure to open or write turns capture off for the run.
func (r *recorder) write(s sample) {
	line, err := json.Marshal(s)
	if err != nil {
		return
	}
	line = append(line, '\n')
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.broken {
		return
	}
	if r.out == nil {
		out, openErr := r.open(r.cfg.path)
		if openErr != nil {
			r.broken = true
			// No path, no data: the reason only (stderr may be shown to users).
			fmt.Fprintf(os.Stderr, "[grpc-capture] capture file unavailable; gRPC capture off for this run\n")
			return
		}
		r.out = out
	}
	if _, err := r.out.Write(line); err != nil {
		r.broken = true
		fmt.Fprintf(os.Stderr, "[grpc-capture] capture write failed; gRPC capture off for this run\n")
	}
}

// rowName is the call's row label, as the sink names the gRPC call row: the `name` tag, else /package.Service/Method.
func rowName(tags map[string]string, fullMethod string) string {
	if name := tags["name"]; name != "" {
		return name
	}
	if service, method := tags["service"], tags["method"]; service != "" && method != "" {
		return "/" + service + "/" + method
	}
	if url := tags["url"]; url != "" {
		if i := strings.Index(url, "/"); i >= 0 {
			return url[i:]
		}
		return url
	}
	return fullMethod
}

// redacted replaces the value of a credential-bearing metadata key in the capture file.
const redacted = "[REDACTED]"

// sensitiveParts and sensitiveSegments name metadata keys whose values are credentials. A key
// matches when it contains a part anywhere, or has a segment (split on '-', '_' and '.') equal
// to a segment entry. "auth" is a segment, not a part, so x-auth and x-auth-token match while
// :authority and author do not. gRPC metadata keys are lowercase; a binary key's "-bin" suffix
// is ignored, so authorization-bin matches like authorization.
var (
	sensitiveParts = [...]string{
		"authorization", "cookie", "token", "secret", "password", "passwd", "credential",
		"signature", "api-key", "apikey", "access-key", "accesskey", "private-key", "privatekey",
		"session",
	}
	sensitiveSegments = [...]string{"auth"}
)

func sensitiveKey(k string) bool {
	k = strings.TrimSuffix(strings.ToLower(k), "-bin")
	for _, p := range sensitiveParts {
		if strings.Contains(k, p) {
			return true
		}
	}
	for _, seg := range strings.FieldsFunc(k, func(r rune) bool { return r == '-' || r == '_' || r == '.' }) {
		for _, s := range sensitiveSegments {
			if seg == s {
				return true
			}
		}
	}
	return false
}

// flattenMD renders metadata as name -> comma-joined values, capped at metadataLimit in total.
// Keys are walked in sorted order so the same metadata always keeps the same entries at the cap.
func flattenMD(md metadata.MD) map[string]string {
	out := make(map[string]string, len(md))
	keys := make([]string, 0, len(md))
	for k := range md {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	size := 0
	for _, k := range keys {
		v := strings.Join(md[k], ", ")
		if sensitiveKey(k) {
			v = redacted
		}
		size += len(k) + len(v)
		if size > metadataLimit {
			break
		}
		out[k] = v
	}
	return out
}

// truncateUTF8 cuts s to at most limit bytes without splitting a rune.
func truncateUTF8(s string, limit int) (string, bool) {
	if len(s) <= limit {
		return s, false
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut], true
}
