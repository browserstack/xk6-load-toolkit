package grpccapture

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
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

	// done is set once the recorder will keep no further call (both caps reached, or the file
	// broke), so TagRPC skips every later call on one atomic load: no allocation, no lock.
	done atomic.Bool
	// successFull and errorsFull are set once that kind's cap is reached, and seen holds every
	// key already kept. finish checks them before reserve, so a call that cannot win a slot
	// (its kind is full, or its key is a duplicate, the steady state of a healthy run whose few
	// distinct names never fill maxSuccess) ends on atomic loads, without the recorder mutex.
	successFull atomic.Bool
	errorsFull  atomic.Bool
	seen        sync.Map // sampleKey -> struct{}

	mu          sync.Mutex
	out         io.Writer
	broken      bool
	seenSuccess map[sampleKey]struct{}
	errorsBySc  map[string]map[sampleKey]struct{}
	errorCount  int
}

// sampleKey is the dedupe key: one sample per (scenario, call name, status code). A struct, not a
// joined string, so a scenario or name containing the separator cannot collide with another.
type sampleKey struct {
	scenario, name string
	code           int
}

func newRecorder(cfg config) *recorder {
	r := &recorder{
		cfg:         cfg,
		capturing:   selectCapturingVUIDs(cfg.totalVUs, cfg.seed, cfg.maxCapturingVUs),
		open:        openCaptureFile,
		now:         time.Now,
		seenSuccess: map[sampleKey]struct{}{},
		errorsBySc:  map[string]map[sampleKey]struct{}{},
	}
	r.updateDone() // maxSuccess and maxErrors both 0: nothing is ever kept
	return r
}

// full reports whether the recorder keeps no further call; a full recorder ignores every later
// call. It is one atomic load.
func (r *recorder) full() bool { return r.done.Load() }

// updateDone sets the per-kind full flags, and done once both caps are reached or the file
// broke; caller holds mu.
func (r *recorder) updateDone() {
	successFull := r.broken || len(r.seenSuccess) >= r.cfg.maxUniqueSuccess
	errorsFull := r.broken || r.errorCount >= r.cfg.maxUniqueError
	if successFull {
		r.successFull.Store(true)
	}
	if errorsFull {
		r.errorsFull.Store(true)
	}
	if successFull && errorsFull {
		r.done.Store(true)
	}
}

// cannotKeep reports, without the mutex, that a call with this key would not win a slot: its
// kind's cap is reached or the key is already kept. A false answer is only a hint; reserve
// decides under the mutex.
func (r *recorder) cannotKeep(key sampleKey) bool {
	if key.code == 0 {
		if r.successFull.Load() {
			return true
		}
	} else if r.errorsFull.Load() {
		return true
	}
	_, dup := r.seen.Load(key)
	return dup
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

// marshal renders a request / response message as protojson, redacted, then cut at
// messageLimit. The bool reports a cut.
func marshal(payload any, red redactor) (*string, bool) {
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
	text, cut := truncateUTF8(string(red.message(b)), messageLimit)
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
	key := sampleKey{scenario: scenario, name: name, code: code}
	if r.cannotKeep(key) || !r.reserve(key) {
		return
	}

	red := r.cfg.redact
	rec.mu.Lock()
	reqMD, reqMDCut := red.metadata(rec.reqMD)
	headers, headersCut := red.metadata(rec.respMD)
	trailers, trailersCut := red.metadata(rec.trailer)
	s := sample{
		TS:        rec.begin.UnixMilli(),
		Scenario:  scenario,
		Name:      name,
		Method:    rec.fullMethod,
		Code:      code,
		Request:   sampleRequest{Metadata: reqMD},
		Response:  sampleResponse{Headers: headers, Trailers: trailers},
		Truncated: reqMDCut || headersCut || trailersCut,
	}
	if r.cfg.captureMessages {
		reqMsg, reqCut := marshal(rec.reqPayload, red)
		s.Request.Message = reqMsg
		s.Truncated = s.Truncated || reqCut
	}
	if code == 0 {
		if r.cfg.captureMessages {
			respMsg, respCut := marshal(rec.respPayload, red)
			s.Response.Message = respMsg
			s.Truncated = s.Truncated || respCut
		}
	} else {
		text, cut := truncateUTF8(red.text(st.Message()), messageLimit)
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
func (r *recorder) reserve(key sampleKey) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	defer r.updateDone()
	if r.broken {
		return false
	}
	scenario := key.scenario
	if key.code == 0 {
		if _, seen := r.seenSuccess[key]; seen || len(r.seenSuccess) >= r.cfg.maxUniqueSuccess {
			return false
		}
		r.seenSuccess[key] = struct{}{}
		r.seen.Store(key, struct{}{})
		return true
	}
	set := r.errorsBySc[scenario]
	if set == nil {
		set = map[sampleKey]struct{}{}
		r.errorsBySc[scenario] = set
	}
	if _, seen := set[key]; seen || len(set) >= r.cfg.maxErrorsPerScenario || r.errorCount >= r.cfg.maxUniqueError {
		return false
	}
	set[key] = struct{}{}
	r.seen.Store(key, struct{}{})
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
			r.done.Store(true)
			// No path, no data: the reason only (stderr may be shown to users).
			fmt.Fprintf(os.Stderr, "[grpc-capture] capture file unavailable; gRPC capture off for this run\n")
			return
		}
		r.out = out
	}
	if _, err := r.out.Write(line); err != nil {
		r.broken = true
		r.done.Store(true)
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
