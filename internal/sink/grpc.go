package sink

import (
	"sort"
	"strconv"
	"strings"
	"time"

	"go.k6.io/k6/v2/metrics"
)

const (
	// defaultGRPCReflectionName names a call with no name, service/method or url
	// tag: k6's server-reflection call. A real method path starts with "/".
	// Configurable as correlation.grpcReflectionName.
	defaultGRPCReflectionName = "__grpc_reflection_connect__"
	// grpcUnnamedName names every call when the run disables all the system tags
	// a call name comes from (name, url, and method or service): no call can then
	// be told apart from the reflection call, so none is named or dropped as one.
	grpcUnnamedName         = "__grpc_unnamed__"
	defaultGRPCStreamBucket = 10 * time.Second
	// defaultGRPCMissingStatus is the status of a call recorded without a status
	// tag. It is not a gRPC status name, so it never reads as UNKNOWN (2).
	// Configurable as correlation.grpcMissingStatus.
	defaultGRPCMissingStatus = "NO_STATUS"
	grpcStatusOK             = "0"
	grpcStatusCancelled      = "1"
	protocolGRPC             = "grpc"
	protocolGRPCStream       = "grpc_stream"
)

// grpcStatusNames maps gRPC status codes 0 to 16 to their enum names.
var grpcStatusNames = [...]string{
	"OK", "CANCELLED", "UNKNOWN", "INVALID_ARGUMENT", "DEADLINE_EXCEEDED",
	"NOT_FOUND", "ALREADY_EXISTS", "PERMISSION_DENIED", "RESOURCE_EXHAUSTED",
	"FAILED_PRECONDITION", "ABORTED", "OUT_OF_RANGE", "UNIMPLEMENTED",
	"INTERNAL", "UNAVAILABLE", "DATA_LOSS", "UNAUTHENTICATED",
}

// grpcCounter is the stream counter a stream metric adds to.
type grpcCounter int

const (
	counterStreamsOpened grpcCounter = iota
	counterMsgsSent
	counterMsgsReceived
)

// grpcEngine is the gRPC part of the row engine; nil when no gRPC row is configured.
type grpcEngine struct {
	callMetric     string
	streamMetrics  map[string]grpcCounter
	reflectionName string
	missingStatus  string
	// unnamed is set when the run's system tags leave every call without a name
	// (see grpcUnnamedName).
	unnamed bool
	bucket  time.Duration
	// keyTags / keyMeta are the tag and metadata keys the columns read; stream
	// samples that differ on any of them are summed into separate rows.
	keyTags []string
	keyMeta []string
}

func newGRPCEngine(c *CorrelationConfig, cols columns) *grpcEngine {
	if !c.grpcEnabled() {
		return nil
	}
	g := &grpcEngine{
		callMetric:     c.GRPCCallMetric,
		streamMetrics:  map[string]grpcCounter{},
		reflectionName: nonEmpty(c.GRPCReflectionName, defaultGRPCReflectionName),
		missingStatus:  nonEmpty(c.GRPCMissingStatus, defaultGRPCMissingStatus),
		bucket:         c.GRPCStreamBucket.or(defaultGRPCStreamBucket),
	}
	if s := c.GRPCStreamMetrics; s != nil {
		for name, counter := range map[string]grpcCounter{
			s.StreamsOpened: counterStreamsOpened, s.MsgsSent: counterMsgsSent, s.MsgsReceived: counterMsgsReceived,
		} {
			if name != "" {
				g.streamMetrics[name] = counter
			}
		}
	}
	tags, meta := map[string]struct{}{}, map[string]struct{}{}
	for i := range cols {
		for _, s := range cols[i].allSources() {
			switch {
			case s.isTag:
				tags[s.tag] = struct{}{}
			case s.isMeta:
				meta[s.meta] = struct{}{}
			case s.builtin != nil:
				for _, t := range s.builtin.tags {
					tags[t] = struct{}{}
				}
			}
		}
	}
	g.keyTags, g.keyMeta = sortedSet(tags), sortedSet(meta)
	return g
}

func sortedSet(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// isRowMetric reports whether the metric forms gRPC rows. Names match exactly:
// a script's own metrics may start with "grpc_" too.
func (g *grpcEngine) isRowMetric(name string) bool {
	if g == nil || name == "" {
		return false
	}
	if name == g.callMetric {
		return true
	}
	_, ok := g.streamMetrics[name]
	return ok
}

// isCall reports whether the metric is the call metric.
func (g *grpcEngine) isCall(name string) bool {
	return g != nil && name != "" && name == g.callMetric
}

// setSystemTags records whether the run's enabled system tags can name a call.
// nil means k6's defaults, which do.
func (g *grpcEngine) setSystemTags(st *metrics.SystemTagSet) {
	if g == nil || st == nil {
		return
	}
	g.unnamed = !st.Has(metrics.TagName) && !st.Has(metrics.TagURL) &&
		!(st.Has(metrics.TagService) && st.Has(metrics.TagMethod))
}

// rowName is the name tag, else /<service>/<method>, else the path part of the
// url tag (k6 writes host:port/package.Service/Method), else the reflection name
// (grpcUnnamedName when the system tags name no call).
func (g *grpcEngine) rowName(tags map[string]string) string {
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
	if g.unnamed {
		return grpcUnnamedName
	}
	return g.reflectionName
}

// statusCode is the status tag, or the missing-status value when it is absent.
func (g *grpcEngine) statusCode(tags map[string]string) string {
	return nonEmpty(tags["status"], g.missingStatus)
}

// grpcStatusMessage is the enum name of a status code, or the code itself when
// it is not one of 0 to 16.
func grpcStatusMessage(code string) string {
	n, err := strconv.Atoi(code)
	if err != nil || n < 0 || n >= len(grpcStatusNames) || strconv.Itoa(n) != code {
		return code
	}
	return grpcStatusNames[n]
}

// dropsCall reports a call sample that forms no row, marks no data and labels
// no check: the reflection call ending CANCELLED. k6 cancels the reflection
// stream when connect() returns, so that CANCELLED is not a call; native k6
// reports a successful lookup with no call sample at all. Every other
// reflection status is kept, and a named call ending CANCELLED stays an error.
// When the system tags name no call, nothing is dropped: a real call's CANCELLED
// cannot be told apart from the reflection call's.
func (g *grpcEngine) dropsCall(metricName string, tags map[string]string) bool {
	return g.isCall(metricName) && !g.unnamed && tags["status"] == grpcStatusCancelled &&
		g.rowName(tags) == g.reflectionName
}

// streamKey groups stream samples by time bucket, row name and every tag and
// metadata value a column reads, so a summed row never mixes two renderings.
func (g *grpcEngine) streamKey(tags, meta map[string]string, at time.Time) string {
	var b strings.Builder
	b.WriteString(strconv.FormatInt(at.Truncate(g.bucket).UnixNano(), 10))
	for _, part := range []string{g.rowName(tags), tags["url"], tags["scenario"], tags["group"]} {
		b.WriteByte('|')
		b.WriteString(sanitizeKeyPart(part))
	}
	for _, k := range g.keyTags {
		b.WriteString("|t:")
		b.WriteString(sanitizeKeyPart(tags[k]))
	}
	for _, k := range g.keyMeta {
		b.WriteString("|m:")
		b.WriteString(sanitizeKeyPart(meta[k]))
	}
	return b.String()
}

// addGRPC buffers a gRPC sample: one rendered row per call sample, and stream
// counters summed into one row per key until the next drain.
func (b *metricBuffer) addGRPC(sample metrics.Sample, metricName string) {
	e := b.engine
	g := e.grpc
	tags := extractTags(sample)
	if g.dropsCall(metricName, tags) {
		return
	}
	meta := extractMeta(sample)

	b.mu.Lock()
	defer b.mu.Unlock()

	if g.isCall(metricName) {
		if len(b.grpcRows) >= b.maxEntries {
			b.dropped++
			return
		}
		elapsed := roundedInt64(sample.Value)
		ts := sample.Time.UnixMilli()
		if e.sendTimeRestamp {
			// k6 emits the sample when the call ends; stamp the send instant.
			ts -= elapsed
		}
		v := rowView{
			tags: tags, meta: meta, corr: e.corr, timestamp: ts, duration: elapsed,
			proto: protocolGRPC, grpcName: g.rowName(tags), grpcCode: g.statusCode(tags),
		}
		b.grpcRows = append(b.grpcRows, e.columns.appendRow(nil, &v))
		return
	}

	key := g.streamKey(tags, meta, sample.Time)
	acc, exists := b.grpcSums[key]
	if !exists {
		if len(b.grpcSums) >= b.maxEntries {
			b.dropped++
			return
		}
		acc = &rowView{
			tags: tags, meta: meta, corr: e.corr, timestamp: sample.Time.UnixMilli(),
			proto: protocolGRPCStream, grpcName: g.rowName(tags),
		}
		b.grpcSums[key] = acc
	}
	value := roundedInt64(sample.Value)
	switch g.streamMetrics[metricName] {
	case counterStreamsOpened:
		acc.streamsOpened += value
	case counterMsgsSent:
		acc.msgsSent += value
	case counterMsgsReceived:
		acc.msgsReceived += value
	}
}

// drainGRPCLocked returns the call rows plus one row per stream key, and resets
// both. Caller holds b.mu.
func (b *metricBuffer) drainGRPCLocked() []row {
	rows := b.grpcRows
	b.grpcRows = nil
	if len(b.grpcSums) == 0 {
		return rows
	}
	for _, acc := range b.grpcSums {
		rows = append(rows, b.engine.columns.appendRow(nil, acc))
	}
	b.grpcSums = make(map[string]*rowView)
	return rows
}
