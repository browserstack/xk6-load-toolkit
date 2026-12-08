package throughput

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.k6.io/k6/v2/js/common"
	"go.k6.io/k6/v2/js/modules"
)

// ModuleName is the JS import path of the request-rate limiter.
const ModuleName = "k6/x/load-toolkit/throughput"

// limiter is what the JS module needs from the flat window and the schedule.
type limiter interface {
	Acquire(context.Context) error
	AcquireN(context.Context, int) error
	AcquireUpTo(context.Context, int) (int, error)
	Rate() int
	Scheduled() bool
	EnableTrace()
	Trace() []int64
}

// RootModule is one per process; its limiter is shared by every VU, which
// is what makes the rate ceiling global to the process.
type RootModule struct {
	load    func() (*Config, error)
	once    sync.Once
	limiter limiter
	traceTo string
	err     error
}

type moduleInstance struct {
	vu   modules.VU
	root *RootModule
}

// NewModule returns the root module. load supplies the throughput section when
// the first VU is created; an error from it makes every call throw.
func NewModule(load func() (*Config, error)) *RootModule { return &RootModule{load: load} }

// NewModuleInstance implements modules.Module.
func (r *RootModule) NewModuleInstance(vu modules.VU) modules.Instance {
	r.init()
	return &moduleInstance{vu: vu, root: r}
}

// init builds the process's one limiter on first use. The JS module and the gRPC pacer
// (grpc.go) share it, so HTTP requests and gRPC calls draw from one rate.
func (r *RootModule) init() {
	r.once.Do(func() {
		cfg, err := r.load()
		if err != nil {
			r.err = err
			return
		}
		r.limiter, r.err = limiterFromConfig(cfg)
		if r.err == nil && cfg != nil {
			r.traceTo = cfg.TraceFile
		}
	})
}

// shared returns the process's limiter (nil when the section is absent) or its error.
func (r *RootModule) shared() (limiter, error) {
	r.init()
	return r.limiter, r.err
}

// Schedule bounds.
const (
	maxStagesBytes = 4096
	maxSegments    = 30
	maxT0Lead      = 60 * time.Second
	// maxScheduleSec bounds every duration before the seconds->nanoseconds
	// conversion (int64 ns overflows at ~292 years); it is a parse backstop.
	maxScheduleSec = 24 * 60 * 60
)

// limiterFromConfig returns nil when the throughput section is absent. Every
// invariant failure is an error, never a default: _enabled() then throws and
// the run fails instead of running unthrottled or at a guessed rate.
func limiterFromConfig(cfg *Config) (limiter, error) {
	if cfg == nil {
		return nil, nil
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	var (
		l      limiter
		header string
	)
	if cfg.Schedule != nil {
		sl, err := scheduleFromConfig(cfg.Schedule)
		if err != nil {
			return nil, err
		}
		if cfg.TraceCap > 0 {
			sl.traceCap = cfg.TraceCap
		}
		sl.startStageLog()
		l, header = sl, traceHeader(sl)
	} else {
		fl, err := NewSlidingWindowLimiter(int(cfg.PodRPS))
		if err != nil {
			return nil, err
		}
		if cfg.TraceCap > 0 {
			fl.traceCap = cfg.TraceCap
		}
		l = fl
	}
	if cfg.TraceFile != "" {
		l.EnableTrace()
		// Flushed periodically: an aborted run never reaches teardown.
		go func() {
			for range time.Tick(traceFlushInterval) {
				_ = writeTrace(cfg.TraceFile, header, l.Trace())
			}
		}()
	}
	return l, nil
}

// scheduleFromConfig builds the limiter for a schedule section: parseSchedule's checks, then
// the one that depends on the clock, that t0Ms is not more than maxT0Lead ahead and not past
// the schedule's end. That check runs when the limiter is built, at the first VU or the first
// gRPC call, so it can only fail the run from there.
func scheduleFromConfig(sc *ScheduleConfig) (*ScheduleLimiter, error) {
	segs, total, t0ms, err := parseSchedule(sc)
	if err != nil {
		return nil, err
	}
	t0 := time.UnixMilli(t0ms)
	if since := time.Since(t0); since > time.Duration(total)*time.Second || since < -maxT0Lead {
		return nil, fmt.Errorf("throughput: schedule t0Ms=%d is %v from now, outside the %ds schedule", t0ms, since, total)
	}
	l, err := NewScheduleLimiter(segs, t0)
	if err != nil {
		return nil, err
	}
	// Diagnostics only (stage log lines), so a non-positive value means no warm-up.
	if sc.WarmupSec > 0 && !math.IsInf(sc.WarmupSec, 0) {
		l.warmup = time.Duration(sc.WarmupSec * float64(time.Second))
	}
	return l, nil
}

// parseSchedule checks everything in a schedule section that does not depend on the clock and
// returns the segments, their total seconds and t0 in Unix ms. Config.Validate runs it when the
// configuration is loaded, so these errors fail the run at startup.
func parseSchedule(sc *ScheduleConfig) (segs []Segment, total int, t0ms int64, err error) {
	raw := sc.Stages
	if raw == "" {
		return nil, 0, 0, errors.New("throughput: schedule requires stages")
	}
	if len(raw) > maxStagesBytes {
		return nil, 0, 0, fmt.Errorf("throughput: schedule stages are %d bytes, max %d", len(raw), maxStagesBytes)
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&segs); err != nil {
		return nil, 0, 0, fmt.Errorf("throughput: schedule stages are not valid JSON segments: %v", err)
	}
	if len(segs) < 1 || len(segs) > maxSegments {
		return nil, 0, 0, fmt.Errorf("throughput: schedule stages must have 1..%d segments, got %d", maxSegments, len(segs))
	}
	peak := 0
	for i, sg := range segs {
		if sg.FromRps < 0 || sg.ToRps < 0 {
			return nil, 0, 0, fmt.Errorf("throughput: schedule segment %d: rps must be >= 0", i+1)
		}
		if sg.DurationSec < 1 || sg.DurationSec > maxScheduleSec {
			return nil, 0, 0, fmt.Errorf("throughput: schedule segment %d: durationSec must be 1..%d", i+1, maxScheduleSec)
		}
		if i > 0 && sg.FromRps != segs[i-1].ToRps {
			return nil, 0, 0, fmt.Errorf("throughput: schedule segment %d is not continuous with segment %d", i+1, i)
		}
		total += sg.DurationSec
		peak = max(peak, sg.FromRps, sg.ToRps)
	}
	if total > maxScheduleSec {
		return nil, 0, 0, fmt.Errorf("throughput: schedule total %ds exceeds %ds", total, maxScheduleSec)
	}
	if peak < 1 {
		return nil, 0, 0, fmt.Errorf("throughput: schedule peak must be >= 1, got %d", peak)
	}
	if want, err := strconv.Atoi(sc.DurationSec); err != nil || want != total {
		return nil, 0, 0, fmt.Errorf("throughput: schedule durationSec=%q does not match the stages total %ds", sc.DurationSec, total)
	}
	if want, err := strconv.Atoi(sc.PeakRps); err != nil || want != peak {
		return nil, 0, 0, fmt.Errorf("throughput: schedule peakRps=%q does not match the stages peak %d", sc.PeakRps, peak)
	}
	t0ms, err = strconv.ParseInt(sc.T0Ms, 10, 64)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("throughput: schedule t0Ms=%q is not epoch milliseconds", sc.T0Ms)
	}
	return segs, total, t0ms, nil
}

// traceHeader is "#t0 <unixNano>" for a schedule trace, so a replay can rebuild
// W(t) on the same clock; flat traces have none.
func traceHeader(l limiter) string {
	if sl, ok := l.(*ScheduleLimiter); ok {
		return fmt.Sprintf("#t0 %d\n", sl.t0.UnixNano())
	}
	return ""
}

const traceFlushInterval = 2 * time.Second

func writeTrace(path, header string, grants []int64) error {
	var buf bytes.Buffer
	buf.WriteString(header)
	for _, ns := range grants {
		buf.WriteString(strconv.FormatInt(ns, 10))
		buf.WriteByte('\n')
	}
	return os.WriteFile(path, buf.Bytes(), 0o644)
}

// Exports implements modules.Instance.
func (m *moduleInstance) Exports() modules.Exports {
	return modules.Exports{
		Default: map[string]any{
			"_enabled":     m.enabled,
			"_rate":        m.rate,
			"_acquire":     m.acquire,
			"_acquireN":    m.acquireN,
			"_dumpTrace":   m.dumpTrace,
			"_scheduled":   m.scheduled,
			"_acquireUpTo": m.acquireUpTo,
		},
	}
}

func (m *moduleInstance) dumpTrace() int {
	if m.root.limiter == nil || m.root.traceTo == "" {
		return 0
	}
	grants := m.root.limiter.Trace()
	if err := writeTrace(m.root.traceTo, traceHeader(m.root.limiter), grants); err != nil {
		common.Throw(m.vu.Runtime(), err)
	}
	return len(grants)
}

// enabled throws on a broken configuration rather than reporting false, so a
// misconfigured run fails instead of running unthrottled.
func (m *moduleInstance) enabled() bool {
	m.throwIfMisconfigured()
	return m.root.limiter != nil
}

func (m *moduleInstance) rate() int {
	m.throwIfMisconfigured()
	if m.root.limiter == nil {
		return 0
	}
	return m.root.limiter.Rate()
}

func (m *moduleInstance) acquire() { m.acquireN(1) }

// acquireN blocks this VU until n grants are available. Each VU runs on its own
// goroutine, so a waiting VU does not stall the others.
func (m *moduleInstance) acquireN(n int) {
	m.throwIfMisconfigured()
	if m.root.limiter == nil || n < 1 {
		return
	}
	if err := m.root.limiter.AcquireN(m.vu.Context(), n); err != nil {
		// The run is stopping. Throw rather than return, or the caller would send
		// the request against a dead context and record a phantom failure.
		common.Throw(m.vu.Runtime(), err)
	}
}

func (m *moduleInstance) scheduled() bool {
	m.throwIfMisconfigured()
	return m.root.limiter != nil && m.root.limiter.Scheduled()
}

// acquireUpTo takes 1..n grants at one instant and returns how many, so the
// caller sends exactly that slice of a batch.
func (m *moduleInstance) acquireUpTo(n int) int {
	m.throwIfMisconfigured()
	if m.root.limiter == nil || n < 1 {
		return max(n, 0)
	}
	g, err := m.root.limiter.AcquireUpTo(m.vu.Context(), n)
	if err != nil {
		common.Throw(m.vu.Runtime(), err) // same unwind as acquireN
	}
	return g
}

func (m *moduleInstance) throwIfMisconfigured() {
	if m.root.err != nil {
		common.Throw(m.vu.Runtime(), m.root.err)
	}
}
