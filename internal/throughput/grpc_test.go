package throughput

import (
	"context"
	"errors"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"
)

func rootWith(cfg *Config, err error) *RootModule {
	return NewModule(func() (*Config, error) { return cfg, err })
}

// A gRPC call takes one grant from the same limiter the JS module instances use, so HTTP and
// gRPC share one target.
func TestGRPCPacerSharesTheModuleLimiter(t *testing.T) {
	r := rootWith(&Config{PodRPS: 50}, nil)
	l, err := r.shared()
	if err != nil || l == nil {
		t.Fatalf("shared() = %v, %v; want a limiter", l, err)
	}
	l.EnableTrace()

	pace := r.GRPCPacer()
	for _, m := range []string{unaryMethod, unaryMethod, "/sut.v1.LoadSut/Stream"} { // two unary calls, one stream open
		if err := pace(context.Background(), m); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(l.Trace()); got != 3 {
		t.Fatalf("3 paced gRPC calls took %d grants, want 3", got)
	}

	m, ok := r.NewModuleInstance(nil).(*moduleInstance)
	if !ok || m.root.limiter != l {
		t.Fatal("the JS module instance does not share the gRPC pacer's limiter")
	}
	if err := m.root.limiter.Acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := len(l.Trace()); got != 4 {
		t.Fatalf("module grant after 3 gRPC grants: ledger has %d, want 4", got)
	}
}

func TestGRPCPacerWithoutThroughputIsANoOp(t *testing.T) {
	pace := rootWith(nil, nil).GRPCPacer()
	start := time.Now()
	for i := 0; i < 100; i++ {
		if err := pace(context.Background(), unaryMethod); err != nil {
			t.Fatal(err)
		}
	}
	if d := time.Since(start); d > 50*time.Millisecond {
		t.Fatalf("100 unpaced calls took %v; nothing should wait without a rate", d)
	}
}

// isContextErr is the patched interceptor's test: a context error fails only that call, any
// other pacer error aborts the test run.
func isContextErr(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// A gRPC-only script never calls the JS module, so a bad section must stop the run rather than
// let calls through unpaced: the pacer returns the section error, which is not a context error,
// so the interceptor aborts the test. Reflection stays free either way.
func TestGRPCPacerFailsClosedOnAMisconfiguredSection(t *testing.T) {
	r := rootWith(nil, errors.New("bad section"))
	err := r.GRPCPacer()(context.Background(), unaryMethod)
	if err == nil || err.Error() != "bad section" {
		t.Fatalf("pacer returned %v for a misconfigured section, want the section error", err)
	}
	if isContextErr(err) {
		t.Fatalf("a section error %v reads as a context error; the interceptor would not abort the run", err)
	}
	if err := r.GRPCPacer()(context.Background(), "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo"); err != nil {
		t.Fatalf("reflection returned %v, want nil", err)
	}
}

// A schedule whose t0Ms is outside its window loads (only the clock makes it wrong), and the
// first paced call reports it as a non-context error, so the run is aborted at that call.
func TestGRPCPacerFailsClosedOnAStaleScheduleStart(t *testing.T) {
	cfg := &Config{Schedule: &ScheduleConfig{
		Stages:      `[{"fromRps":1,"toRps":1,"durationSec":60}]`,
		DurationSec: "60",
		PeakRps:     "1",
		T0Ms:        strconv.FormatInt(time.Now().Add(-time.Hour).UnixMilli(), 10),
	}}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate rejected a schedule that is only stale: %v", err)
	}
	r := rootWith(cfg, nil)
	pace := r.GRPCPacer()
	err := pace(context.Background(), unaryMethod)
	if err == nil || !strings.Contains(err.Error(), "t0Ms") || isContextErr(err) {
		t.Fatalf("pacer returned %v for a stale t0Ms, want the t0Ms error (not a context error)", err)
	}
	if again := pace(context.Background(), unaryMethod); again == nil || again.Error() != err.Error() {
		t.Fatalf("second call returned %v, want the same error %v", again, err)
	}
	if err := pace(context.Background(), "/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo"); err != nil {
		t.Fatalf("reflection returned %v, want nil", err)
	}
}

// A call whose context ends while it waits (run stopping, or its deadline) must not hang and
// must not consume a grant.
func TestGRPCPacerStopsWaitingWhenTheCallEnds(t *testing.T) {
	r := rootWith(&Config{PodRPS: 1}, nil)
	l, _ := r.shared()
	l.EnableTrace()
	pace := r.GRPCPacer()
	if err := pace(context.Background(), unaryMethod); err != nil { // fills the window
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- pace(ctx, unaryMethod) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("wait ended with %v, want the context's DeadlineExceeded (only that call fails)", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("pacer did not return after the call's context ended")
	}
	if got := len(l.Trace()); got != 1 {
		t.Fatalf("ledger has %d grants after a cancelled wait, want 1", got)
	}
}

const unaryMethod = "/sut.v1.LoadSut/Unary"

// The server-reflection stream connect({ reflect: true }) opens is connection setup: it takes no
// grant, in either reflection version, while every other method does.
func TestGRPCPacerDoesNotChargeReflection(t *testing.T) {
	r := rootWith(&Config{PodRPS: 50}, nil)
	l, _ := r.shared()
	l.EnableTrace()
	pace := r.GRPCPacer()
	for _, m := range []string{
		"/grpc.reflection.v1.ServerReflection/ServerReflectionInfo",
		"/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo",
	} {
		if err := pace(context.Background(), m); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(l.Trace()); got != 0 {
		t.Fatalf("reflection took %d grants, want 0", got)
	}
	// A user service whose name merely contains "reflection" is a call like any other.
	for _, m := range []string{unaryMethod, "/acme.reflection.v1.Mirror/Get", "/grpc.reflection.v1.ServerReflectionX/Info"} {
		if err := pace(context.Background(), m); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(l.Trace()); got != 3 {
		t.Fatalf("3 non-reflection calls took %d grants, want 3", got)
	}
}

// errWouldWait stands in for the limiter's sleep in the simulation below, so a refused pace
// returns at once and the VU retries on the next tick of the shared fake clock.
var errWouldWait = errors.New("would wait")

// simulateGRPCOnlyRamp runs a gRPC-only script against a schedule on a fake 1ms clock: 80 VUs
// ramped in over 5s (a k6 ramping-vus executor), each iteration connect({ reflect: true }),
// two unary calls of 100ms, then sleep(1). It returns the unary calls started in each segment.
func simulateGRPCOnlyRamp(t *testing.T, segs []Segment, pace func(context.Context, string) error, clk *fakeClock) []int {
	t.Helper()
	const (
		vus      = 80
		rampVUs  = 5 * time.Second
		callTime = 100 * time.Millisecond
		thinking = time.Second
	)
	type op struct {
		method string        // paced before the step; empty for none
		hold   time.Duration // then the VU is busy this long
	}
	iteration := []op{
		{"/grpc.reflection.v1.ServerReflection/ServerReflectionInfo", 0},
		{unaryMethod, callTime},
		{unaryMethod, callTime},
		{"", thinking},
	}
	type vu struct {
		ready time.Time
		next  int
	}
	pool := make([]vu, vus)
	for i := range pool {
		pool[i].ready = testT0.Add(rampVUs * time.Duration(i) / vus)
	}
	s := newSchedule(segs)
	calls := make([]int, len(segs))
	end := testT0.Add(time.Duration(s.totalNs))
	for tick := 0; ; tick++ {
		if clk.t = testT0.Add(time.Duration(tick) * time.Millisecond); !clk.t.Before(end) {
			break
		}
		for k := range pool { // rotate who asks first, as the limiter's turn token would
			v := &pool[(k+tick)%vus]
			for !v.ready.After(clk.t) {
				o := iteration[v.next]
				if o.method != "" {
					if err := pace(context.Background(), o.method); err != nil {
						if !errors.Is(err, errWouldWait) {
							t.Fatal(err)
						}
						break
					}
					if o.method == unaryMethod {
						calls[s.seg(clk.t.Sub(testT0).Nanoseconds())]++
					}
				}
				v.ready = clk.t.Add(o.hold)
				v.next = (v.next + 1) % len(iteration)
			}
		}
	}
	return calls
}

// A gRPC-only throughput ramp 0->50 (10s), hold 50 (10s), 50->80 (10s), hold 80 (10s),
// 80->0 (10s), with a script that connects with reflection every iteration, was measured at
// 33.4 and 51.3 calls/s on the holds — 2/3 of the target, because the reflection stream took
// a grant per iteration. The calls a gRPC-only script makes must track each stage
// the way a greedy (unlimited-VU) driver of the same limiter does.
func TestGRPCOnlyRampTracksEveryStage(t *testing.T) {
	segs := []Segment{{0, 50, 10}, {50, 50, 10}, {50, 80, 10}, {80, 80, 10}, {80, 0, 10}}
	newSim := func() (*ScheduleLimiter, *fakeClock) {
		clk := &fakeClock{}
		l := newTestScheduleLimiter(t, segs, clk)
		l.sleep = func(context.Context, time.Duration) error { return errWouldWait }
		return l, clk
	}

	// What the limiter itself lets through per stage: a greedy driver on the same schedule.
	gl, gclk := newSim()
	ceiling := make([]int, len(segs))
	for _, g := range greedy(gl, gclk, func() time.Duration { return time.Millisecond }, func() int { return 1 }) {
		if k := gl.sched.seg(g.Sub(testT0).Nanoseconds()); k >= 0 {
			ceiling[k]++
		}
	}

	l, clk := newSim()
	r := &RootModule{}
	r.once.Do(func() {})
	r.limiter = l
	calls := simulateGRPCOnlyRamp(t, segs, r.GRPCPacer(), clk)

	// The pre-fix pacer, which charged reflection like a call: the shortfall the run measured.
	ol, oclk := newSim()
	charged := simulateGRPCOnlyRamp(t, segs, func(ctx context.Context, _ string) error { return ol.Acquire(ctx) }, oclk)

	for k, sg := range segs {
		budget := l.sched.integral(l.sched.bNs[k], l.sched.bNs[k+1])
		ratio := float64(calls[k]) / float64(ceiling[k])
		t.Logf("stage %d %d->%d: budget %.0f, limiter ceiling %d, gRPC calls %d (%.3f), with reflection charged %d (%.3f)",
			k+1, sg.FromRps, sg.ToRps, budget, ceiling[k], calls[k], ratio, charged[k], float64(charged[k])/float64(ceiling[k]))
		if ratio < 0.95 || calls[k] > ceiling[k] {
			t.Errorf("stage %d: %d gRPC calls against a ceiling of %d (ratio %.3f), want within [0.95, 1]", k+1, calls[k], ceiling[k], ratio)
		}
		if sg.FromRps == sg.ToRps && float64(calls[k]) < 0.95*budget {
			t.Errorf("hold stage %d: %d gRPC calls against a budget of %.0f", k+1, calls[k], budget)
		}
	}
	// The control reproduces the run: holds at about 2/3 of the target.
	if hold := float64(charged[3]) / 800; hold < 0.6 || hold > 0.72 {
		t.Errorf("control: charging reflection delivered %.3f of the 80 rps hold, want about 2/3", hold)
	}
}

// rootWithSchedule returns a module whose limiter is a schedule on the fake clock.
func rootWithSchedule(t *testing.T, segs []Segment, clk *fakeClock) (*RootModule, *ScheduleLimiter) {
	t.Helper()
	l := newTestScheduleLimiter(t, segs, clk)
	r := &RootModule{limiter: l}
	r.once.Do(func() {}) // the limiter is already built
	return r, l
}

// After the schedule's window ends (teardown(), graceful stop or ramp-down) the schedule's rate
// is 0. gRPC calls are paced at the tail rate there, never unpaced: a constant-VU script with no
// sleep must not exceed the configured rate at the target. Before t0 they still wait.
func TestGRPCPacerPacesCallsAtTheTailRateAfterTheScheduleEnds(t *testing.T) {
	for _, tc := range []struct {
		name string
		segs []Segment
		tail int
	}{
		{"ends on a hold: the last rate", []Segment{{FromRps: 10, ToRps: 10, DurationSec: 5}, {FromRps: 5, ToRps: 5, DurationSec: 5}}, 5},
		{"ramps down to 0: the rate the ramp-down started from", []Segment{{FromRps: 0, ToRps: 8, DurationSec: 5}, {FromRps: 8, ToRps: 0, DurationSec: 5}}, 8},
		{"settles below the peak, then ramps down to 0: the settled rate, not the peak", []Segment{{FromRps: 20, ToRps: 20, DurationSec: 3}, {FromRps: 20, ToRps: 4, DurationSec: 3}, {FromRps: 4, ToRps: 0, DurationSec: 2}, {FromRps: 0, ToRps: 0, DurationSec: 2}}, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := &fakeClock{t: testT0.Add(10*time.Second + time.Millisecond)}
			r, l := rootWithSchedule(t, tc.segs, clk)
			l.EnableTrace()
			pace := r.GRPCPacer()
			const calls = 100
			for i := 0; i < calls; i++ {
				if err := pace(context.Background(), unaryMethod); err != nil {
					t.Fatal(err)
				}
			}
			tr := l.Trace()
			if len(tr) != calls {
				t.Fatalf("%d calls took %d grants, want one each", calls, len(tr))
			}
			for i := range tr {
				n := 0
				for j := i; j < len(tr) && tr[j]-tr[i] < int64(Window); j++ {
					n++
				}
				if n > tc.tail {
					t.Fatalf("%d grants within one second from grant %d, want at most the tail rate %d", n, i, tc.tail)
				}
			}
			if min := time.Duration(calls/tc.tail-1) * Window; clk.t.Sub(testT0.Add(10*time.Second)) < min {
				t.Fatalf("%d calls finished %v after the window, want at least %v at %d/s", calls, clk.t.Sub(testT0.Add(10*time.Second)), min, tc.tail)
			}
		})
	}

	// Before t0 a call waits for the window to open, then takes a grant.
	clk := &fakeClock{t: testT0.Add(-500 * time.Millisecond)}
	r, l := rootWithSchedule(t, []Segment{{FromRps: 1, ToRps: 1, DurationSec: 10}}, clk)
	l.EnableTrace()
	if err := r.GRPCPacer()(context.Background(), unaryMethod); err != nil {
		t.Fatal(err)
	}
	if got := len(l.Trace()); got != 1 || clk.t.Before(testT0) {
		t.Fatalf("pre-window call: %d grants at %v, want 1 at or after t0", got, clk.t.Sub(testT0))
	}
}

// A call already waiting when the window ends moves to the tail rate: it is granted as soon as
// the window ends, not held to its deadline.
func TestGRPCPacerGrantsAWaiterAtTheTailRateWhenTheScheduleEnds(t *testing.T) {
	clk := &fakeClock{t: testT0.Add(8500 * time.Millisecond)}
	r, l := rootWithSchedule(t, []Segment{{FromRps: 1, ToRps: 1, DurationSec: 10}}, clk)
	l.EnableTrace()
	pace := r.GRPCPacer()
	if err := pace(context.Background(), unaryMethod); err != nil { // spends the last second's budget
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := pace(ctx, unaryMethod); err != nil {
		t.Fatalf("waiting call returned %v at the window's end, want nil", err)
	}
	if got := len(l.Trace()); got != 2 {
		t.Fatalf("ledger has %d grants, want 2", got)
	}
	if clk.t.Before(testT0.Add(10*time.Second)) || clk.t.After(testT0.Add(10*time.Second+scheduleMaxWait)) {
		t.Fatalf("waiter granted at %v, want within %v of the window's end", clk.t.Sub(testT0), scheduleMaxWait)
	}
}

// Mixed HTTP + gRPC script: an HTTP caller waiting in AcquireUpTo when the window ends (rate 0
// from then on, so it waits until its context ends) must not hold the turn, or gRPC calls queued
// behind it would wait into their deadline.
func TestGRPCPacerIsNotBlockedByAnHTTPWaiterAfterTheScheduleEnds(t *testing.T) {
	for _, tc := range []struct {
		name  string
		since time.Duration // how long before now t0 was; the schedule is 10s long
	}{
		{"HTTP waiter arrives after the window", 11 * time.Second},
		{"HTTP waiter holds the turn as the window ends", 9900 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, err := NewScheduleLimiter([]Segment{{FromRps: 1, ToRps: 1, DurationSec: 10}}, time.Now().Add(-tc.since))
			if err != nil {
				t.Fatal(err)
			}
			l.stageOut = io.Discard
			r := &RootModule{limiter: l}
			r.once.Do(func() {})

			httpCtx, stopHTTP := context.WithCancel(context.Background())
			httpDone := make(chan error, 1)
			go func() { _, err := l.AcquireUpTo(httpCtx, 1); httpDone <- err }()
			time.Sleep(20 * time.Millisecond) // let the HTTP caller take the turn first

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			start := time.Now()
			if err := r.GRPCPacer()(ctx, unaryMethod); err != nil {
				t.Fatalf("gRPC call behind an HTTP waiter returned %v, want a grant", err)
			}
			if d := time.Since(start); d > time.Second {
				t.Fatalf("gRPC call waited %v behind the HTTP waiter", d)
			}
			select {
			case err := <-httpDone:
				t.Fatalf("HTTP waiter returned %v after the window, want it to wait for its context", err)
			default:
			}
			stopHTTP()
			if err := <-httpDone; !errors.Is(err, context.Canceled) {
				t.Fatalf("HTTP waiter returned %v on cancel, want context.Canceled", err)
			}
		})
	}
}
