package throughput

import (
	"context"
	"errors"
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
	for i := 0; i < 3; i++ { // e.g. two unary calls and one stream open
		if err := pace(context.Background()); err != nil {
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
		if err := pace(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if d := time.Since(start); d > 50*time.Millisecond {
		t.Fatalf("100 unpaced calls took %v; nothing should wait without a rate", d)
	}
}

// A bad configuration fails the run through the JS module's _enabled(); the pacer must not
// turn it into a per-call gRPC error as well.
func TestGRPCPacerIgnoresAMisconfiguredSection(t *testing.T) {
	r := rootWith(nil, errors.New("bad section"))
	if _, err := r.shared(); err == nil {
		t.Fatal("shared() hid the load error")
	}
	if err := r.GRPCPacer()(context.Background()); err != nil {
		t.Fatalf("pacer returned %v for a misconfigured section, want nil", err)
	}
}

// A call whose context ends while it waits (run stopping, or its deadline) must not hang and
// must not consume a grant.
func TestGRPCPacerStopsWaitingWhenTheCallEnds(t *testing.T) {
	r := rootWith(&Config{PodRPS: 1}, nil)
	l, _ := r.shared()
	l.EnableTrace()
	pace := r.GRPCPacer()
	if err := pace(context.Background()); err != nil { // fills the window
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- pace(ctx) }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected the wait to end with the context, got a grant")
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("pacer did not return after the call's context ended")
	}
	if got := len(l.Trace()); got != 1 {
		t.Fatalf("ledger has %d grants after a cancelled wait, want 1", got)
	}
}
