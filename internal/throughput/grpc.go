package throughput

import (
	"context"
	"strings"
)

// GRPCPacer is what k6's gRPC client interceptors call before each unary call and each stream
// open (the hook patches/k6-grpc-capture.patch adds), with the call's full method name: one
// grant from the limiter the JS module uses, so HTTP and gRPC share one target. Messages inside
// a stream take nothing.
//
// Server reflection takes nothing either. connect({ reflect: true }) opens a reflection stream
// to fetch the service descriptors; it is connection setup, not a call the script makes, and the
// sink writes no row for it. Charging it spent a grant per connect: a script that connects with
// reflection every iteration and then makes two calls delivered two calls per three grants, so
// a gRPC-only run reached about 2/3 of its target at every stage (HTTP and proto-file scripts
// were unaffected, as they open no reflection stream).
//
// The wait runs on the call's own context, so it ends early, without a grant, when the run
// stops or the call's deadline passes; k6 then fails the call before anything is sent and
// records it as a failed call, so a deadline that expires in the queue still counts. A call's
// timeout is already running while it waits, which only matters when the backlog per process
// exceeds the timeout.
//
// With a schedule, a call made after the schedule's window has ended (teardown(), a graceful
// ramp-down) is paced at the schedule's tail rate (ScheduleLimiter.acquireGRPC): the schedule's
// own rate is 0 there, so waiting for it would only run the call into its deadline. Calls before
// t0 still wait for the window to open.
//
// No limiter (section absent) is a no-op. A section that cannot build a limiter returns its
// error, which is never a context error: a gRPC-only script never calls the JS module, so its
// _enabled() check cannot stop the run, and letting calls through would run them at no rate at
// all. The patched interceptor tells the two kinds apart. A context error fails only that call;
// any other error aborts the whole test run (k6 exits with code 104 and the error), because k6
// hands a failed unary call back to the script as a response, not an exception, and a script
// that ignores the status would otherwise loop through failed calls and exit 0. Every
// clock-independent mistake in the section is already rejected at startup (Config.Validate); the
// one this reaches in practice is a t0Ms outside the schedule window when the first call is made.
func (r *RootModule) GRPCPacer() func(ctx context.Context, method string) error {
	return func(ctx context.Context, method string) error {
		if isReflectionMethod(method) {
			return nil
		}
		l, err := r.shared()
		if err != nil {
			return err
		}
		if l == nil {
			return nil
		}
		if sl, ok := l.(*ScheduleLimiter); ok {
			return sl.acquireGRPC(ctx)
		}
		return l.Acquire(ctx)
	}
}

// reflectionServices are the gRPC server-reflection services, as full method-name prefixes
// ("/<package>.<Service>/"). k6 calls v1 and falls back to v1alpha.
var reflectionServices = [...]string{
	"/grpc.reflection.v1.ServerReflection/",
	"/grpc.reflection.v1alpha.ServerReflection/",
}

func isReflectionMethod(method string) bool {
	for _, p := range reflectionServices {
		if strings.HasPrefix(method, p) {
			return true
		}
	}
	return false
}
