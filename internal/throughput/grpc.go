package throughput

import "context"

// GRPCPacer is what k6's gRPC client interceptors call before each unary call and each stream
// open (the hook patches/k6-grpc-capture.patch adds): one grant from the limiter the JS module
// uses, so HTTP and gRPC share one target. Messages inside a stream take nothing.
//
// The wait runs on the call's own context, so it ends early, without a grant, when the run
// stops or the call's deadline passes; k6 then fails the call before anything is sent and
// records it as a failed call, so a deadline that expires in the queue still counts. A call's
// timeout is already running while it waits, which only matters when the backlog per process
// exceeds the timeout.
//
// No limiter (section absent) or a misconfigured one is a no-op here: the JS module's
// _enabled() throws on a bad configuration, which fails the run before any gRPC call is made.
func (r *RootModule) GRPCPacer() func(context.Context) error {
	return func(ctx context.Context) error {
		l, err := r.shared()
		if err != nil || l == nil {
			return nil
		}
		return l.Acquire(ctx)
	}
}
