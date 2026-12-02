//go:build k6patched

package throughput

import k6capture "go.k6.io/k6/v2/lib/netext/grpccapture"

// RegisterGRPCPacer installs the pacer in k6's gRPC client interceptors (the hook
// patches/k6-grpc-capture.patch adds), so gRPC calls share the limiter.
func (r *RootModule) RegisterGRPCPacer() { k6capture.RegisterPacer(r.GRPCPacer()) }
