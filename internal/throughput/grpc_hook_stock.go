//go:build !k6patched

package throughput

// RegisterGRPCPacer is a no-op without the k6 gRPC hooks.
func (r *RootModule) RegisterGRPCPacer() {}
