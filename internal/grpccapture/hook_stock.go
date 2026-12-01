//go:build !k6patched

package grpccapture

// HooksAvailable reports whether this binary carries the k6 gRPC hooks. A build without the
// k6patched tag (stock k6, the unit tests) has none.
const HooksAvailable = false

// Register is a no-op without the k6 gRPC hooks.
func Register(*Config) {}
