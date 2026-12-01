//go:build stock_k6

package grpccapture

// HooksAvailable reports whether this binary carries the k6 gRPC hooks. A stock_k6 build
// (the unit tests) has none.
const HooksAvailable = false

// Register is a no-op without the k6 gRPC hooks.
func Register(*Config) {}
