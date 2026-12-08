//go:build k6patched

package grpccapture

import (
	"context"

	k6capture "go.k6.io/k6/v2/lib/netext/grpccapture"
	grpcstats "google.golang.org/grpc/stats"
)

// HooksAvailable reports whether this binary carries the k6 gRPC hooks.
const HooksAvailable = true

// handler adapts the recorder to the hook patches/k6-grpc-capture.patch adds to k6.
type handler struct{ r *recorder }

func (h handler) TagRPC(ctx context.Context, info *grpcstats.RPCTagInfo, vuID uint64) context.Context {
	return h.r.TagRPC(ctx, info, vuID)
}

func (h handler) HandleRPC(ctx context.Context, stat grpcstats.RPCStats, c k6capture.Call) {
	h.r.HandleRPC(ctx, stat, grpcCall{tags: c.Tags})
}

// Register installs the recorder with k6 when the section is present. With no section nothing
// is registered and k6's stats handler pays one atomic load per stat.
func Register(cfg *Config) {
	if cfg == nil {
		return
	}
	k6capture.Register(handler{r: newRecorder(resolveForRun(cfg))})
}
