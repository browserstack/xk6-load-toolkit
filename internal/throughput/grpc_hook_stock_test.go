//go:build !k6patched

package throughput

import (
	"bytes"
	"strings"
	"testing"
)

// A stock build cannot pace gRPC calls; it says so rather than leaving them silently unpaced.
func TestStockBuildWarnsThatGRPCIsNotPaced(t *testing.T) {
	var buf bytes.Buffer
	warnNoGRPCPacing(&buf)
	if got := buf.String(); strings.Count(got, "\n") != 1 || !strings.Contains(got, "gRPC calls are not paced") ||
		!strings.Contains(got, "Scripts that make no gRPC calls are unaffected") {
		t.Fatalf("warning %q", got)
	}
}
