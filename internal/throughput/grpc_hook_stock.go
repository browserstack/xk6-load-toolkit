//go:build !k6patched

package throughput

import (
	"fmt"
	"io"
	"os"
)

// RegisterGRPCPacer has no k6 gRPC hooks to register with in a build without the k6patched tag
// (stock k6). HTTP requests paced through the JS module still are; gRPC calls are not, so it says
// so once on stderr rather than leaving the run silently unpaced for gRPC.
//
// It warns rather than failing the run: a throughput section is valid for an HTTP-only script,
// which a stock build paces fully. Without the hooks the toolkit cannot see whether the script
// makes gRPC calls at all, so the line is printed for every run with a throughput section and
// says that it applies only to scripts that do.
func (r *RootModule) RegisterGRPCPacer() { warnNoGRPCPacing(os.Stderr) }

func warnNoGRPCPacing(w io.Writer) {
	fmt.Fprintln(w, "[xk6-load-toolkit] throughput: this k6 binary has no gRPC hooks (it was not built "+
		"with build.sh's k6 patches), so gRPC calls are not paced; HTTP requests paced through "+
		"k6/x/load-toolkit/throughput still are. Scripts that make no gRPC calls are unaffected")
}
