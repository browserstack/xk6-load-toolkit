// Package loadtoolkit is a k6 extension with independently configured
// capabilities: an output that posts request, WebSocket, gRPC and check rows as
// JSONEachRow, a request-rate limiter module, a tag filter module, a
// failure-flag module and a gRPC call capture. All configuration comes from one
// JSON document in XK6_LOAD_TOOLKIT_CONFIG.
//
// The package exports nothing. k6 reaches the capabilities through the
// registrations below (--out load-toolkit-sink, and the k6/x/load-toolkit/* JS
// modules); each capability lives in its own package under internal/.
package loadtoolkit

import (
	"go.k6.io/k6/v2/js/modules"
	"go.k6.io/k6/v2/output"

	"github.com/browserstack/xk6-load-toolkit/internal/config"
	_ "github.com/browserstack/xk6-load-toolkit/internal/depfloor" // version floors for modules the pinned extensions link
	"github.com/browserstack/xk6-load-toolkit/internal/failflag"
	"github.com/browserstack/xk6-load-toolkit/internal/grpccapture"
	"github.com/browserstack/xk6-load-toolkit/internal/sink"
	tagfilter "github.com/browserstack/xk6-load-toolkit/internal/tag-filter"
	"github.com/browserstack/xk6-load-toolkit/internal/throughput"
)

// init registers each capability with k6. The configuration itself is read
// earlier, in internal/config's init(), which Go runs before this one.
func init() {
	output.RegisterExtension(sink.Name, func(params output.Params) (output.Output, error) {
		cfg, err := config.Loaded()
		return newSink(cfg, err, params)
	})
	thr := throughput.NewModule(config.Throughput)
	modules.Register(throughput.ModuleName, thr)
	modules.Register(tagfilter.ModuleName, tagfilter.NewModule(config.TagFilter))
	modules.Register(failflag.ModuleName, &failflag.RootModule{})
	registerGRPCHooks(thr)
}

// registerGRPCHooks connects the gRPC capabilities to the k6 gRPC hooks: the pacer when the
// document has a throughput section, valid or not (a bad section must stop the run, not leave
// gRPC calls unpaced), and the capture only when a grpcCapture section is present. With no
// throughput section the pacer is not registered, so a bad section elsewhere never fails a gRPC
// call (the sink output fails the run at startup for that) and each call pays one atomic load.
// Without the hooks (a build without -tags k6patched) a grpcCapture section fails validation, so
// the run does not start, and a throughput section paces HTTP only, with one warning on stderr
// that gRPC calls are not paced.
func registerGRPCHooks(thr *throughput.RootModule) {
	if config.ThroughputPresent() {
		thr.RegisterGRPCPacer()
	}
	if cfg, err := config.GRPCCapture(); err == nil {
		grpccapture.Register(cfg)
	}
}

// newSink builds the output from the configuration loaded at init. The check
// filter is built here, not in the sink, so the sink never imports the tag
// filter.
func newSink(cfg *config.Config, loadErr error, params output.Params) (output.Output, error) {
	if loadErr != nil {
		return nil, loadErr
	}
	var checks sink.CheckFilter
	if cfg.Sink != nil && cfg.Sink.CheckFilter {
		checks = tagfilter.NewCheckFilter(cfg.TagFilter, params.ScriptOptions.SystemTags)
	}
	return sink.New(cfg.Sink, checks, params.ScriptOptions.SystemTags), nil
}
