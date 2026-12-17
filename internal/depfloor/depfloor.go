// Package depfloor raises the minimum version of modules that this repository
// does not use itself but that the k6 binary links through a pinned third-party
// extension.
//
// The binary is built by xk6 from k6, this module and the extensions in
// extensions.json, and Go picks one version of every shared module: the highest
// any of them requires. A pinned extension release cannot be edited, so when
// one of its dependencies gets a security fix, the only way to link the fixed
// version without waiting for a new extension release is for this module to
// require it. A blank import keeps that requirement in go.mod across
// `go mod tidy`.
//
// Each import below names who links the module and which advisory the floor in
// go.mod answers. Drop an import once the extension that needs it is itself
// pinned at a release requiring the fixed version, or is removed from
// extensions.json, and drop its line from FLOORS in scripts/release-gate.sh,
// which fails any binary linked below these versions.
package depfloor

import (
	// Linked by github.com/grafana/xk6-client-tracing v0.0.10 at v0.153.0.
	// GHSA-vf52-ppm4-c35w is fixed in v1.71.0, the floor go.mod sets. These two
	// in turn require google.golang.org/grpc v1.85.0, which carries the fixes
	// for CVE-2026-84304 and CVE-2026-84445 (k6 v2.2.0 requires v1.83.0).
	_ "go.opentelemetry.io/collector/config/configgrpc"
	_ "go.opentelemetry.io/collector/config/confighttp"

	// Linked by k6 v2.2.0 (which requires v0.57.0) and by most extensions; the
	// highest requirement in the build was v0.62.0. CVE-2026-97044 (GO-2026-7051,
	// unbounded IDNA label length in x/net/idna) and CVE-2026-97047
	// (GO-2026-7052, trailer handling in x/net/http2) are fixed in v0.64.0, the
	// floor go.mod sets.
	_ "golang.org/x/net/http2"
)
