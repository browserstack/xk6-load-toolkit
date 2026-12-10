// Package failflag is a process-wide "the engine has failed" flag. The sink
// sets it when the first failed sample reaches it; the JS module reads it, so
// every VU sees a failure any VU caused (VUs share no JS state).
package failflag

import (
	"sync/atomic"

	"go.k6.io/k6/v2/js/modules"
)

// ModuleName is the JS import path of the flag.
const ModuleName = "k6/x/load-toolkit/failure"

var failed atomic.Bool

// Set raises the flag. It is never lowered during a run.
func Set() { failed.Store(true) }

// IsSet reports whether the flag is raised.
func IsSet() bool { return failed.Load() }

// Reset lowers the flag; for tests, since the flag is process-wide.
func Reset() { failed.Store(false) }

// RootModule exposes the flag to JS as the named export failed(); it needs no configuration.
type RootModule struct{}

// NewModuleInstance implements modules.Module.
func (*RootModule) NewModuleInstance(modules.VU) modules.Instance { return instance{} }

type instance struct{}

// Exports implements modules.Instance.
func (instance) Exports() modules.Exports {
	return modules.Exports{Named: map[string]any{"failed": IsSet}}
}
