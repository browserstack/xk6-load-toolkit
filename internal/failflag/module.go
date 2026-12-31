// Package failflag is a process-wide "the engine has failed" flag. The sink
// sets it when the first failed sample reaches it; the JS module reads it, so
// every VU sees a failure any VU caused (VUs share no JS state). With a marker
// file it is also shared between k6 processes on one host.
package failflag

import (
	"os"
	"sync/atomic"
	"time"

	"go.k6.io/k6/v2/js/modules"
)

// ModuleName is the JS import path of the flag.
const ModuleName = "k6/x/load-toolkit/failure"

// markerCheckEvery bounds how often IsSet looks for the shared marker file.
const markerCheckEvery = 250 * time.Millisecond

var (
	failed    atomic.Bool
	marker    atomic.Pointer[string]
	nextCheck atomic.Int64
)

// ShareThrough shares the flag through a marker file: Set creates it, and
// IsSet reports true once any process on the host has created it.
func ShareThrough(path string) { marker.Store(&path) }

// Set raises the flag. It is never lowered during a run. With a marker file it
// first creates that file (never through a planted symlink); the flag is
// raised even when that fails, and the error is returned for the caller to log.
func Set() error {
	var err error
	if p := marker.Load(); p != nil {
		var f *os.File
		if f, err = os.OpenFile(*p, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644); err == nil {
			err = f.Close()
		} else if os.IsExist(err) {
			err = nil
		}
	}
	failed.Store(true)
	return err
}

// IsSet reports whether the flag is raised, here or, through the marker file,
// by another process (looked for at most every markerCheckEvery).
func IsSet() bool {
	if failed.Load() {
		return true
	}
	p := marker.Load()
	if p == nil {
		return false
	}
	now, next := time.Now().UnixNano(), nextCheck.Load()
	if now < next || !nextCheck.CompareAndSwap(next, now+int64(markerCheckEvery)) {
		return false
	}
	if _, err := os.Lstat(*p); err != nil {
		return false
	}
	failed.Store(true)
	return true
}

// Reset lowers the flag and stops sharing it; for tests, since the flag is
// process-wide.
func Reset() {
	failed.Store(false)
	marker.Store(nil)
	nextCheck.Store(0)
}

// RootModule exposes the flag to JS as the named export failed(); it needs no configuration.
type RootModule struct{}

// NewModuleInstance implements modules.Module.
func (*RootModule) NewModuleInstance(modules.VU) modules.Instance { return instance{} }

type instance struct{}

// Exports implements modules.Instance.
func (instance) Exports() modules.Exports {
	return modules.Exports{Named: map[string]any{"failed": IsSet}}
}
