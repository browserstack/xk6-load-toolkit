package failflag

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// helperMarkerEnv names the marker a helper process creates; see TestHelperCreatesMarker.
const helperMarkerEnv = "FAILFLAG_HELPER_MARKER"

func failedExport() func() bool {
	return (&RootModule{}).NewModuleInstance(nil).Exports().Named["failed"].(func() bool)
}

func TestFlagIsOffUntilSet(t *testing.T) {
	t.Cleanup(Reset)
	Reset()
	failed := failedExport()
	if failed() {
		t.Fatal("flag set before any failure")
	}
	Set()
	Set()
	if !failed() {
		t.Fatal("flag not visible to the module after Set")
	}
}

func TestSetCreatesTheMarker(t *testing.T) {
	t.Cleanup(Reset)
	Reset()
	path := filepath.Join(t.TempDir(), "failed.marker")
	ShareThrough(path)
	if err := Set(); err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Lstat(path); err != nil || !fi.Mode().IsRegular() {
		t.Fatalf("marker not created as a regular file: %v", err)
	}
	if err := Set(); err != nil {
		t.Fatalf("Set with the marker already there: %v", err)
	}
}

func TestSetNeverCreatesThroughALinkAtTheMarkerPath(t *testing.T) {
	t.Cleanup(Reset)
	Reset()
	dir := t.TempDir()
	target, path := filepath.Join(dir, "target"), filepath.Join(dir, "failed.marker")
	if err := os.Symlink(target, path); err != nil {
		t.Fatal(err)
	}
	ShareThrough(path)
	if err := Set(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(target); !os.IsNotExist(err) {
		t.Fatalf("Set created the link's target: %v", err)
	}
	if !failedExport()() {
		t.Fatal("flag not raised")
	}
}

func TestSetRaisesTheFlagWhenTheMarkerCannotBeCreated(t *testing.T) {
	t.Cleanup(Reset)
	Reset()
	ShareThrough(filepath.Join(t.TempDir(), "missing", "failed.marker"))
	if err := Set(); err == nil {
		t.Fatal("Set returned no error for a marker in a missing directory")
	}
	if !failedExport()() {
		t.Fatal("flag not raised when the marker could not be created")
	}
}

func TestFlagReadsTrueOnceAnotherProcessCreatedTheMarker(t *testing.T) {
	t.Cleanup(Reset)
	Reset()
	path := filepath.Join(t.TempDir(), "failed.marker")
	ShareThrough(path)
	failed := failedExport()
	if failed() {
		t.Fatal("flag set before any process failed")
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperCreatesMarker$")
	cmd.Env = append(os.Environ(), helperMarkerEnv+"="+path)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("helper process: %v\n%s", err, out)
	}
	if _, err := os.Lstat(path); err != nil {
		t.Fatalf("helper process did not create the marker: %v", err)
	}

	deadline := time.Now().Add(2 * markerCheckEvery)
	for !failed() {
		if time.Now().After(deadline) {
			t.Fatalf("flag still false %v after another process created the marker", 2*markerCheckEvery)
		}
		time.Sleep(markerCheckEvery / 5)
	}
}

// TestHelperCreatesMarker is the other process of the test above; it does nothing in a normal run.
func TestHelperCreatesMarker(t *testing.T) {
	path := os.Getenv(helperMarkerEnv)
	if path == "" {
		return
	}
	ShareThrough(path)
	if err := Set(); err != nil {
		t.Fatal(err)
	}
}
