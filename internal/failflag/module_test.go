package failflag

import "testing"

func TestFlagIsOffUntilSet(t *testing.T) {
	t.Cleanup(Reset)
	Reset()
	failed := (&RootModule{}).NewModuleInstance(nil).Exports().Named["failed"].(func() bool)
	if failed() {
		t.Fatal("flag set before any failure")
	}
	Set()
	Set()
	if !failed() {
		t.Fatal("flag not visible to the module after Set")
	}
}
