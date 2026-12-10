//go:build !unix

package grpccapture

import (
	"fmt"
	"io"
	"os"
)

// openCaptureFile opens the pre-created capture file for appending on a platform without
// O_NOFOLLOW (Windows). It never creates the file and refuses a symlink or anything but a
// regular file: the path is checked with Lstat before the open, and the opened file must be the
// one that was checked (os.SameFile), so a link swapped in between is refused too.
func openCaptureFile(path string) (io.Writer, error) {
	before, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if before.Mode()&os.ModeSymlink != 0 || !before.Mode().IsRegular() {
		return nil, fmt.Errorf("grpccapture: %s is not a regular file", path)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0) //nolint:gosec // path supplied by the caller
	if err != nil {
		return nil, err
	}
	after, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if !after.Mode().IsRegular() || !os.SameFile(before, after) {
		_ = f.Close()
		return nil, fmt.Errorf("grpccapture: %s changed while it was opened", path)
	}
	return f, nil
}
