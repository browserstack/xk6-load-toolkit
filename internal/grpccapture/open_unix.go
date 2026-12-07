//go:build unix

package grpccapture

import (
	"fmt"
	"io"
	"os"
	"syscall"
)

// openCaptureFile opens the pre-created capture file for appending. It never creates the file,
// never follows a symlink (O_NOFOLLOW), and refuses anything but a regular file (a FIFO or device
// would block or swallow writes): the caller creates the file, and only that file is trusted.
// O_NONBLOCK keeps the open itself from blocking on a FIFO before the mode check runs.
func openCaptureFile(path string) (io.Writer, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0) //nolint:gosec // path supplied by the caller
	if err != nil {
		return nil, err
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		_ = f.Close()
		return nil, fmt.Errorf("grpccapture: %s is not a regular file", path)
	}
	return f, nil
}
