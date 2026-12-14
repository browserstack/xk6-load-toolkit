//go:build unix

package grpccapture

import (
	"path/filepath"
	"syscall"
	"testing"
)

func TestOpenCaptureFileRefusesNonRegularFiles(t *testing.T) {
	if _, err := openCaptureFile(t.TempDir()); err == nil {
		t.Fatal("opened a directory as the capture file")
	}
	fifo := filepath.Join(t.TempDir(), "fifo.jsonl")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Skipf("mkfifo: %v", err)
	}
	if _, err := openCaptureFile(fifo); err == nil {
		t.Fatal("opened a FIFO as the capture file")
	}
}
