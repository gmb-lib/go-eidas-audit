//go:build !windows

package eidas

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/go-quicktest/qt"
)

// A file system without a folder sync must not make every event fail; a disk that
// fails must.
func TestNoFolderSyncIsToldFromAFailingDisk(t *testing.T) {
	for _, c := range []struct {
		errno syscall.Errno
		none  bool
	}{
		{syscall.EINVAL, true},
		{syscall.ENOTSUP, true},
		{syscall.ENOSYS, true},
		{syscall.EIO, false},
		{syscall.ENOSPC, false},
		{syscall.EROFS, false},
	} {
		t.Run(c.errno.Error(), func(t *testing.T) {
			// As os.File.Sync wraps it.
			err := &os.PathError{Op: "sync", Path: "spool", Err: c.errno}
			qt.Check(t, qt.Equals(noFolderSync(err), c.none))
		})
	}

	qt.Check(t, qt.IsFalse(noFolderSync(nil)))
}

func TestSyncDirectory(t *testing.T) {
	dir := t.TempDir()

	qt.Check(t, qt.IsNil(syncDirectory(dir)))
	qt.Check(t, qt.ErrorIs(syncDirectory(filepath.Join(dir, "missing")), os.ErrNotExist))
}
