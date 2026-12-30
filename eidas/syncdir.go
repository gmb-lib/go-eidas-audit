//go:build !windows

package eidas

import (
	"errors"
	"os"
	"syscall"
)

// syncDirectory brings the entries of the folder dir to the disk, so that a file
// renamed into it is still there after a power cut. On a file system that has no
// such call it does nothing, as on Windows.
func syncDirectory(dir string) error {
	d, err := os.Open(dir) //nolint:gosec // the spool directory the service gave
	if err != nil {
		return err
	}

	err = d.Sync()
	if noFolderSync(err) {
		err = nil
	}

	return errors.Join(err, d.Close())
}

// noFolderSync reports whether err is a file system's answer that it cannot sync
// a folder, which some network and user-space ones give. A failing disk answers
// otherwise.
func noFolderSync(err error) bool {
	return errors.Is(err, syscall.EINVAL) || errors.Is(err, errors.ErrUnsupported)
}
