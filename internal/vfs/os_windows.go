package vfs

import (
	"fmt"
	"io"
	"io/fs"
	"os"
	"syscall"
)

// windowsFile truncates through a second handle, because Windows refuses to
// change the size of a file through a handle opened for append.
type windowsFile struct{ osFile }

func (f windowsFile) Truncate(size int64) error { return os.Truncate(f.Name(), size) }

func (osFS) OpenFile(name string, flag int, perm fs.FileMode) (File, error) {
	f, err := os.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}
	return windowsFile{osFile{f}}, nil
}

// SyncDir only checks that dir exists: Windows has no directory fsync, and NTFS
// journals name changes itself.
func (osFS) SyncDir(dir string) error {
	_, err := os.Stat(dir)
	return err
}

const errSharingViolation = syscall.Errno(32)

// Lock opens the file with an empty share mode, so any other open fails until
// the handle is closed, which the kernel also does when the process dies.
func (osFS) Lock(name string) (io.Closer, error) {
	path, err := syscall.UTF16PtrFromString(name)
	if err != nil {
		return nil, err
	}
	h, err := syscall.CreateFile(path, syscall.GENERIC_READ|syscall.GENERIC_WRITE, 0, nil,
		syscall.OPEN_ALWAYS, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if err == errSharingViolation {
		return nil, fmt.Errorf("%w: %s", ErrLocked, name)
	}
	if err != nil {
		return nil, &fs.PathError{Op: "lock", Path: name, Err: err}
	}
	return os.NewFile(uintptr(h), name), nil
}
