package vfs

import (
	"errors"
	"io/fs"
	"os"
)

// ErrLocked is returned (possibly wrapped) by FS.Lock when another holder has
// the lock, as opposed to the lock file being unusable.
var ErrLocked = errors.New("vfs: file is locked")

// OS returns the real filesystem.
func OS() FS { return osFS{} }

type osFS struct{}

type osFile struct{ *os.File }

func (f osFile) SyncData() error { return syncData(f.File) }

func (osFS) Remove(name string) error                    { return os.Remove(name) }
func (osFS) Rename(oldName, newName string) error        { return os.Rename(oldName, newName) }
func (osFS) Link(oldName, newName string) error          { return os.Link(oldName, newName) }
func (osFS) MkdirAll(dir string, perm fs.FileMode) error { return os.MkdirAll(dir, perm) }
func (osFS) ReadDir(dir string) ([]fs.DirEntry, error)   { return os.ReadDir(dir) }
func (osFS) Stat(name string) (fs.FileInfo, error)       { return os.Stat(name) }
