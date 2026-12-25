// Package vfs is the filesystem seam used by the storage engine. Production
// code uses OS(); tests inject faults and simulate power loss through it.
package vfs

import (
	"io"
	"io/fs"
)

// File is an open file. Implementations must allow concurrent ReadAt calls.
type File interface {
	io.Reader
	io.ReaderAt
	io.Writer
	io.WriterAt // not for files opened with O_APPEND
	io.Closer
	// Sync makes the file's contents durable.
	Sync() error
	// SyncData is Sync for what has been written. A truncation that nothing was
	// written after may be left out. It can be much faster, especially when the
	// writes did not make the file longer.
	SyncData() error
	Truncate(size int64) error
	Stat() (fs.FileInfo, error)
	Name() string
}

// FS is the set of filesystem operations the engine performs. A newly created,
// renamed, linked or removed name is durable only after SyncDir on its parent.
type FS interface {
	OpenFile(name string, flag int, perm fs.FileMode) (File, error)
	Remove(name string) error
	Rename(oldName, newName string) error
	Link(oldName, newName string) error
	MkdirAll(dir string, perm fs.FileMode) error
	ReadDir(dir string) ([]fs.DirEntry, error)
	Stat(name string) (fs.FileInfo, error)
	SyncDir(dir string) error
	// Lock takes an exclusive, non-blocking, process-level lock on name. It is
	// released by Close and when the process dies.
	Lock(name string) (io.Closer, error)
}
