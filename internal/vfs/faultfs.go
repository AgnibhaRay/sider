package vfs

import (
	"errors"
	"io"
	"io/fs"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
)

// ErrInjected is the default error of a FaultRule.
var ErrInjected = errors.New("vfs: injected fault")

// FaultOp names a kind of filesystem operation.
type FaultOp string

const (
	OpOpen     FaultOp = "open"
	OpRead     FaultOp = "read"  // Read and ReadAt
	OpWrite    FaultOp = "write" // Write and WriteAt
	OpSync     FaultOp = "sync"  // Sync and SyncData
	OpSyncDir  FaultOp = "syncdir"
	OpTruncate FaultOp = "truncate" // File.Truncate, not O_TRUNC
	OpRename   FaultOp = "rename"
	OpRemove   FaultOp = "remove"
	OpLink     FaultOp = "link"
)

// FaultRule describes operations that fail.
type FaultRule struct {
	Op FaultOp
	// Path is a path.Match glob. Without a slash it is matched against the base
	// name, otherwise against the whole path. Empty matches everything. Renames
	// and links match on either name; a file matches on the name it was opened
	// with, even if it has been renamed since.
	Path string
	// Nth fails only the nth match, counted from 1. Zero fails every match.
	Nth int
	// Err is the cause, wrapped in an *fs.PathError. The default is ErrInjected,
	// or ENOSPC if ShortWrite is set.
	Err error
	// ShortWrite is how many bytes of a failing write are written first.
	ShortWrite int
	// After lets the operation take effect, then reports failure.
	After bool
}

// FaultFS passes operations to another FS and makes the ones selected by its
// rules fail. On a CrashFS a failed File.Sync also has the effect it has on
// Linux: see crashFile.loseWrites. MkdirAll, ReadDir, Stat, Lock and Close never fail by rule. It is
// safe for concurrent use.
type FaultFS struct {
	inner FS

	mu     sync.Mutex
	faults []*Fault
}

// Fault is a rule installed in a FaultFS.
type Fault struct {
	fs      *FaultFS
	rule    FaultRule
	enabled bool
	matches int
	fired   int
}

// NewFaultFS wraps inner. Without rules it changes nothing.
func NewFaultFS(inner FS) *FaultFS { return &FaultFS{inner: inner} }

// Add installs a rule and enables it. If several rules select the same
// operation, the one added first applies. It panics on a malformed glob.
func (f *FaultFS) Add(rule FaultRule) *Fault {
	if _, err := path.Match(rule.Path, ""); err != nil {
		panic("vfs: bad fault path " + rule.Path)
	}
	if rule.Err == nil {
		rule.Err = ErrInjected
		if rule.ShortWrite > 0 {
			rule.Err = syscall.ENOSPC
		}
	}
	fault := &Fault{fs: f, rule: rule, enabled: true}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.faults = append(f.faults, fault)
	return fault
}

// Enable turns the rule on and restarts its count of matches.
func (f *Fault) Enable() {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	f.enabled = true
	f.matches = 0
}

// Disable turns the rule off. Operations are not counted while it is off.
func (f *Fault) Disable() {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	f.enabled = false
}

// Fired returns how many operations the rule has made fail since it was added.
func (f *Fault) Fired() int {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	return f.fired
}

func (r *FaultRule) match(op FaultOp, names []string) bool {
	if r.Op != op {
		return false
	}
	if r.Path == "" {
		return true
	}
	for _, name := range names {
		name = filepath.ToSlash(filepath.Clean(name))
		if !strings.Contains(r.Path, "/") {
			name = path.Base(name)
		}
		if ok, _ := path.Match(r.Path, name); ok {
			return true
		}
	}
	return false
}

// check returns the rule that applies to an operation, if any.
func (f *FaultFS) check(op FaultOp, names ...string) *FaultRule {
	f.mu.Lock()
	defer f.mu.Unlock()
	var hit *Fault
	for _, ft := range f.faults {
		if !ft.enabled || !ft.rule.match(op, names) {
			continue
		}
		ft.matches++
		if hit == nil && (ft.rule.Nth == 0 || ft.rule.Nth == ft.matches) {
			hit = ft
		}
	}
	if hit == nil {
		return nil
	}
	hit.fired++
	return &hit.rule
}

func (r *FaultRule) error(name string) error {
	return &fs.PathError{Op: string(r.Op), Path: name, Err: r.Err}
}

// run performs an operation whose only result is an error.
func (f *FaultFS) run(do func() error, op FaultOp, names ...string) error {
	r := f.check(op, names...)
	if r == nil {
		return do()
	}
	if r.After {
		if err := do(); err != nil {
			return err
		}
	}
	return r.error(names[0])
}

func (f *FaultFS) OpenFile(name string, flag int, perm fs.FileMode) (File, error) {
	r := f.check(OpOpen, name)
	if r != nil && !r.After {
		return nil, r.error(name)
	}
	file, err := f.inner.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}
	if r != nil {
		file.Close()
		return nil, r.error(name)
	}
	return &faultFile{File: file, fs: f, name: name}, nil
}

func (f *FaultFS) Remove(name string) error {
	return f.run(func() error { return f.inner.Remove(name) }, OpRemove, name)
}

func (f *FaultFS) Rename(oldName, newName string) error {
	return f.run(func() error { return f.inner.Rename(oldName, newName) }, OpRename, oldName, newName)
}

func (f *FaultFS) Link(oldName, newName string) error {
	return f.run(func() error { return f.inner.Link(oldName, newName) }, OpLink, oldName, newName)
}

func (f *FaultFS) SyncDir(dir string) error {
	return f.run(func() error { return f.inner.SyncDir(dir) }, OpSyncDir, dir)
}

func (f *FaultFS) MkdirAll(dir string, perm fs.FileMode) error { return f.inner.MkdirAll(dir, perm) }
func (f *FaultFS) ReadDir(dir string) ([]fs.DirEntry, error)   { return f.inner.ReadDir(dir) }
func (f *FaultFS) Stat(name string) (fs.FileInfo, error)       { return f.inner.Stat(name) }
func (f *FaultFS) Lock(name string) (io.Closer, error)         { return f.inner.Lock(name) }

type faultFile struct {
	File
	fs   *FaultFS
	name string
}

func (f *faultFile) Sync() error { return f.sync(f.File.Sync) }

func (f *faultFile) SyncData() error { return f.sync(f.File.SyncData) }

func (f *faultFile) sync(do func() error) error {
	r := f.fs.check(OpSync, f.name)
	if r == nil {
		return do()
	}
	if r.After {
		if err := do(); err != nil {
			return err
		}
	} else if file, ok := f.File.(interface{ loseWrites() }); ok {
		file.loseWrites()
	}
	return r.error(f.name)
}

func (f *faultFile) Truncate(size int64) error {
	return f.fs.run(func() error { return f.File.Truncate(size) }, OpTruncate, f.name)
}

func (f *faultFile) Write(p []byte) (int, error) { return f.write(p, f.File.Write) }

func (f *faultFile) WriteAt(p []byte, off int64) (int, error) {
	return f.write(p, func(p []byte) (int, error) { return f.File.WriteAt(p, off) })
}

func (f *faultFile) write(p []byte, do func([]byte) (int, error)) (int, error) {
	r := f.fs.check(OpWrite, f.name)
	if r == nil {
		return do(p)
	}
	k := min(r.ShortWrite, len(p))
	if r.After {
		k = len(p)
	}
	n := 0
	if k > 0 {
		var err error
		if n, err = do(p[:k]); err != nil {
			return n, err
		}
	}
	return n, r.error(f.name)
}

func (f *faultFile) Read(p []byte) (int, error) {
	return f.read(func() (int, error) { return f.File.Read(p) })
}

func (f *faultFile) ReadAt(p []byte, off int64) (int, error) {
	return f.read(func() (int, error) { return f.File.ReadAt(p, off) })
}

func (f *faultFile) read(do func() (int, error)) (int, error) {
	r := f.fs.check(OpRead, f.name)
	if r == nil {
		return do()
	}
	n := 0
	if r.After {
		var err error
		if n, err = do(); err != nil {
			return n, err
		}
	}
	return n, r.error(f.name)
}
