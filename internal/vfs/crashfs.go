package vfs

import (
	"errors"
	"io"
	"io/fs"
	"maps"
	"math/rand"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
)

// ErrCrashed is returned by every operation on a CrashFS, and on files opened
// from it, once it has lost power.
var ErrCrashed = errors.New("vfs: filesystem lost power")

const crashPageSize = 4096

// CrashFS is an in-memory FS that models power loss. It is for tests.
//
// File contents are durable only after File.Sync, and names only after SyncDir
// on their parent; syncing a file does not make its name durable. Crash returns
// the filesystem as it could look after a reboot.
//
// Directory operations that were not synced survive in any combination that
// respects these rules:
//   - A rename is atomic. It becomes durable when the destination's parent is
//     synced; syncing only the source's parent is not enough.
//   - Operations on the same name survive in order.
//   - Moving a file never loses it to a destination directory that vanished.
//
// Relative paths are resolved against the root, so "db" and "/db" are the same.
// Modification times are always zero.
type CrashFS struct {
	mu      sync.Mutex
	root    *crashNode
	pending []*crashDirOp
	locks   map[*crashNode]bool
	ops     int64
	crashAt int64
	crashed bool
}

// crashNode is a file or a directory.
type crashNode struct {
	mode fs.FileMode

	// Directories. A directory has exactly one name, recorded in parent and name.
	entries map[string]*crashNode
	durable map[string]*crashNode
	parent  *crashNode
	name    string

	// Files. data is always synced with pend applied.
	data   []byte
	synced []byte
	pend   []crashDataOp
}

// crashDataOp is an unsynced write at off, or a truncation to off if data is nil.
type crashDataOp struct {
	off  int64
	data []byte
}

type crashName struct {
	dir  *crashNode
	name string
}

type crashChange struct {
	crashName
	target *crashNode // nil when the name goes away
}

// crashDirOp is an atomic directory operation that is not yet durable.
type crashDirOp struct {
	changes []crashChange
	parent  *crashNode    // syncing this directory makes the operation durable
	deps    []*crashDirOp // operations that must survive if this one does
}

// NewCrashFS returns an empty filesystem holding only the root directory.
func NewCrashFS() *CrashFS {
	return &CrashFS{root: newCrashDir(0o755), locks: map[*crashNode]bool{}}
}

func newCrashDir(perm fs.FileMode) *crashNode {
	return &crashNode{
		mode:    fs.ModeDir | perm.Perm(),
		entries: map[string]*crashNode{},
		durable: map[string]*crashNode{},
	}
}

// Ops returns how many state-changing operations have run: creating or
// truncating opens, non-empty writes, truncates, file and directory syncs,
// renames, links, removes, lock file creation, and one per directory MkdirAll
// creates. Reads and operations that fail validation are not counted: a crash
// there is indistinguishable from a crash at the next counted operation.
func (c *CrashFS) Ops() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ops
}

// SetCrashPoint cuts the power during the nth operation as counted by Ops; 0
// cancels. That operation and all later ones return ErrCrashed. It was in
// flight, so unless it was a sync, Crash may still find its effect on disk.
// To cover every crash point, count the operations of an undisturbed run and
// use n from 1 to that count, then also crash after the full run.
func (c *CrashFS) SetCrashPoint(n int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.crashAt = n
}

// Crashed reports whether the power is off.
func (c *CrashFS) Crashed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.crashed
}

// Crash cuts the power, if it is not off already, and returns what a reboot
// finds: everything synced plus a subset of the rest chosen by rng. All of the
// result is durable. It may be called repeatedly to sample different outcomes
// of the same crash.
func (c *CrashFS) Crash(rng *rand.Rand) *CrashFS { return c.reboot(rng) }

// CrashStrict is Crash keeping only what is guaranteed durable.
func (c *CrashFS) CrashStrict() *CrashFS { return c.reboot(nil) }

// Restart models the death of the process instead of the machine: it returns the
// filesystem as the next process finds it, with everything written so far but
// what was not synced still at risk in a later Crash. The receiver stays dead.
// Unlike Crash it hands over the state rather than copying it, so neither Crash
// nor Restart may be called on the receiver afterwards.
func (c *CrashFS) Restart() *CrashFS {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.crashed = true
	return &CrashFS{root: c.root, pending: c.pending, locks: map[*crashNode]bool{}}
}

// tick counts an operation and reports whether the power fails during it.
func (c *CrashFS) tick() bool {
	c.ops++
	if c.ops == c.crashAt {
		c.crashed = true
	}
	return c.crashed
}

func crashPath(name string) string {
	name = filepath.Clean(name)
	name = name[len(filepath.VolumeName(name)):]
	return path.Clean("/" + filepath.ToSlash(name))
}

func (c *CrashFS) lookup(name string) (*crashNode, error) {
	n := c.root
	for _, part := range strings.Split(crashPath(name), "/") {
		if part == "" {
			continue
		}
		if !n.mode.IsDir() {
			return nil, syscall.ENOTDIR
		}
		if n = n.entries[part]; n == nil {
			return nil, fs.ErrNotExist
		}
	}
	return n, nil
}

// lookupParent resolves the directory that holds name, which need not exist.
func (c *CrashFS) lookupParent(name string) (crashName, error) {
	dir, base := path.Split(crashPath(name))
	if base == "" {
		return crashName{}, syscall.EINVAL
	}
	n, err := c.lookup(dir)
	if err != nil {
		return crashName{}, err
	}
	if !n.mode.IsDir() {
		return crashName{}, syscall.ENOTDIR
	}
	return crashName{n, base}, nil
}

// commit applies a directory operation to the live tree and records it as not
// yet durable.
func (c *CrashFS) commit(op *crashDirOp) {
	needs := map[crashName]bool{}
	var removedDir *crashNode
	for _, ch := range op.changes {
		needs[ch.crashName] = true
		if len(op.changes) == 1 && ch.target == nil {
			removedDir = ch.dir.entries[ch.name]
		}
	}
	if len(op.changes) == 2 {
		// A rename takes the file away from its old place, so the path to its
		// new place must survive with it. This also keeps directory renames
		// from forming a cycle when only some of them survive.
		for d := op.parent; d != c.root; d = d.parent {
			needs[crashName{d.parent, d.name}] = true
		}
	}
	for _, old := range c.pending {
		dep := false
		for _, ch := range old.changes {
			// Removing a directory implies everything moved out of it first.
			dep = dep || needs[ch.crashName] || ch.dir == removedDir
		}
		if dep {
			op.deps = append(op.deps, old)
		}
	}
	for _, ch := range op.changes {
		setEntry(ch.dir.entries, ch)
		if ch.target != nil && ch.target.mode.IsDir() {
			ch.target.parent, ch.target.name = ch.dir, ch.name
		}
	}
	c.pending = append(c.pending, op)
}

func (c *CrashFS) commitOne(at crashName, target *crashNode) {
	c.commit(&crashDirOp{parent: at.dir, changes: []crashChange{{at, target}}})
}

func (c *CrashFS) OpenFile(name string, flag int, perm fs.FileMode) (File, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	fail := func(err error) (File, error) {
		return nil, &fs.PathError{Op: "open", Path: name, Err: err}
	}
	if c.crashed {
		return fail(ErrCrashed)
	}
	n, err := c.lookup(name)
	switch {
	case err == nil && flag&(os.O_CREATE|os.O_EXCL) == os.O_CREATE|os.O_EXCL:
		return fail(fs.ErrExist)
	case err == nil && n.mode.IsDir():
		return fail(syscall.EISDIR)
	case err == nil && flag&os.O_TRUNC != 0 && len(n.data) > 0:
		off := c.tick()
		n.apply(crashDataOp{off: 0})
		if off {
			return fail(ErrCrashed)
		}
	case errors.Is(err, fs.ErrNotExist) && flag&os.O_CREATE != 0:
		at, err := c.lookupParent(name)
		if err != nil {
			return fail(err)
		}
		n = &crashNode{mode: perm.Perm()}
		off := c.tick()
		c.commitOne(at, n)
		if off {
			return fail(ErrCrashed)
		}
	case err != nil:
		return fail(err)
	}
	return &crashFile{fs: c, node: n, name: name, flag: flag}, nil
}

func (c *CrashFS) Remove(name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	fail := func(err error) error { return &fs.PathError{Op: "remove", Path: name, Err: err} }
	if c.crashed {
		return fail(ErrCrashed)
	}
	at, err := c.lookupParent(name)
	if err != nil {
		return fail(err)
	}
	n := at.dir.entries[at.name]
	if n == nil {
		return fail(fs.ErrNotExist)
	}
	if len(n.entries) > 0 {
		return fail(syscall.ENOTEMPTY)
	}
	off := c.tick()
	c.commitOne(at, nil)
	if off {
		return fail(ErrCrashed)
	}
	return nil
}

func (c *CrashFS) Rename(oldName, newName string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	fail := func(err error) error {
		return &os.LinkError{Op: "rename", Old: oldName, New: newName, Err: err}
	}
	if c.crashed {
		return fail(ErrCrashed)
	}
	from, err := c.lookupParent(oldName)
	if err != nil {
		return fail(err)
	}
	n := from.dir.entries[from.name]
	if n == nil {
		return fail(fs.ErrNotExist)
	}
	to, err := c.lookupParent(newName)
	if err != nil {
		return fail(err)
	}
	if old := to.dir.entries[to.name]; old == n {
		return nil // POSIX: both names already refer to the same file
	} else if old != nil && old.mode.IsDir() {
		return fail(fs.ErrExist)
	} else if old != nil && n.mode.IsDir() {
		return fail(syscall.ENOTDIR)
	}
	for d := to.dir; d != nil; d = d.parent {
		if d == n {
			return fail(syscall.EINVAL) // moving a directory into itself
		}
	}
	off := c.tick()
	c.commit(&crashDirOp{
		parent:  to.dir,
		changes: []crashChange{{from, nil}, {to, n}},
	})
	if off {
		return fail(ErrCrashed)
	}
	return nil
}

func (c *CrashFS) Link(oldName, newName string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	fail := func(err error) error {
		return &os.LinkError{Op: "link", Old: oldName, New: newName, Err: err}
	}
	if c.crashed {
		return fail(ErrCrashed)
	}
	n, err := c.lookup(oldName)
	if err != nil {
		return fail(err)
	}
	if n.mode.IsDir() {
		return fail(syscall.EPERM)
	}
	at, err := c.lookupParent(newName)
	if err != nil {
		return fail(err)
	}
	if at.dir.entries[at.name] != nil {
		return fail(fs.ErrExist)
	}
	off := c.tick()
	c.commitOne(at, n)
	if off {
		return fail(ErrCrashed)
	}
	return nil
}

func (c *CrashFS) MkdirAll(dir string, perm fs.FileMode) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	fail := func(err error) error { return &fs.PathError{Op: "mkdir", Path: dir, Err: err} }
	if c.crashed {
		return fail(ErrCrashed)
	}
	n := c.root
	for _, part := range strings.Split(crashPath(dir), "/") {
		if part == "" {
			continue
		}
		next := n.entries[part]
		if next == nil {
			next = newCrashDir(perm)
			off := c.tick()
			c.commitOne(crashName{n, part}, next)
			if off {
				return fail(ErrCrashed)
			}
		}
		if !next.mode.IsDir() {
			return fail(syscall.ENOTDIR)
		}
		n = next
	}
	return nil
}

func (c *CrashFS) ReadDir(dir string) ([]fs.DirEntry, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	fail := func(err error) ([]fs.DirEntry, error) {
		return nil, &fs.PathError{Op: "readdir", Path: dir, Err: err}
	}
	if c.crashed {
		return fail(ErrCrashed)
	}
	n, err := c.lookup(dir)
	if err != nil {
		return fail(err)
	}
	if !n.mode.IsDir() {
		return fail(syscall.ENOTDIR)
	}
	list := make([]fs.DirEntry, 0, len(n.entries))
	for _, name := range slices.Sorted(maps.Keys(n.entries)) {
		list = append(list, fs.FileInfoToDirEntry(n.entries[name].info(name)))
	}
	return list, nil
}

func (c *CrashFS) Stat(name string) (fs.FileInfo, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	err := ErrCrashed
	if !c.crashed {
		var n *crashNode
		if n, err = c.lookup(name); err == nil {
			return n.info(path.Base(crashPath(name))), nil
		}
	}
	return nil, &fs.PathError{Op: "stat", Path: name, Err: err}
}

func (c *CrashFS) SyncDir(dir string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	fail := func(err error) error { return &fs.PathError{Op: "syncdir", Path: dir, Err: err} }
	if c.crashed {
		return fail(ErrCrashed)
	}
	n, err := c.lookup(dir)
	if err != nil {
		return fail(err)
	}
	if !n.mode.IsDir() {
		return fail(syscall.ENOTDIR)
	}
	if c.tick() {
		return fail(ErrCrashed)
	}
	// Walk backwards so that dependencies, which are always older, are marked
	// before they are reached.
	keep := map[*crashDirOp]bool{}
	for _, op := range slices.Backward(c.pending) {
		if op.parent == n || keep[op] {
			keep[op] = true
			for _, dep := range op.deps {
				keep[dep] = true
			}
		}
	}
	var rest []*crashDirOp
	for _, op := range c.pending {
		if !keep[op] {
			rest = append(rest, op)
			continue
		}
		op.deps = nil // let go of history that is now durable
		for _, ch := range op.changes {
			setEntry(ch.dir.durable, ch)
		}
	}
	for _, op := range rest {
		op.deps = slices.DeleteFunc(op.deps, func(d *crashDirOp) bool { return keep[d] })
	}
	c.pending = rest
	return nil
}

func setEntry(entries map[string]*crashNode, ch crashChange) {
	if ch.target == nil {
		delete(entries, ch.name)
	} else {
		entries[ch.name] = ch.target
	}
}

// Lock creates name if needed and locks it. Like flock, the lock belongs to the
// file, not to its name. It dies with the power.
func (c *CrashFS) Lock(name string) (io.Closer, error) {
	f, err := c.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	n := f.(*crashFile).node
	c.mu.Lock()
	defer c.mu.Unlock()
	err = ErrCrashed
	if !c.crashed {
		if !c.locks[n] {
			c.locks[n] = true
			return &crashLock{fs: c, node: n, name: name}, nil
		}
		err = ErrLocked
	}
	return nil, &fs.PathError{Op: "lock", Path: name, Err: err}
}

type crashLock struct {
	fs     *CrashFS
	node   *crashNode
	name   string
	closed bool
}

func (l *crashLock) Close() error {
	l.fs.mu.Lock()
	defer l.fs.mu.Unlock()
	if l.fs.crashed {
		return &fs.PathError{Op: "unlock", Path: l.name, Err: ErrCrashed}
	}
	if l.closed {
		return &fs.PathError{Op: "unlock", Path: l.name, Err: fs.ErrClosed}
	}
	l.closed = true
	delete(l.fs.locks, l.node)
	return nil
}

type crashFile struct {
	fs     *CrashFS
	node   *crashNode
	name   string
	flag   int
	pos    int64
	closed bool
}

// begin locks the filesystem and checks that the handle is usable. The caller
// must unlock whatever the result.
func (f *crashFile) begin(op string) error {
	f.fs.mu.Lock()
	switch {
	case f.fs.crashed:
		return f.fail(op, ErrCrashed)
	case f.closed:
		return f.fail(op, fs.ErrClosed)
	}
	return nil
}

func (f *crashFile) fail(op string, err error) error {
	return &fs.PathError{Op: op, Path: f.name, Err: err}
}

func (f *crashFile) Name() string { return f.name }

func (f *crashFile) Read(p []byte) (int, error) {
	defer f.fs.mu.Unlock()
	if err := f.begin("read"); err != nil {
		return 0, err
	}
	n, err := f.readAt(p, f.pos)
	f.pos += int64(n)
	if n > 0 {
		err = nil
	}
	return n, err
}

func (f *crashFile) ReadAt(p []byte, off int64) (int, error) {
	defer f.fs.mu.Unlock()
	if err := f.begin("read"); err != nil {
		return 0, err
	}
	return f.readAt(p, off)
}

func (f *crashFile) readAt(p []byte, off int64) (int, error) {
	if f.flag&os.O_WRONLY != 0 {
		return 0, f.fail("read", syscall.EBADF)
	}
	if off < 0 {
		return 0, f.fail("read", syscall.EINVAL)
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= int64(len(f.node.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.node.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *crashFile) Write(p []byte) (int, error) {
	defer f.fs.mu.Unlock()
	if err := f.begin("write"); err != nil {
		return 0, err
	}
	if f.flag&(os.O_WRONLY|os.O_RDWR) == 0 {
		return 0, f.fail("write", syscall.EBADF)
	}
	if len(p) == 0 {
		return 0, nil
	}
	if f.flag&os.O_APPEND != 0 {
		f.pos = int64(len(f.node.data))
	}
	n, err := f.writeAt(p, f.pos)
	f.pos += int64(n)
	return n, err
}

func (f *crashFile) WriteAt(p []byte, off int64) (int, error) {
	defer f.fs.mu.Unlock()
	if err := f.begin("write"); err != nil {
		return 0, err
	}
	if f.flag&(os.O_WRONLY|os.O_RDWR) == 0 {
		return 0, f.fail("write", syscall.EBADF)
	}
	if off < 0 || f.flag&os.O_APPEND != 0 {
		return 0, f.fail("write", syscall.EINVAL)
	}
	if len(p) == 0 {
		return 0, nil
	}
	return f.writeAt(p, off)
}

func (f *crashFile) writeAt(p []byte, off int64) (int, error) {
	crashed := f.fs.tick()
	f.node.apply(crashDataOp{off: off, data: slices.Clone(p)})
	if crashed {
		return 0, f.fail("write", ErrCrashed)
	}
	return len(p), nil
}

func (f *crashFile) Truncate(size int64) error {
	defer f.fs.mu.Unlock()
	if err := f.begin("truncate"); err != nil {
		return err
	}
	if size < 0 || f.flag&(os.O_WRONLY|os.O_RDWR) == 0 {
		return f.fail("truncate", syscall.EINVAL)
	}
	off := f.fs.tick()
	f.node.apply(crashDataOp{off: size})
	if off {
		return f.fail("truncate", ErrCrashed)
	}
	return nil
}

func (f *crashFile) Sync() error { return f.sync(true) }

func (f *crashFile) SyncData() error { return f.sync(false) }

func (f *crashFile) sync(all bool) error {
	defer f.fs.mu.Unlock()
	if err := f.begin("sync"); err != nil {
		return err
	}
	if f.fs.tick() {
		return f.fail("sync", ErrCrashed)
	}
	for i, op := range f.node.pend {
		if !all && !slices.ContainsFunc(f.node.pend[i:], func(op crashDataOp) bool { return op.data != nil }) {
			f.node.pend = slices.Clone(f.node.pend[i:]) // only truncations
			return nil
		}
		f.node.synced = op.applyTo(f.node.synced)
	}
	f.node.pend = nil
	return nil
}

// loseWrites is a failed fsync on Linux: the pages that could not be written can
// still be read, but count as clean, so that later syncs succeed without them.
// Only writing them again makes them durable.
func (f *crashFile) loseWrites() {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if !f.fs.crashed {
		f.node.pend = slices.DeleteFunc(f.node.pend, func(op crashDataOp) bool { return op.data != nil })
	}
}

func (f *crashFile) Stat() (fs.FileInfo, error) {
	defer f.fs.mu.Unlock()
	if err := f.begin("stat"); err != nil {
		return nil, err
	}
	return f.node.info(path.Base(crashPath(f.name))), nil
}

func (f *crashFile) Close() error {
	defer f.fs.mu.Unlock()
	if err := f.begin("close"); err != nil {
		return err
	}
	f.closed = true
	return nil
}

type crashInfo struct {
	name string
	size int64
	mode fs.FileMode
}

func (n *crashNode) info(name string) fs.FileInfo {
	return crashInfo{name: name, size: int64(len(n.data)), mode: n.mode}
}

func (i crashInfo) Name() string       { return i.name }
func (i crashInfo) Size() int64        { return i.size }
func (i crashInfo) Mode() fs.FileMode  { return i.mode }
func (i crashInfo) ModTime() time.Time { return time.Time{} }
func (i crashInfo) IsDir() bool        { return i.mode.IsDir() }
func (i crashInfo) Sys() any           { return nil }

func (n *crashNode) apply(op crashDataOp) {
	n.data = op.applyTo(n.data)
	n.pend = append(n.pend, op)
}

// sizeAfter returns the length of a file of the given length after op.
func (op crashDataOp) sizeAfter(size int64) int64 {
	if op.data == nil {
		return op.off
	}
	return max(size, op.off+int64(len(op.data)))
}

func (op crashDataOp) applyTo(buf []byte) []byte {
	size := int64(len(buf))
	if end := op.sizeAfter(size); end > size {
		buf = append(buf, make([]byte, end-size)...)
	} else {
		buf = buf[:end]
	}
	if op.data != nil {
		copy(buf[op.off:], op.data)
	}
	return buf
}

// reboot builds the surviving filesystem. A nil rng keeps only what is durable.
func (c *CrashFS) reboot(rng *rand.Rand) *CrashFS {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.crashed = true

	names := map[*crashNode]map[string]*crashNode{}
	if rng != nil {
		for _, op := range pickDirOps(c.pending, rng) {
			for _, ch := range op.changes {
				if names[ch.dir] == nil {
					names[ch.dir] = maps.Clone(ch.dir.durable)
				}
				setEntry(names[ch.dir], ch)
			}
		}
	}

	copies := map[*crashNode]*crashNode{} // keeps hard links linked
	var clone func(n *crashNode) *crashNode
	clone = func(n *crashNode) *crashNode {
		if dup := copies[n]; dup != nil {
			return dup
		}
		if !n.mode.IsDir() {
			data := n.survivingData(rng)
			dup := &crashNode{mode: n.mode, data: data, synced: slices.Clone(data)}
			copies[n] = dup
			return dup
		}
		dup := newCrashDir(n.mode)
		copies[n] = dup
		from := names[n]
		if from == nil {
			from = n.durable
		}
		// Sorted, so that rng is consumed in a reproducible order.
		for _, name := range slices.Sorted(maps.Keys(from)) {
			child := clone(from[name])
			if child.mode.IsDir() {
				child.parent, child.name = dup, name
			}
			dup.entries[name] = child
			dup.durable[name] = child
		}
		return dup
	}
	return &CrashFS{root: clone(c.root), locks: map[*crashNode]bool{}}
}

// pickDirOps chooses which unsynced directory operations reached the disk. The
// extremes and a plain prefix get their own cases because independent coin
// flips would almost never produce them.
func pickDirOps(ops []*crashDirOp, rng *rand.Rand) []*crashDirOp {
	switch rng.Intn(4) {
	case 0:
		return nil
	case 1:
		return ops
	case 2:
		return ops[:rng.Intn(len(ops)+1)]
	}
	kept := map[*crashDirOp]bool{}
	var list []*crashDirOp
	for _, op := range ops {
		lost := func(dep *crashDirOp) bool { return !kept[dep] }
		if rng.Intn(2) == 0 && !slices.ContainsFunc(op.deps, lost) {
			kept[op] = true
			list = append(list, op)
		}
	}
	return list
}

// survivingData returns what is left of a file's contents.
func (n *crashNode) survivingData(rng *rand.Rand) []byte {
	if rng == nil || len(n.pend) == 0 {
		return slices.Clone(n.synced)
	}
	switch rng.Intn(4) {
	case 0:
		return slices.Clone(n.synced)
	case 1:
		return slices.Clone(n.data)
	case 2:
		return n.tornPrefix(rng)
	default:
		return n.mixedPages(rng)
	}
}

// tornPrefix keeps some whole operations and part of the next write. If that
// write was growing the file, the new size may have been recorded without the
// data, leaving zeros or whatever was on the disk before.
func (n *crashNode) tornPrefix(rng *rand.Rand) []byte {
	buf := slices.Clone(n.synced)
	k := rng.Intn(len(n.pend))
	for _, op := range n.pend[:k] {
		buf = op.applyTo(buf)
	}
	op := n.pend[k]
	if op.data == nil {
		return buf // a truncation is atomic
	}
	end := op.sizeAfter(int64(len(buf)))
	if cut := rng.Intn(len(op.data) + 1); cut > 0 {
		buf = crashDataOp{off: op.off, data: op.data[:cut]}.applyTo(buf)
	}
	switch rng.Intn(3) {
	case 1:
		buf = append(buf, make([]byte, end-int64(len(buf)))...)
	case 2:
		tail := make([]byte, end-int64(len(buf)))
		rng.Read(tail)
		buf = append(buf, tail...)
	}
	return buf
}

// mixedPages lets each page reach the disk independently. A page is written
// back whole, so what survives of it is its content at one moment: a later
// write to a page never survives without the earlier ones to the same page.
// The size is metadata and comes from a moment of its own.
//
// Time t means "after the first t unsynced operations".
func (n *crashNode) mixedPages(rng *rand.Rand) []byte {
	last := len(n.pend)
	pick := func(lo, hi int) int {
		switch rng.Intn(3) {
		case 0:
			return lo
		case 1:
			return hi
		default:
			return lo + rng.Intn(hi-lo+1)
		}
	}
	sizeTime := pick(0, last)
	size, end := int64(len(n.synced)), int64(len(n.synced))
	type cut struct {
		time int
		size int64
	}
	var cuts []cut
	for i, op := range n.pend {
		next := op.sizeAfter(end)
		if next < end {
			cuts = append(cuts, cut{i + 1, next})
		}
		end = next
		if i+1 == sizeTime {
			size = end
		}
	}

	pagesAt := make([][]int64, last+1)
	for start := int64(0); start < size; start += crashPageSize {
		lo, hi := 0, last
		for _, ct := range cuts {
			if ct.time <= sizeTime && ct.size < start+crashPageSize {
				lo = ct.time // the truncation is on disk, so older content is gone
			}
			if ct.time > sizeTime && ct.size <= start {
				hi = min(hi, ct.time-1) // later content went to a new, unreferenced block
			}
		}
		t := pick(lo, hi)
		pagesAt[t] = append(pagesAt[t], start)
	}

	out := make([]byte, size)
	buf := slices.Clone(n.synced)
	for t, pages := range pagesAt {
		if t > 0 {
			buf = n.pend[t-1].applyTo(buf)
		}
		for _, start := range pages {
			page := out[start:min(start+crashPageSize, size)]
			have := 0
			if start < int64(len(buf)) {
				have = copy(page, buf[start:])
			}
			if rng.Intn(2) == 0 {
				rng.Read(page[have:]) // size recorded, data never written
			}
		}
	}
	return out
}
