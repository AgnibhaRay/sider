package engine

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

// A segment starts with a header: magic | database id(u64) | crc(u32) over both.
const (
	walMagic      = "SIDRWAL1"
	walHeaderSize = int64(len(walMagic) + 8 + 4)

	// probeSize is how much room the WAL must have for writes to count as
	// working again after one has failed.
	probeSize = 64 << 10

	// The segment being appended to is kept longer than its contents, by as much
	// as it holds within these limits.
	minReserve = 4 << 10
	maxReserve = 256 << 10
)

// zeros is what space is reserved with.
var zeros [maxReserve]byte

func walHeader(id uint64) []byte {
	return appendCRC(le.AppendUint64([]byte(walMagic), id), 0)
}

func decodeWALHeader(raw []byte) (id uint64, ok bool) {
	b, ok := checkCRC(raw)
	if !ok || int64(len(raw)) != walHeaderSize || string(b[:len(walMagic)]) != walMagic {
		return 0, false
	}
	return le.Uint64(b[len(walMagic):]), true
}

// checkOwner fails if any of the segments belongs to a database other than id.
// It leaves headers that are cut short or damaged to replay.
func checkOwner(fsys vfs.FS, base string, segs []segment, id uint64) error {
	for _, s := range segs {
		if s.size < walHeaderSize {
			continue
		}
		name := segmentName(base, s.num)
		f, err := fsys.OpenFile(name, os.O_RDONLY, 0)
		if err != nil {
			return fmt.Errorf("sider: open WAL: %w", err)
		}
		header := make([]byte, walHeaderSize)
		_, err = io.ReadFull(f, header)
		f.Close()
		if err != nil {
			return fmt.Errorf("sider: read WAL %s: %w", name, err)
		}
		if owner, ok := decodeWALHeader(header); ok && owner != id {
			return corruptf("%s is the log of another database; use another WAL path, "+
				"or move the old log away if that database is gone", name)
		}
	}
	return nil
}

// fatalError marks a failure after which the WAL can no longer be trusted to
// accept writes.
type fatalError struct{ error }

func (e fatalError) Unwrap() error { return e.error }

type segment struct {
	num   uint64
	size  int64
	after uint64 // the sequence before its first
	// unreadable means that it cannot be used to find records in, nor can those
	// before it.
	unreadable bool
}

func segmentName(base string, num uint64) string { return fmt.Sprintf("%s.%06d", base, num) }

// parseNumber accepts exactly what %06d prints.
func parseNumber(s string) (uint64, bool) {
	n, err := strconv.ParseUint(s, 10, 64)
	return n, err == nil && n > 0 && fmt.Sprintf("%06d", n) == s
}

// listSegments returns the WAL segments on disk in ascending order.
func listSegments(fsys vfs.FS, base string) ([]segment, error) {
	entries, err := fsys.ReadDir(filepath.Dir(base))
	if err != nil {
		return nil, err
	}
	var segs []segment
	for _, e := range entries {
		suffix, ok := strings.CutPrefix(e.Name(), filepath.Base(base)+".")
		if !ok {
			continue
		}
		num, ok := parseNumber(suffix)
		if !ok {
			continue
		}
		info, err := fsys.Stat(segmentName(base, num))
		if err != nil {
			return nil, err
		}
		segs = append(segs, segment{num: num, size: info.Size()})
	}
	slices.SortFunc(segs, func(a, b segment) int {
		if a.num < b.num {
			return -1
		}
		return 1
	})
	return segs, nil
}

// wal is the segment being appended to. Only the write leader appends and
// rotates; sync may also be called by the interval syncer.
//
// A file that grows with every write makes every sync wait for the filesystem to
// record the new length too, which takes several times as long as writing the
// data. So zeros are written ahead of the records, which then overwrite them. A
// record cannot start with zeros, so after a crash they mark the end. No segment
// has them once there is a newer one, nor after Close.
type wal struct {
	fs   vfs.FS
	base string
	id   uint64 // of the database
	num  uint64
	size atomic.Int64 // of the contents
	end  int64        // of the file; only zeros in between
	full bool         // there was no room to reserve

	mu     sync.Mutex // held while syncing or replacing file
	file   vfs.File
	lost   error       // of the first sync that failed; guarded by mu
	dirty  atomic.Bool // there is something to sync
	shrunk atomic.Bool // there is a truncation to sync; set before dirty
	syncs  atomic.Uint64

	// How far readers of the log may go: what is before is on disk, or with
	// SyncNever as good as it gets.
	readMu   sync.Mutex
	readable logPosition
	advanced chan struct{} // closed when readable changes; nil if nobody waits
}

// logPosition is a place between two records.
type logPosition struct {
	segment uint64
	offset  int64
}

// publish lets readers read up to offset in the current segment, if they may not go
// further already.
func (w *wal) publish(offset int64) {
	w.readMu.Lock()
	if w.readable.segment == w.num {
		offset = max(offset, w.readable.offset)
	}
	w.readable = logPosition{w.num, offset}
	if w.advanced != nil {
		close(w.advanced)
		w.advanced = nil
	}
	w.readMu.Unlock()
}

// readEnd returns how far the log can be read, and a channel that is closed when that
// changes.
func (w *wal) readEnd() (logPosition, <-chan struct{}) {
	w.readMu.Lock()
	defer w.readMu.Unlock()
	if w.advanced == nil {
		w.advanced = make(chan struct{})
	}
	return w.readable, w.advanced
}

// createSegment makes an empty segment durable. If that fails it is removed
// again; if even that cannot be made durable the error is fatal, because
// recovery only accepts a torn tail in the newest segment and a leftover would
// demote the one still being appended to.
//
// A file that is already there is not ours, or it would have been found at open.
func createSegment(fsys vfs.FS, base string, num, id uint64) (vfs.File, error) {
	name := segmentName(base, num)
	f, err := fsys.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err == nil {
		if _, err = f.Write(walHeader(id)); err == nil {
			err = f.Sync()
		}
		if err == nil {
			err = fsys.SyncDir(filepath.Dir(name))
		}
		if err == nil {
			return f, nil
		}
		f.Close()
	}
	err = fmt.Errorf("create WAL segment: %w", err)
	if errors.Is(err, fs.ErrExist) {
		return nil, err
	}
	undo := fsys.Remove(name)
	if errors.Is(undo, fs.ErrNotExist) {
		return nil, err // never created
	}
	if undo == nil {
		undo = fsys.SyncDir(filepath.Dir(name))
	}
	if undo != nil {
		return nil, fatalError{fmt.Errorf("%w; removing it: %w", err, undo)}
	}
	return nil, err
}

// append writes buf, or leaves the segment as it was.
func (w *wal) append(buf []byte) error {
	size := w.size.Load()
	n, err := w.file.WriteAt(buf, size)
	if err == nil && n < len(buf) {
		err = io.ErrShortWrite
	}
	if err != nil {
		err = fmt.Errorf("append to WAL: %w", err)
		if undo := w.trim(); undo != nil {
			return fatalError{fmt.Errorf("%w; rolling back: %w", err, undo)}
		}
		return err
	}
	size += int64(n)
	w.size.Store(size)
	if size > w.end {
		w.end = size
		w.reserve()
	}
	w.dirty.Store(true)
	return nil
}

// trim cuts off what follows the contents.
func (w *wal) trim() error {
	size := w.size.Load()
	if err := w.file.Truncate(size); err != nil {
		return err
	}
	w.end = size
	// The next sync, at the latest the one in rotate, has to make the truncation
	// durable too. Set after it, or a concurrent sync could take the marks and
	// miss the truncation.
	w.shrunk.Store(true)
	w.dirty.Store(true)
	return nil
}

// reserve makes the file longer. If that fails, writes merely stay slower.
func (w *wal) reserve() {
	if w.full {
		return
	}
	ahead := min(max(w.end, minReserve), maxReserve)
	if n, err := w.file.WriteAt(zeros[:ahead], w.end); err != nil || n < int(ahead) {
		// The disk is full. What little there is should go to real data.
		w.full = true
		w.end += int64(n)
		w.trim()
		return
	}
	w.end += ahead
}

// probe checks that the segment can grow by size bytes, and removes them again.
func (w *wal) probe(size int) error {
	var err error
	for end := w.end; size > 0 && err == nil; size -= probeSize {
		var n int
		n, err = w.file.WriteAt(zeros[:min(size, probeSize)], end)
		end += int64(n)
	}
	if undo := w.trim(); undo != nil {
		return fatalError{fmt.Errorf("rolling back a test of the WAL: %w", undo)}
	}
	w.full = w.full && err != nil
	return err
}

// sync makes everything appended before the call durable.
func (w *wal) sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.syncLocked()
}

// syncLocked fails for good once it has failed. The kernel may have dropped what
// it could not write, and a later sync would report success without it.
func (w *wal) syncLocked() error {
	if w.lost != nil {
		return w.lost
	}
	if !w.dirty.Swap(false) {
		return nil
	}
	w.syncs.Add(1)
	size := w.size.Load()
	sync := w.file.SyncData
	if w.shrunk.Swap(false) {
		sync = w.file.Sync
	}
	if err := sync(); err != nil {
		w.lost = fatalError{fmt.Errorf("sync WAL: %w", err)}
		return w.lost
	}
	w.publish(size)
	return nil
}

// rotate starts the next segment. The current one is synced first in every
// sync mode, so that only the newest segment can ever have a torn tail.
func (w *wal) rotate() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.end > w.size.Load() {
		if err := w.trim(); err != nil {
			return fmt.Errorf("finish WAL segment: %w", err)
		}
	}
	if err := w.syncLocked(); err != nil {
		return err
	}
	f, err := createSegment(w.fs, w.base, w.num+1, w.id)
	if err != nil {
		return err
	}
	w.file.Close() // synced; nothing left to lose
	w.file = f
	w.num++
	w.start(walHeaderSize)
	return nil
}

// start sets the size of a file that has just been opened, all of it synced.
func (w *wal) start(size int64) {
	w.size.Store(size)
	w.end, w.full = size, false
	w.publish(size)
}

// readSegment calls fn for each valid record from the start of a segment and
// returns the offset where validity ends, which equals size if the whole
// segment is good. An error means the file could not be read, or came from fn.
func readSegment(f io.Reader, size int64, fn func(firstSeq uint64, ops []op) error) (valid int64, err error) {
	if size < walHeaderSize {
		return 0, nil
	}
	r := bufio.NewReaderSize(f, 256<<10)
	first := make([]byte, walHeaderSize)
	if _, err := io.ReadFull(r, first); err != nil {
		return 0, err
	}
	if _, ok := decodeWALHeader(first); !ok {
		return 0, nil
	}
	var header [recordHeaderSize]byte
	valid = walHeaderSize
	var buf []byte
	var ops []op
	for size-valid >= recordHeaderSize {
		if _, err := io.ReadFull(r, header[:]); err != nil {
			return valid, err
		}
		length := int64(le.Uint32(header[4:]))
		if length < payloadHeaderSize || length > size-valid-recordHeaderSize {
			return valid, nil
		}
		if int64(cap(buf)) < length {
			buf = make([]byte, length)
		}
		buf = buf[:length]
		if _, err := io.ReadFull(r, buf); err != nil {
			return valid, err
		}
		crc := crc32.Update(crc32.Checksum(header[4:], castagnoli), castagnoli, buf)
		if crc != le.Uint32(header[:]) {
			return valid, nil
		}
		firstSeq, decoded, err := decodePayload(buf, ops[:0])
		if err != nil {
			return valid, nil
		}
		ops = decoded
		if err := fn(firstSeq, ops); err != nil {
			return valid, err
		}
		valid += recordHeaderSize + length
	}
	return valid, nil
}

// cutTail removes the bytes of a segment from offset on, so that appending can
// resume. Zeros at the end are the space that was reserved. Whatever is before
// them is first copied to a .corrupt-<nanos> file.
func cutTail(fsys vfs.FS, name string, offset, nanos int64) (damaged int64, saved string, err error) {
	src, err := fsys.OpenFile(name, os.O_RDWR, 0)
	if err != nil {
		return 0, "", err
	}
	defer src.Close()
	info, err := src.Stat()
	if err != nil {
		return 0, "", err
	}
	end, err := trimZeros(src, offset, info.Size())
	if err != nil {
		return 0, "", err
	}
	if end > offset {
		var dst vfs.File
		for {
			saved = fmt.Sprintf("%s.corrupt-%d", name, nanos)
			dst, err = fsys.OpenFile(saved, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
			if !errors.Is(err, fs.ErrExist) {
				break
			}
			nanos++
		}
		if err != nil {
			return 0, "", err
		}
		_, err = io.Copy(dst, io.NewSectionReader(src, offset, end-offset))
		if err == nil {
			err = dst.Sync()
		}
		if err = errors.Join(err, dst.Close()); err == nil {
			err = fsys.SyncDir(filepath.Dir(name))
		}
		if err != nil {
			fsys.Remove(saved)
			return 0, "", err
		}
	}
	if err := src.Truncate(offset); err != nil {
		return 0, "", err
	}
	return end - offset, saved, src.Sync()
}

// trimZeros returns the end of what is not zero in a part of a file.
func trimZeros(f io.ReaderAt, start, end int64) (int64, error) {
	for buf := make([]byte, 64<<10); end > start; {
		part := buf[:min(int64(len(buf)), end-start)]
		if n, err := f.ReadAt(part, end-int64(len(part))); n < len(part) {
			return 0, err
		}
		rest := bytes.TrimRight(part, "\x00")
		end -= int64(len(part) - len(rest))
		if len(rest) > 0 {
			break
		}
	}
	return end, nil
}
