package engine

import (
	"bufio"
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
)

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
	num  uint64
	size int64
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
		segs = append(segs, segment{num, info.Size()})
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
type wal struct {
	fs   vfs.FS
	base string
	id   uint64 // of the database
	num  uint64
	size atomic.Int64

	mu    sync.Mutex // held while syncing or replacing file
	file  vfs.File
	lost  error      // of the first sync that failed; guarded by mu
	dirty atomic.Bool
	syncs atomic.Uint64
}

// createSegment makes an empty segment durable. If that fails it is removed
// again; if even that cannot be made durable the error is fatal, because
// recovery only accepts a torn tail in the newest segment and a leftover would
// demote the one still being appended to.
//
// A file that is already there is not ours, or it would have been found at open.
func createSegment(fsys vfs.FS, base string, num, id uint64) (vfs.File, error) {
	name := segmentName(base, num)
	f, err := fsys.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_RDWR|os.O_APPEND, 0o600)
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
	n, err := w.file.Write(buf)
	if err == nil && n < len(buf) {
		err = io.ErrShortWrite
	}
	if err != nil {
		err = fmt.Errorf("append to WAL: %w", err)
		if undo := w.file.Truncate(size); undo != nil {
			return fatalError{fmt.Errorf("%w; rolling back: %w", err, undo)}
		}
		// The next sync, at the latest the one in rotate, has to make the
		// truncation durable too. Set after it, or a concurrent sync could take
		// the mark and miss the truncation.
		w.dirty.Store(true)
		return err
	}
	w.size.Store(size + int64(n))
	w.dirty.Store(true)
	return nil
}

// probe checks that the segment can take size bytes, and removes them again. A
// crash in between leaves a tail that recovery sets aside.
func (w *wal) probe(size int) error {
	var err error
	for zeros := make([]byte, probeSize); size > 0 && err == nil; size -= len(zeros) {
		_, err = w.file.Write(zeros[:min(size, len(zeros))])
	}
	undo := w.file.Truncate(w.size.Load())
	w.dirty.Store(true) // as in append
	if undo != nil {
		return fatalError{fmt.Errorf("rolling back a test of the WAL: %w", undo)}
	}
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
	if err := w.file.Sync(); err != nil {
		w.lost = fatalError{fmt.Errorf("sync WAL: %w", err)}
	}
	return w.lost
}

// rotate starts the next segment. The current one is synced first in every
// sync mode, so that only the newest segment can ever have a torn tail.
func (w *wal) rotate() error {
	w.mu.Lock()
	defer w.mu.Unlock()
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
	w.size.Store(walHeaderSize)
	return nil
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

// setAsideTail copies the bytes of a segment from offset on to a
// .corrupt-<nanos> file and then cuts them off, so that appending can resume.
func setAsideTail(fsys vfs.FS, name string, offset, nanos int64) (saved string, err error) {
	src, err := fsys.OpenFile(name, os.O_RDWR, 0)
	if err != nil {
		return "", err
	}
	defer src.Close()
	info, err := src.Stat()
	if err != nil {
		return "", err
	}
	if info.Size() > offset {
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
			return "", err
		}
		_, err = io.Copy(dst, io.NewSectionReader(src, offset, info.Size()-offset))
		if err == nil {
			err = dst.Sync()
		}
		if err = errors.Join(err, dst.Close()); err == nil {
			err = fsys.SyncDir(filepath.Dir(name))
		}
		if err != nil {
			fsys.Remove(saved)
			return "", err
		}
		if err := src.Truncate(offset); err != nil {
			return "", err
		}
	}
	return saved, src.Sync()
}
