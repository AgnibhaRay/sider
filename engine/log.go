package engine

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"math"
	"os"

	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

// logChunk is about how much Next returns at once.
const logChunk = 1 << 20

// LogReader reads the records of the log in order, as they are on disk. It is for
// one goroutine. Apply takes what it returns.
type LogReader struct {
	db   *DB
	seq  uint64 // of the last operation returned
	pos  logPosition
	file vfs.File // the segment at pos
	buf  []byte

	// Guarded by db.mu.
	held  uint64 // the oldest segment that has to stay; MaxUint64 for none
	stale bool   // Install has replaced the database
}

// ReadLog returns a reader of everything written after sequence after, at which a
// write must have ended. It returns ErrLogGone if there is no such place in what is
// left of the log and on disk. While it is open the log is kept from where it reads,
// up to the limit given to KeepLog; see also Release.
func (db *DB) ReadLog(after uint64) (*LogReader, error) {
	r, err := db.holdLog()
	if err != nil {
		return nil, err
	}
	if err := r.seek(after); err != nil {
		r.Close()
		return nil, err
	}
	return r, nil
}

// Snapshot is Checkpoint that also returns a reader of everything after it.
func (db *DB) Snapshot(ctx context.Context, dir string) (*LogReader, error) {
	r, err := db.holdLog()
	if err != nil {
		return nil, err
	}
	seq, err := db.checkpoint(ctx, dir)
	if err == nil {
		err = r.seek(seq)
	}
	if err != nil {
		r.Close()
		return nil, err
	}
	return r, nil
}

// holdLog returns a reader that is nowhere yet and keeps all there is.
func (db *DB) holdLog() (*LogReader, error) {
	if err := db.pollClosing(); err != nil {
		return nil, err
	}
	r := &LogReader{db: db}
	db.mu.Lock()
	db.readers[r] = struct{}{}
	db.mu.Unlock()
	return r, nil
}

// Close may not be called during Next.
func (r *LogReader) Close() {
	r.db.mu.Lock()
	delete(r.db.readers, r)
	r.db.mu.Unlock()
	if r.file != nil {
		r.file.Close()
		r.file = nil
	}
}

// Release stops keeping the log for this reader. If it falls behind by more than
// Options.KeepLogBytes, Next will return ErrLogGone.
func (r *LogReader) Release() {
	r.db.mu.Lock()
	r.held = math.MaxUint64
	r.db.mu.Unlock()
}

// Sequence returns the sequence number of the last operation that Next returned.
func (r *LogReader) Sequence() uint64 { return r.seq }

// moved lets go of the segments before pos.
func (r *LogReader) moved() (stale bool) {
	r.db.mu.Lock()
	defer r.db.mu.Unlock()
	if r.held != math.MaxUint64 {
		r.held = r.pos.segment
	}
	return r.stale
}

func (r *LogReader) open(segment uint64) error {
	if r.file != nil {
		r.file.Close()
		r.file = nil
	}
	f, err := r.db.fs.OpenFile(segmentName(r.db.opts.WALPath, segment), os.O_RDONLY, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return ErrLogGone
	}
	if err != nil {
		return fmt.Errorf("sider: read WAL: %w", err)
	}
	r.file, r.pos = f, logPosition{segment, walHeaderSize}
	return nil
}

// limit returns how far the open segment can be read, whether that is final, and
// what to wait for otherwise.
func (r *LogReader) limit() (offset int64, final bool, advanced <-chan struct{}, err error) {
	end, advanced := r.db.wal.readEnd()
	if end.segment == r.pos.segment {
		return end.offset, false, advanced, nil
	}
	info, err := r.file.Stat()
	if err != nil {
		return 0, false, nil, fmt.Errorf("sider: read WAL: %w", err)
	}
	return info.Size(), true, nil, nil
}

// seek finds the end of the write with sequence after.
func (r *LogReader) seek(after uint64) error {
	r.db.mu.Lock()
	start := r.db.segment
	for i := len(r.db.oldSegments) - 1; start.after > after && i >= 0 && !start.unreadable; i-- {
		start = r.db.oldSegments[i]
	}
	r.db.mu.Unlock()
	if start.after > after || start.unreadable {
		return ErrLogGone
	}

	if err := r.open(start.num); err != nil {
		return err
	}
	limit, _, _, err := r.limit()
	if err != nil {
		return err
	}
	in := bufio.NewReaderSize(io.NewSectionReader(r.file, r.pos.offset, limit-r.pos.offset), 256<<10)
	for r.seq = start.after; r.seq < after; {
		if r.pos.offset == limit {
			return ErrLogGone // after is ahead of the log
		}
		var head [recordHeaderSize + payloadHeaderSize]byte
		if _, err := io.ReadFull(in, head[:]); err != nil {
			return fmt.Errorf("sider: read WAL: %w", err)
		}
		size, err := r.recordAt(head[:], limit)
		if err != nil {
			return err
		}
		if _, err := in.Discard(int(size) - len(head)); err != nil {
			return fmt.Errorf("sider: read WAL: %w", err)
		}
		r.seq += uint64(le.Uint32(head[recordHeaderSize+8:]))
		r.pos.offset += size
	}
	if r.seq > after {
		return ErrLogGone // in the middle of a write
	}
	r.moved()
	return nil
}

// recordAt checks the start of the record at pos and returns its size.
func (r *LogReader) recordAt(head []byte, limit int64) (int64, error) {
	size := recordHeaderSize + int64(le.Uint32(head[4:]))
	if size < recordHeaderSize+payloadHeaderSize || size > limit-r.pos.offset || le.Uint64(head[recordHeaderSize:]) != r.seq+1 {
		return 0, corruptf("%s: bad record at offset %d", r.file.Name(), r.pos.offset)
	}
	return size, nil
}

// Next waits for more of the log and returns one or more whole records, each
// checked. They are durable to the degree that Options.Sync promises. The result is
// valid until the next call. After an error the reader is of no further use, unless
// it is that of ctx.
func (r *LogReader) Next(ctx context.Context) ([]byte, error) {
	for {
		if r.moved() {
			return nil, ErrLogGone
		}
		limit, final, advanced, err := r.limit()
		if err != nil {
			return nil, err
		}
		if r.pos.offset < limit {
			records, err := r.read(limit)
			if err != nil {
				r.giveUp()
			}
			return records, err
		}
		if final {
			if err := r.open(r.pos.segment + 1); err != nil {
				return nil, err
			}
			continue
		}
		select {
		case <-advanced:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-r.db.closing:
			return nil, ErrClosed
		}
	}
}

// Check returns ErrLogGone if Next will, because what follows is not there any more.
func (r *LogReader) Check() error {
	r.db.mu.Lock()
	defer r.db.mu.Unlock()
	oldest := r.db.segment.num
	if len(r.db.oldSegments) > 0 {
		oldest = r.db.oldSegments[0].num
	}
	if r.stale || oldest > r.pos.segment+1 { // the one it reads is open
		return ErrLogGone
	}
	return nil
}

// giveUp notes that the segment at pos cannot be read. Otherwise ReadLog would find
// the same place again, and end in the same error, for as long as it is kept.
func (r *LogReader) giveUp() {
	r.db.mu.Lock()
	defer r.db.mu.Unlock()
	if r.db.segment.num == r.pos.segment {
		r.db.segment.unreadable = true
	}
	for i := range r.db.oldSegments {
		if s := &r.db.oldSegments[i]; s.num == r.pos.segment {
			s.unreadable = true
		}
	}
}

// read returns the records at pos, up to limit.
func (r *LogReader) read(limit int64) ([]byte, error) {
	want := min(limit-r.pos.offset, logChunk)
	for {
		if int64(cap(r.buf)) < want || cap(r.buf) > 4*logChunk && want <= logChunk {
			r.buf = make([]byte, max(want, 64<<10))
		}
		buf := r.buf[:want]
		if n, err := r.file.ReadAt(buf, r.pos.offset); n < len(buf) {
			return nil, fmt.Errorf("sider: read WAL: %w", err)
		}
		done := int64(0)
		for want-done >= recordHeaderSize+payloadHeaderSize {
			head := buf[done:]
			size, err := r.recordAt(head, limit)
			if err != nil {
				return nil, err
			}
			if size > want-done {
				if done == 0 {
					want = size // it alone is larger than a chunk
				}
				break
			}
			if crc32.Checksum(head[4:size], castagnoli) != le.Uint32(head) {
				return nil, corruptf("%s: bad record at offset %d", r.file.Name(), r.pos.offset)
			}
			r.seq += uint64(le.Uint32(head[recordHeaderSize+8:]))
			r.pos.offset += size
			done += size
		}
		if done > 0 {
			return buf[:done], nil
		}
		if want == int64(len(buf)) {
			return nil, corruptf("%s: bad record at offset %d", r.file.Name(), r.pos.offset)
		}
	}
}

// findLogStarts fills in what comes before each segment that was found at open.
func (db *DB) findLogStarts() {
	db.segment = segment{num: db.wal.num, after: db.lastSeq}
	if first, ok := db.firstSequence(db.segment.num, db.wal.size.Load()); ok && first > 0 {
		db.segment.after = first - 1
	}
	next := db.segment
	for i := len(db.oldSegments) - 1; i >= 0; i-- {
		s := &db.oldSegments[i]
		first, ok := db.firstSequence(s.num, s.size)
		s.after = next.after
		if first > 0 {
			s.after = first - 1
		}
		if !ok || s.num+1 != next.num || s.after > next.after {
			s.unreadable = true
			return
		}
		next = *s
	}
}

// firstSequence returns the sequence that a segment starts with, 0 if it is empty.
func (db *DB) firstSequence(num uint64, size int64) (first uint64, ok bool) {
	if size == walHeaderSize {
		return 0, true
	}
	f, err := db.fs.OpenFile(segmentName(db.opts.WALPath, num), os.O_RDONLY, 0)
	if err != nil {
		return 0, false
	}
	defer f.Close()
	var b [8]byte
	if _, err := f.ReadAt(b[:], walHeaderSize+recordHeaderSize); err != nil {
		return 0, false
	}
	first = le.Uint64(b[:])
	return first, first > 0
}
