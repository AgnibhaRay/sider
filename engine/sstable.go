package engine

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

// A table is a sequence of blocks, an index, a Bloom filter and a footer. The
// blocks, the index and the filter each end with a CRC-32C of their contents.
//
//	entry:  flags(u8) | key length(uvarint) | value length(uvarint) |
//	        expiry(i64, if flagHasExpiry) | key | value
//	index:  per block: first key length(u32) | first key | offset(u64) | length(u32)
//	footer: index offset, index length, filter offset, filter length, entries,
//	        volatile entries (u64 each) | crc(u32) | magic
//
// Volatile entries are those a full compaction may be able to drop: tombstones
// and entries with an expiry.
const (
	tableMagic     = "SIDRSST1"
	footerSize     = 6*8 + 4 + len(tableMagic)
	blockSize      = 16 << 10
	crcSize        = 4
	maxPooledBlock = 1 << 20

	flagTombstone = 1
	flagHasExpiry = 2
)

func tableName(dir string, num uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%06d.sst", num))
}

func corruptf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrCorrupt, fmt.Sprintf(format, args...))
}

func appendCRC(b []byte, from int) []byte {
	return le.AppendUint32(b, crc32.Checksum(b[from:], castagnoli))
}

// checkCRC verifies and strips a trailing CRC.
func checkCRC(b []byte) ([]byte, bool) {
	if len(b) < crcSize {
		return nil, false
	}
	body := b[:len(b)-crcSize]
	return body, crc32.Checksum(body, castagnoli) == le.Uint32(b[len(body):])
}

func appendEntry(b []byte, r *record) []byte {
	var flags byte
	if r.tombstone {
		flags |= flagTombstone
	}
	if r.expires != 0 {
		flags |= flagHasExpiry
	}
	b = append(b, flags)
	b = binary.AppendUvarint(b, uint64(len(r.key)))
	b = binary.AppendUvarint(b, uint64(len(r.value)))
	if r.expires != 0 {
		b = le.AppendUint64(b, uint64(r.expires))
	}
	b = append(b, r.key...)
	return append(b, r.value...)
}

// decodeEntry parses the entry at the start of b into r, aliasing b, and
// returns the bytes that follow it.
func decodeEntry(b []byte, r *record) (rest []byte, ok bool) {
	if len(b) == 0 || b[0]&^(flagTombstone|flagHasExpiry) != 0 {
		return nil, false
	}
	flags := b[0]
	b = b[1:]
	klen, n := binary.Uvarint(b)
	if n <= 0 {
		return nil, false
	}
	b = b[n:]
	vlen, n := binary.Uvarint(b)
	if n <= 0 {
		return nil, false
	}
	b = b[n:]
	r.tombstone = flags&flagTombstone != 0
	r.expires = 0
	if flags&flagHasExpiry != 0 {
		if len(b) < 8 {
			return nil, false
		}
		r.expires = int64(le.Uint64(b))
		b = b[8:]
	}
	if klen > uint64(len(b)) || vlen > uint64(len(b))-klen {
		return nil, false
	}
	end := klen + vlen
	r.key, r.value = b[:klen:klen], b[klen:end:end]
	return b[end:], true
}

type tableWriter struct {
	f        vfs.File
	w        *bufio.Writer
	offset   uint64
	block    []byte
	firstKey []byte
	lastKey  []byte
	index    []byte
	filter   bloom
	entries  uint64
	volatile uint64
}

func newTableWriter(f vfs.File, maxEntries uint64) *tableWriter {
	return &tableWriter{f: f, w: bufio.NewWriterSize(f, 256<<10), filter: newBloom(maxEntries)}
}

func (w *tableWriter) add(r *record) error {
	if w.entries > 0 && bytes.Compare(r.key, w.lastKey) <= 0 {
		return fmt.Errorf("table entries out of order: %q after %q", r.key, w.lastKey)
	}
	w.lastKey = append(w.lastKey[:0], r.key...)
	if len(w.block) == 0 {
		w.firstKey = append(w.firstKey[:0], r.key...)
	}
	w.block = appendEntry(w.block, r)
	w.filter.add(bloomHash(r.key))
	w.entries++
	if r.tombstone || r.expires != 0 {
		w.volatile++
	}
	if len(w.block) >= blockSize {
		return w.finishBlock()
	}
	return nil
}

func (w *tableWriter) finishBlock() error {
	if len(w.block) == 0 {
		return nil
	}
	w.block = appendCRC(w.block, 0)
	w.index = le.AppendUint32(w.index, uint32(len(w.firstKey)))
	w.index = append(w.index, w.firstKey...)
	w.index = le.AppendUint64(w.index, w.offset)
	w.index = le.AppendUint32(w.index, uint32(len(w.block)))
	w.offset += uint64(len(w.block))
	_, err := w.w.Write(w.block)
	w.block = w.block[:0]
	return err
}

// finish writes the rest of the table and makes the contents durable.
func (w *tableWriter) finish() (size int64, err error) {
	if err := w.finishBlock(); err != nil {
		return 0, err
	}
	index := appendCRC(w.index, 0)
	filter := appendCRC(w.filter, 0)
	footer := make([]byte, 0, footerSize)
	for _, v := range []uint64{
		w.offset, uint64(len(index)), w.offset + uint64(len(index)), uint64(len(filter)), w.entries, w.volatile,
	} {
		footer = le.AppendUint64(footer, v)
	}
	footer = appendCRC(footer, 0)
	footer = append(footer, tableMagic...)
	for _, part := range [][]byte{index, filter, footer} {
		if _, err := w.w.Write(part); err != nil {
			return 0, err
		}
	}
	if err := w.w.Flush(); err != nil {
		return 0, err
	}
	return int64(w.offset) + int64(len(index)+len(filter)+len(footer)), w.f.Sync()
}

type blockRef struct {
	firstKey string
	offset   int64
	length   uint32 // including the CRC
}

// table is an open, immutable table. It is reference counted: when the last
// tableSet holding it goes away the file is closed.
type table struct {
	f          vfs.File
	num        uint64
	size       int64
	entries    uint64
	volatile   uint64
	index      []blockRef
	filter     bloom
	refs       atomic.Int32
	obsolete   atomic.Bool // no longer in the manifest; delete the file once closed
	unreadable atomic.Bool // a compaction could not read it
}

func openTable(f vfs.File, num uint64) (*table, error) {
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	size := info.Size()
	if size < int64(footerSize) {
		return nil, corruptf("%s: %d bytes is too short for a table", f.Name(), size)
	}
	footer := make([]byte, footerSize)
	if err := readFull(f, footer, size-int64(footerSize)); err != nil {
		return nil, err
	}
	body, ok := checkCRC(footer[:footerSize-len(tableMagic)])
	if !ok || string(footer[footerSize-len(tableMagic):]) != tableMagic {
		return nil, corruptf("%s: bad table footer", f.Name())
	}
	var v [6]uint64
	for i := range v {
		v[i] = le.Uint64(body[i*8:])
	}
	indexOff, indexLen, filterOff, filterLen := v[0], v[1], v[2], v[3]
	avail := uint64(size) - uint64(footerSize)
	if indexOff > avail || indexLen > avail-indexOff || filterOff != indexOff+indexLen || filterLen != avail-filterOff ||
		filterLen <= crcSize {
		return nil, corruptf("%s: inconsistent table footer", f.Name())
	}
	t := &table{f: f, num: num, size: size, entries: v[4], volatile: v[5]}
	if t.index, err = readIndex(f, int64(indexOff), int64(indexLen)); err != nil {
		return nil, err
	}
	filter := make([]byte, filterLen)
	if err := readFull(f, filter, int64(filterOff)); err != nil {
		return nil, err
	}
	if t.filter, ok = checkCRC(filter); !ok {
		return nil, corruptf("%s: Bloom filter checksum mismatch", f.Name())
	}
	return t, nil
}

// readIndex reads the index, which must describe exactly the bytes before it.
func readIndex(f vfs.File, offset, length int64) ([]blockRef, error) {
	raw := make([]byte, length)
	if err := readFull(f, raw, offset); err != nil {
		return nil, err
	}
	body, ok := checkCRC(raw)
	if !ok {
		return nil, corruptf("%s: index checksum mismatch", f.Name())
	}
	// Keys are substrings of one copy instead of an allocation each.
	keys := string(body)
	var index []blockRef
	var next int64
	for pos := 0; pos < len(body); {
		if len(body)-pos < 4 {
			return nil, corruptf("%s: truncated index", f.Name())
		}
		klen := int64(le.Uint32(body[pos:]))
		pos += 4
		if int64(len(body)-pos) < klen+12 {
			return nil, corruptf("%s: truncated index", f.Name())
		}
		ref := blockRef{firstKey: keys[pos : pos+int(klen)]}
		pos += int(klen)
		ref.offset, ref.length = int64(le.Uint64(body[pos:])), le.Uint32(body[pos+8:])
		pos += 12
		if ref.offset != next || ref.length <= crcSize || int64(ref.length) > offset-next {
			return nil, corruptf("%s: index entry %d is out of place", f.Name(), len(index))
		}
		if len(index) > 0 && ref.firstKey <= index[len(index)-1].firstKey {
			return nil, corruptf("%s: index is out of order", f.Name())
		}
		next += int64(ref.length)
		index = append(index, ref)
	}
	if next != offset || len(index) == 0 {
		return nil, corruptf("%s: index does not cover the table", f.Name())
	}
	return index, nil
}

// readFull treats a short file as corruption: every caller asks for a range
// that the table's own metadata says exists.
func readFull(f vfs.File, b []byte, offset int64) error {
	n, err := f.ReadAt(b, offset)
	if n == len(b) {
		return nil
	}
	if err == nil || errors.Is(err, io.EOF) {
		return corruptf("%s: file ends inside the range %d+%d", f.Name(), offset, len(b))
	}
	return fmt.Errorf("sider: read table: %w", err)
}

// readBlock reads and verifies block i, reusing buf if it is large enough. It
// returns the entries and the buffer to reuse next.
func (t *table) readBlock(i int, buf []byte) (entries, _ []byte, err error) {
	ref := &t.index[i]
	if cap(buf) < int(ref.length) {
		buf = make([]byte, max(int(ref.length), blockSize+4<<10))
	}
	buf = buf[:ref.length]
	if err := readFull(t.f, buf, ref.offset); err != nil {
		return nil, buf, err
	}
	entries, ok := checkCRC(buf)
	if !ok {
		return nil, buf, corruptf("%s: checksum mismatch in block at offset %d", t.f.Name(), ref.offset)
	}
	return entries, buf, nil
}

func (t *table) malformed(i int) error {
	return corruptf("%s: malformed block at offset %d", t.f.Name(), t.index[i].offset)
}

// blockFor returns the index of the only block that can hold key, or -1.
func (t *table) blockFor(key string) int {
	return sort.Search(len(t.index), func(i int) bool { return t.index[i].firstKey > key }) - 1
}

var blockPool = sync.Pool{New: func() any { return new([]byte) }}

// get returns the entry for key. Its value is a copy, made only if wantValue.
func (t *table) get(key string, wantValue bool) (r record, found bool, err error) {
	i := t.blockFor(key)
	if i < 0 {
		return r, false, nil
	}
	pooled := blockPool.Get().(*[]byte)
	defer blockPool.Put(pooled)
	b, buf, err := t.readBlock(i, *pooled)
	if cap(buf) <= maxPooledBlock {
		*pooled = buf
	}
	if err != nil {
		return r, false, err
	}
	for first := true; len(b) > 0; first = false {
		var ok bool
		// The first key is compared to catch a valid block in the wrong place.
		if b, ok = decodeEntry(b, &r); !ok || (first && string(r.key) != t.index[i].firstKey) {
			return r, false, t.malformed(i)
		}
		if string(r.key) >= key {
			break
		}
	}
	if string(r.key) != key {
		return record{}, false, nil
	}
	value := r.value
	r.key, r.value = nil, nil
	if wantValue {
		r.value = append(make([]byte, 0, len(value)), value...)
	}
	return r, true, nil
}

// tableIter iterates over a table, holding one block in memory.
type tableIter struct {
	t         *table
	nextBlock int    // block to load next
	rest      []byte // undecoded entries of the current block
	buf       []byte
	rec       record
	ok        bool
	failed    error
}

func (t *table) iter(start string) *tableIter {
	it := &tableIter{t: t, nextBlock: max(0, t.blockFor(start))}
	for it.next(); it.ok && string(it.rec.key) < start; {
		it.next()
	}
	return it
}

func (it *tableIter) next() {
	it.ok = false
	first := false
	if len(it.rest) == 0 {
		if it.nextBlock == len(it.t.index) {
			return
		}
		if it.rest, it.buf, it.failed = it.t.readBlock(it.nextBlock, it.buf); it.failed != nil {
			return
		}
		it.nextBlock++
		first = true
	}
	if it.rest, it.ok = decodeEntry(it.rest, &it.rec); it.ok && first {
		it.ok = string(it.rec.key) == it.t.index[it.nextBlock-1].firstKey
	}
	if !it.ok {
		it.failed = it.t.malformed(it.nextBlock - 1)
	}
}

func (it *tableIter) valid() bool    { return it.ok }
func (it *tableIter) entry() *record { return &it.rec }
func (it *tableIter) err() error     { return it.failed }

// buildTable writes the entries of it to a new table and opens it. With
// dropDead, tombstones and expired entries are left out, which is only correct
// if no older table exists; otherwise expired entries become tombstones. The
// result is nil if nothing was left to write. The table's name is durable on
// return. poll is called now and then and can abort the build.
func (db *DB) buildTable(it iterator, maxEntries uint64, dropDead bool, poll func() error) (_ *table, err error) {
	num := db.newFileNumber()
	name := tableName(db.opts.Dir, num)
	f, err := db.fs.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, fmt.Errorf("create table: %w", err)
	}
	keep := false
	defer func() {
		if f != nil {
			f.Close()
		}
		if !keep {
			db.fs.Remove(name) // on failure it is an orphan, removed at the next open
		}
	}()

	now := db.now()
	w := newTableWriter(f, maxEntries)
	for n := 1; it.valid(); n++ {
		r := it.entry()
		if n%256 == 0 || len(r.value) >= blockSize {
			if err := poll(); err != nil {
				return nil, err
			}
		}
		if r.live(now) {
			err = w.add(r)
		} else if !dropDead {
			err = w.add(&record{key: r.key, tombstone: true})
		}
		if err != nil {
			return nil, fmt.Errorf("write table: %w", err)
		}
		it.next()
	}
	if err := it.err(); err != nil {
		return nil, err
	}
	if w.entries == 0 {
		return nil, nil
	}
	if _, err := w.finish(); err != nil {
		return nil, fmt.Errorf("write table: %w", err)
	}
	err = f.Close()
	f = nil
	if err != nil {
		return nil, fmt.Errorf("write table: %w", err)
	}
	if err := db.fs.SyncDir(db.opts.Dir); err != nil {
		return nil, fmt.Errorf("write table: %w", err)
	}
	t, err := openTableFile(db.fs, db.opts.Dir, num)
	keep = err == nil
	return t, err
}

func openTableFile(fsys vfs.FS, dir string, num uint64) (*table, error) {
	f, err := fsys.OpenFile(tableName(dir, num), os.O_RDONLY, 0)
	if err != nil {
		return nil, err
	}
	t, err := openTable(f, num)
	if err != nil {
		f.Close()
		return nil, err
	}
	return t, nil
}
