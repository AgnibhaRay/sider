package engine

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"hash"
	"hash/fnv"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"

	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

// Conversion of data written by Sider v2.1 and earlier.
//
// Its WAL and tables are plain sequences of kind(u8) | key length(i32) |
// value length(i32) | key | value, little endian. A table then has a
// 1024-byte Bloom filter and the offset(i64) where the records end. Tables made
// by a compaction are not sorted. Later files shadow earlier ones and the WAL
// shadows them all.
const (
	legacyPut    = 0
	legacyDelete = 1
	legacyPutTTL = 2 // the value starts with the expiry, i64 unix nanoseconds

	legacyRecordHeader = 9
	legacyFilterSize   = 1024
	legacyTrailer      = legacyFilterSize + 8
	legacyBackupDir    = "legacy-backup"

	// legacyBatchBytes is about how much converted data is held in memory
	// before it is written out as one table.
	legacyBatchBytes = 32 << 20
)

type legacyFiles struct {
	tables []string // oldest first
	wal    string   // "" if there is none
}

func (l *legacyFiles) empty() bool { return l.wal == "" && len(l.tables) == 0 }

var legacyTableName = regexp.MustCompile(`^sstable_([0-9]+)(_compacted)?\.db$`)

func findLegacy(fsys vfs.FS, dir, walPath string) (*legacyFiles, error) {
	entries, err := fsys.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	type found struct {
		nanos     uint64
		compacted bool
		path      string
	}
	var tables []found
	for _, e := range entries {
		m := legacyTableName.FindStringSubmatch(e.Name())
		if m == nil || e.IsDir() {
			continue
		}
		nanos, err := strconv.ParseUint(m[1], 10, 64)
		if err != nil {
			return nil, corruptf("legacy table %s has an impossible timestamp", e.Name())
		}
		tables = append(tables, found{nanos, m[2] != "", filepath.Join(dir, e.Name())})
	}
	slices.SortFunc(tables, func(a, b found) int {
		if a.nanos != b.nanos {
			if a.nanos < b.nanos {
				return -1
			}
			return 1
		}
		if a.compacted == b.compacted {
			return 0
		}
		if b.compacted {
			return -1
		}
		return 1
	})
	l := &legacyFiles{}
	for _, t := range tables {
		l.tables = append(l.tables, t.path)
	}
	info, err := fsys.Stat(walPath)
	if err == nil && info.Mode().IsRegular() {
		l.wal = walPath
	} else if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	return l, nil
}

// readLegacy calls fn for each well-formed record in the first size bytes of r
// and returns the offset where they end.
func readLegacy(r io.Reader, size int64, fn func(o op)) (valid int64, err error) {
	br := bufio.NewReaderSize(r, 256<<10)
	var header [legacyRecordHeader]byte
	for size-valid >= legacyRecordHeader {
		if _, err := io.ReadFull(br, header[:]); err != nil {
			return valid, err
		}
		kind := header[0]
		klen, vlen := int64(int32(le.Uint32(header[1:]))), int64(int32(le.Uint32(header[5:])))
		if kind > legacyPutTTL || klen < 0 || vlen < 0 || klen+vlen > size-valid-legacyRecordHeader {
			return valid, nil
		}
		// All zeros is what an unwritten part of a file looks like, not a record:
		// the old version could not store an empty value under an empty key.
		if kind == legacyPut && klen+vlen == 0 {
			return valid, nil
		}
		data := make([]byte, klen+vlen)
		if _, err := io.ReadFull(br, data); err != nil {
			return valid, err
		}
		valid += legacyRecordHeader + klen + vlen

		o := op{key: string(data[:klen]), value: data[klen:]}
		switch kind {
		case legacyDelete:
			o.value, o.tombstone = nil, true
		case legacyPutTTL:
			// The old version treated a value too short to hold its expiry as
			// expired. An expiry of 0 or less is in the past, but 0 now means none.
			if vlen >= 8 {
				o.expires = int64(le.Uint64(o.value))
				o.value = o.value[8:]
			}
			if o.expires <= 0 {
				o = op{key: o.key, tombstone: true}
			}
		}
		fn(o)
	}
	return valid, nil
}

func legacyFilterAdd(filter []byte, key string) {
	for _, h := range []hash.Hash32{fnv.New32a(), fnv.New32()} {
		h.Write([]byte(key))
		bit := h.Sum32() % (legacyFilterSize * 8)
		filter[bit/8] |= 1 << (bit % 8)
	}
}

// readLegacyFile reads one file. If torn is not nil the file is damaged from
// some point on, and torn says how.
func readLegacyFile(fsys vfs.FS, path string, isTable bool, fn func(o op)) (dropped int64, torn, err error) {
	f, err := fsys.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return 0, nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return 0, nil, err
	}
	size := info.Size()
	if isTable {
		if size < legacyTrailer {
			torn = fmt.Errorf("%d bytes is too short for a table", size)
		} else {
			var b [8]byte
			if err := readFull(f, b[:], size-8); err != nil {
				return 0, nil, err
			}
			if end := int64(le.Uint64(b[:])); end == size-legacyTrailer {
				size = end
			} else {
				torn = fmt.Errorf("records should end at %d but the trailer says %d", size-legacyTrailer, end)
			}
		}
	}
	if torn != nil && size >= legacyFilterSize {
		// Killed just before writing the trailer: the filter must not be read as
		// records.
		end := size - legacyFilterSize
		filter, found := make([]byte, legacyFilterSize), make([]byte, legacyFilterSize)
		if err := readFull(f, found, end); err != nil {
			return 0, nil, err
		}
		valid, err := readLegacy(io.NewSectionReader(f, 0, end), end, func(o op) { legacyFilterAdd(filter, o.key) })
		if err != nil {
			return 0, nil, err
		}
		if valid == end && bytes.Equal(filter, found) {
			size = end
		}
	}
	valid, err := readLegacy(f, size, fn)
	if err != nil {
		return 0, nil, err
	}
	if torn == nil && valid < size {
		torn = fmt.Errorf("invalid record at offset %d", valid)
	}
	return size - valid, torn, nil
}

// convertLegacy writes the legacy data to new tables and records them in m.
// The originals are not touched, so it can be interrupted and started over.
func (db *DB) convertLegacy(legacy *legacyFiles, m *manifest) error {
	db.log.Info("sider: converting data from an old version", "tables", len(legacy.tables), "wal", legacy.wal)
	batch := map[string]op{}
	batchBytes := 0
	records := uint64(0)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		t, err := db.buildTable(newOpIter(batch), uint64(len(batch)), len(m.tables) == 0, db.pollClosing)
		if err != nil {
			return fmt.Errorf("sider: convert legacy data: %w", err)
		}
		if t != nil {
			m.tables = append(m.tables, metaOf([]*table{t})...)
			t.f.Close()
		}
		clear(batch)
		batchBytes = 0
		return nil
	}

	// The old version wrote a table while its contents were still in the WAL,
	// so being killed there leaves a torn table that is entirely superseded.
	// Only such a table may be skipped: unproven maps each of its keys that has
	// not turned up in a newer file yet to the table's path.
	unproven := map[string]string{}
	add := func(o op) {
		records++
		batch[o.key] = o
		batchBytes += len(o.key) + len(o.value) + nodeOverhead
		delete(unproven, o.key)
	}
	type tornTable struct {
		path   string
		reason error
		since  uint64 // records read before it
	}
	var tornTables []tornTable

	for _, path := range legacy.tables {
		var ops []op
		_, torn, err := readLegacyFile(db.fs, path, true, func(o op) { ops = append(ops, o) })
		if err != nil {
			return fmt.Errorf("sider: read legacy table: %w", err)
		}
		if torn != nil {
			tornTables = append(tornTables, tornTable{path, torn, records})
			for _, o := range ops {
				unproven[o.key] = path
			}
			continue
		}
		for _, o := range ops {
			add(o)
		}
		if batchBytes >= legacyBatchBytes {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if legacy.wal != "" {
		dropped, torn, err := readLegacyFile(db.fs, legacy.wal, false, add)
		if err != nil {
			return fmt.Errorf("sider: read legacy WAL: %w", err)
		}
		if torn != nil {
			db.recoveryDropped += dropped
			db.log.Error("sider: the legacy WAL ends in incomplete or damaged data; the original is kept in the backup",
				"wal", legacy.wal, "bytes", dropped, "reason", torn)
		}
	}
	for _, path := range unproven {
		return corruptf("legacy table %s is damaged and holds keys that no newer file has; "+
			"move the file out of the data directory to open the database without it", path)
	}
	for _, t := range tornTables {
		if records == t.since {
			return corruptf("legacy table %s is damaged (%v) and nothing newer replaces it; "+
				"move the file out of the data directory to open the database without it", t.path, t.reason)
		}
		db.log.Warn("sider: skipped an incomplete legacy table whose contents were rewritten later",
			"path", t.path, "reason", t.reason)
	}
	if err := flush(); err != nil {
		return err
	}
	m.lastSeq = records
	return nil
}

// moveToBackup moves the converted originals out of the way.
func (l *legacyFiles) moveToBackup(fsys vfs.FS, dir string) error {
	backup := filepath.Join(dir, legacyBackupDir)
	if err := mkdirAll(fsys, backup); err != nil {
		return err
	}
	paths := l.tables
	if l.wal != "" {
		paths = append(slices.Clone(paths), l.wal)
	}
	for _, path := range paths {
		target := filepath.Join(backup, filepath.Base(path))
		for n := 1; ; n++ {
			if _, err := fsys.Stat(target); errors.Is(err, fs.ErrNotExist) {
				break
			} else if err != nil {
				return err
			}
			target = filepath.Join(backup, fmt.Sprintf("%s.%d", filepath.Base(path), n))
		}
		if err := fsys.Rename(path, target); err != nil {
			// The WAL can be on another filesystem.
			if err := copyFile(fsys, path, target, nil); err != nil {
				return err
			}
			if err := fsys.SyncDir(backup); err != nil {
				return err
			}
			if err := fsys.Remove(path); err != nil {
				return err
			}
		}
	}
	if err := fsys.SyncDir(backup); err != nil {
		return err
	}
	if l.wal != "" {
		if err := fsys.SyncDir(filepath.Dir(l.wal)); err != nil {
			return err
		}
	}
	return fsys.SyncDir(dir)
}

// copyFile makes a synced copy of src at dst, via a temporary name so that dst
// never exists incomplete. The caller syncs the directory.
func copyFile(fsys vfs.FS, src, dst string, poll func() error) error {
	in, err := fsys.OpenFile(src, os.O_RDONLY, 0)
	if err != nil {
		return err
	}
	defer in.Close()
	temp := dst + ".tmp"
	out, err := fsys.OpenFile(temp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	buf := make([]byte, 1<<20)
	for err == nil {
		if poll != nil {
			if err = poll(); err != nil {
				break
			}
		}
		var n int
		n, err = in.Read(buf)
		if n > 0 {
			if _, werr := out.Write(buf[:n]); werr != nil {
				err = werr
			}
		}
	}
	if err == io.EOF {
		err = out.Sync()
	}
	if err = errors.Join(err, out.Close()); err == nil {
		err = fsys.Rename(temp, dst)
	}
	if err != nil {
		fsys.Remove(temp)
	}
	return err
}

// opIter yields a map of operations in key order.
type opIter struct {
	ops map[string]op
	// keys not yet visited, including the current one
	keys []string
	rec  record
}

func newOpIter(ops map[string]op) *opIter {
	it := &opIter{ops: ops, keys: make([]string, 0, len(ops))}
	for k := range ops {
		it.keys = append(it.keys, k)
	}
	slices.Sort(it.keys)
	it.load()
	return it
}

func (it *opIter) load() {
	if len(it.keys) > 0 {
		o := it.ops[it.keys[0]]
		it.rec = record{key: []byte(o.key), value: o.value, expires: o.expires, tombstone: o.tombstone}
	}
}

func (it *opIter) valid() bool    { return len(it.keys) > 0 }
func (it *opIter) entry() *record { return &it.rec }
func (it *opIter) next()          { it.keys = it.keys[1:]; it.load() }
func (it *opIter) err() error     { return nil }
