package engine

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"

	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

// recover loads the database. Until it has read and accepted everything it
// only ever adds files.
func (db *DB) recover() error {
	dir, walPath := db.opts.Dir, db.opts.WALPath
	m, err := readManifest(db.fs, dir)
	fresh := errors.Is(err, fs.ErrNotExist)
	if fresh {
		m = &manifest{nextFile: 1}
	} else if err != nil {
		return err
	}
	// Names found now may come from a process that died before syncing them.
	// They must be durable before anything is built on them. For the path to the
	// directories that is settled before there is a manifest, and best effort:
	// not every directory above them is ours to open.
	for _, d := range []string{dir, filepath.Dir(walPath)} {
		if err := db.fs.SyncDir(d); err != nil {
			return fmt.Errorf("sider: sync directory: %w", err)
		}
		for parent := filepath.Dir(d); fresh && parent != d; parent = filepath.Dir(d) {
			db.fs.SyncDir(parent)
			d = parent
		}
	}

	legacy, err := findLegacy(db.fs, dir, walPath)
	if err != nil {
		return err
	}
	if fresh && len(legacy.tables) == 0 {
		// The container image of 2.1 kept its tables where the directories of this
		// version now go. Starting empty would look as if the data were gone.
		for _, d := range []string{filepath.Dir(dir), filepath.Dir(walPath)} {
			if found, err := findLegacy(db.fs, d, walPath); err == nil && len(found.tables) > 0 {
				return fmt.Errorf("sider: there is no database in %s, but %s holds tables of Sider 2.1 or earlier; "+
					"move all of them into %s to convert them, or use another directory", dir, d, dir)
			}
		}
	}
	files, err := listTables(db.fs, dir)
	if err != nil {
		return err
	}
	segs, err := listSegments(db.fs, walPath)
	if err != nil {
		return err
	}

	db.nextFile = m.nextFile
	for _, num := range files {
		db.nextFile = max(db.nextFile, num+1)
	}
	if fresh && len(files) > 0 && legacy.empty() {
		return corruptf("%s holds tables but no %s", dir, manifestName)
	}
	if m.walSegment == 0 {
		// Interrupted creation can leave an empty segment, but nothing more, and
		// only after the id was stored.
		for _, s := range segs {
			if m.id == 0 || s.size > walHeaderSize {
				return corruptf("%s exists but %s does not refer to it; it may be the log of another database",
					segmentName(walPath, s.num), filepath.Join(dir, manifestName))
			}
		}
	}
	if err := checkOwner(db.fs, walPath, segs, m.id); err != nil {
		return err
	}
	if fresh && !legacy.empty() {
		if err := db.convertLegacy(legacy, m); err != nil {
			return err
		}
	}

	tables, err := openTables(db.fs, dir, m.tables, db.cache)
	if err != nil {
		return err
	}
	db.lastSeq = m.lastSeq
	visible := new(atomic.Uint64)
	defer func() { visible.Store(db.lastSeq) }()
	db.state.Store(&readState{mem: newMemtable(), tables: newTableSet(tables), visible: visible, loading: db.mode == LoadingReplica})
	if m.id == 0 {
		// Stored before the first segment exists, so that one found later without
		// it is known to be foreign.
		for m.id == 0 {
			m.id = rand.Uint64()
		}
		m.nextFile = db.nextFile
		if _, err := writeManifest(db.fs, dir, m); err != nil {
			return fmt.Errorf("sider: %w", err)
		}
	}
	db.wal = &wal{fs: db.fs, base: walPath, id: m.id}

	if m.walSegment == 0 {
		num := uint64(1)
		if len(segs) > 0 {
			num = segs[len(segs)-1].num + 1
		}
		if db.wal.file, err = createSegment(db.fs, walPath, num, m.id); err != nil {
			return fmt.Errorf("sider: %w", err)
		}
		db.wal.num = num
		db.wal.start(walHeaderSize)
		m.walSegment, m.nextFile = num, db.nextFile
		if _, err := writeManifest(db.fs, dir, m); err != nil {
			return fmt.Errorf("sider: %w", err)
		}
		db.oldSegments = segs
	} else if err := db.replay(segs, m.walSegment); err != nil {
		return err
	}
	db.manifest = *m

	db.findLogStarts()

	// Everything is accounted for, so what is left over can go.
	db.removeSegments()
	named := make(map[uint64]bool, len(m.tables))
	for _, t := range m.tables {
		named[t.num] = true
	}
	for _, num := range files {
		if !named[num] {
			db.garbage = append(db.garbage, num)
		}
	}
	db.collectGarbage()
	db.fs.Remove(filepath.Join(dir, manifestTemp))
	if !legacy.empty() {
		if !fresh {
			db.log.Warn("sider: moving legacy files left by an earlier upgrade to the backup; "+
				"anything an old version wrote to them since the upgrade is not imported", "dir", dir)
		}
		if err := legacy.moveToBackup(db.fs, dir); err != nil {
			db.log.Error("sider: could not back up converted legacy files; will retry at the next start", "err", err)
		}
	}
	return nil
}

func listTables(fsys vfs.FS, dir string) ([]uint64, error) {
	entries, err := fsys.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var nums []uint64
	for _, e := range entries {
		if s, ok := strings.CutSuffix(e.Name(), ".sst"); ok {
			if num, ok := parseNumber(s); ok {
				nums = append(nums, num)
			}
		}
	}
	return nums, nil
}

func openTables(fsys vfs.FS, dir string, metas []tableMeta, cache *blockCache) (tables []*table, err error) {
	defer func() {
		if err != nil {
			for _, t := range tables {
				t.f.Close()
			}
		}
	}()
	for _, meta := range metas {
		t, err := openTableFile(fsys, dir, meta.num, cache)
		if errors.Is(err, fs.ErrNotExist) {
			return tables, corruptf("table %s is missing", tableName(dir, meta.num))
		}
		if err != nil {
			return tables, err
		}
		tables = append(tables, t)
		if uint64(t.size) != meta.size || t.entries != meta.entries {
			return tables, corruptf("table %s has %d bytes and %d entries, expected %d and %d",
				t.f.Name(), t.size, t.entries, meta.size, meta.entries)
		}
	}
	return tables, nil
}

// replay loads the WAL segments from first on into memtables and leaves the
// newest open for appending.
func (db *DB) replay(segs []segment, first uint64) error {
	live := segs
	for len(live) > 0 && live[0].num < first {
		live = live[1:]
	}
	if len(live) == 0 {
		return corruptf("WAL segment %s is missing", segmentName(db.opts.WALPath, first))
	}
	for i, s := range live {
		if want := first + uint64(i); s.num != want {
			return corruptf("WAL segment %s is missing", segmentName(db.opts.WALPath, want))
		}
	}

	flushed := db.lastSeq
	next := uint64(0) // sequence the next record must start with, once known
	for i, s := range live {
		name := segmentName(db.opts.WALPath, s.num)
		f, err := db.fs.OpenFile(name, os.O_RDONLY, 0)
		if err != nil {
			return fmt.Errorf("sider: open WAL: %w", err)
		}
		valid, err := readSegment(f, s.size, func(seq uint64, ops []op) error {
			if (next == 0 && seq > flushed+1) || (next != 0 && seq != next) {
				return corruptf("%s: sequence %d does not follow %d", name, seq, max(db.lastSeq, next-1))
			}
			mem := db.state.Load().mem
			for j := range ops {
				if seq > flushed {
					mem.add(seq, &ops[j])
					db.lastSeq = seq
				}
				seq++
			}
			next = seq
			db.recoveredRecords++
			return nil
		})
		f.Close()
		if err != nil {
			if errors.Is(err, ErrCorrupt) {
				return err
			}
			return fmt.Errorf("sider: read WAL %s: %w", name, err)
		}

		if i < len(live)-1 {
			if valid < s.size || valid < walHeaderSize {
				return corruptf("%s: invalid record at offset %d, with newer segments after it", name, valid)
			}
			if db.memFull() {
				st := db.state.Load()
				st.mem.lastSeq, st.mem.nextSegment = db.lastSeq, s.num+1
				next := *st
				next.mem, next.imm = newMemtable(), append(st.imm, st.mem)
				db.state.Store(&next)
			}
			continue
		}
		if valid < walHeaderSize && s.size > walHeaderSize {
			// Not a torn write: the header is synced before anything follows it.
			return corruptf("%s: bad WAL header", name)
		}
		db.wal.num = s.num
		if err := db.resume(name, valid, s.size); err != nil {
			return err
		}
	}
	db.oldSegments = segs[: len(segs)-1 : len(segs)-1]
	return nil
}

// resume prepares the newest segment for appending after its valid part.
func (db *DB) resume(name string, valid, size int64) error {
	if valid < size {
		damaged, saved, err := cutTail(db.fs, name, valid, db.now())
		if err != nil {
			return fmt.Errorf("sider: set aside damaged WAL tail: %w", err)
		}
		if damaged > 0 {
			db.recoveryDropped += damaged
			db.log.Error("sider: the WAL ends in incomplete or damaged data, which was set aside",
				"wal", name, "offset", valid, "bytes", damaged, "saved_to", saved)
		}
	}
	f, err := db.fs.OpenFile(name, os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("sider: open WAL: %w", err)
	}
	db.wal.file = f
	if valid < walHeaderSize {
		if _, err := f.Write(walHeader(db.wal.id)); err != nil {
			return fmt.Errorf("sider: write WAL header: %w", err)
		}
		valid = walHeaderSize
	} else if err := rewrite(db.fs, name, valid); err != nil {
		return fmt.Errorf("sider: rewrite WAL: %w", err)
	}
	// The previous process may have died between writing and syncing; reads are
	// about to serve what it wrote.
	if err := f.Sync(); err != nil {
		return fmt.Errorf("sider: sync WAL: %w", err)
	}
	db.wal.start(valid)
	return nil
}

// rewrite writes the first size bytes of a file over themselves. If a sync failed
// earlier, the kernel may have dropped the unwritten pages from its list while
// still showing them to readers. No later sync would write them, and what is
// appended after them would be lost behind the hole. Writing them again makes the
// next sync cover them.
func rewrite(fsys vfs.FS, name string, size int64) error {
	src, err := fsys.OpenFile(name, os.O_RDONLY, 0)
	if err != nil {
		return err
	}
	defer src.Close()
	dst, err := fsys.OpenFile(name, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	_, err = io.Copy(dst, io.NewSectionReader(src, 0, size))
	return errors.Join(err, dst.Close())
}
