package engine

import (
	"context"
	"fmt"
	"path/filepath"
)

// Checkpoint writes a consistent, independently openable copy to dir, which
// must not exist or must be empty.
func (db *DB) Checkpoint(ctx context.Context, dir string) error {
	_, err := db.checkpoint(ctx, dir)
	return err
}

// checkpoint also returns the last sequence in the copy.
func (db *DB) checkpoint(ctx context.Context, dir string) (seq uint64, err error) {
	if err := db.enter(); err != nil {
		return 0, err
	}
	defer db.active.Done()
	if err := mkdirAll(db.fs, dir); err != nil {
		return 0, fmt.Errorf("sider: checkpoint: %w", err)
	}
	// If dir was there already its name may not be durable. Best effort, because
	// the directory above it may not be ours to open.
	db.fs.SyncDir(filepath.Dir(dir))
	entries, err := db.fs.ReadDir(dir)
	if err != nil {
		return 0, fmt.Errorf("sider: checkpoint: %w", err)
	}
	if len(entries) > 0 {
		return 0, fmt.Errorf("sider: checkpoint: %s is not empty", dir)
	}
	if err := db.Flush(ctx); err != nil {
		return 0, err
	}

	// The tables hold every write up to the manifest's last sequence and none
	// after it, so the two together are a point in time.
	db.mu.Lock()
	m := db.manifest
	set := db.state.Load().tables
	set.tryRef() // cannot fail: the current set only changes under mu
	db.mu.Unlock()
	defer db.unref(set)

	var created []string
	defer func() {
		if err != nil {
			for _, name := range created {
				db.fs.Remove(name)
			}
			err = fmt.Errorf("sider: checkpoint: %w", err)
		}
	}()
	poll := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return db.pollClosing()
	}
	for _, t := range set.tables {
		if err := poll(); err != nil {
			return 0, err
		}
		src, dst := tableName(db.opts.Dir, t.num), tableName(dir, t.num)
		created = append(created, dst)
		if db.fs.Link(src, dst) != nil {
			if err := copyFile(db.fs, src, dst, poll); err != nil {
				return 0, err
			}
		}
	}
	if err := db.fs.SyncDir(dir); err != nil {
		return 0, err
	}
	created = append(created, filepath.Join(dir, manifestName))
	m.id, m.walSegment = 0, 0
	_, err = writeManifest(db.fs, dir, &m)
	return m.lastSeq, err
}

// ReadCheckpoint reads the files of a checkpoint in dir, to send them elsewhere. It
// calls begin before each, and then data with one piece after the other, which is
// valid until data returns. Every piece has been checked or will be by Install, so
// damage on this disk does not spread.
func (db *DB) ReadCheckpoint(dir string, begin func(name string, size int64) error, data func(piece []byte) error) error {
	if err := db.enter(); err != nil {
		return err
	}
	defer db.active.Done()
	m, err := readManifest(db.fs, dir)
	if err != nil {
		return err
	}
	for _, meta := range m.tables {
		tables, err := openTables(db.fs, dir, []tableMeta{meta}, nil)
		if err != nil {
			return err
		}
		t := tables[0]
		if err = begin(filepath.Base(tableName(dir, t.num)), t.size); err == nil {
			err = t.read(func(piece []byte) error {
				if err := db.pollClosing(); err != nil {
					return err
				}
				return data(piece)
			})
		}
		t.f.Close()
		if err != nil {
			return err
		}
	}
	raw := m.encode()
	if err := begin(manifestName, int64(len(raw))); err != nil {
		return err
	}
	return data(raw)
}

// read passes on the whole file, with every block checked.
func (t *table) read(data func(piece []byte) error) error {
	const window = 256 << 10
	var buf []byte
	pos := int64(0)
	for i := 0; i < len(t.index); {
		end := i
		for end < len(t.index) && (end == i || t.index[end].offset+int64(t.index[end].length)-pos <= window) {
			end++
		}
		size := t.index[end-1].offset + int64(t.index[end-1].length) - pos
		if int64(cap(buf)) < size {
			buf = make([]byte, max(size, window))
		}
		if err := readFull(t.f, buf[:size], pos); err != nil {
			return err
		}
		for ; i < end; i++ {
			at := t.index[i].offset - pos
			if _, ok := checkCRC(buf[at : at+int64(t.index[i].length)]); !ok {
				return t.damaged(i)
			}
		}
		if err := data(buf[:size]); err != nil {
			return err
		}
		pos += size
	}
	// The rest was checked when the table was opened, and is again by whoever opens
	// what arrives.
	for buf = make([]byte, window); pos < t.size; {
		piece := buf[:min(t.size-pos, window)]
		if err := readFull(t.f, piece, pos); err != nil {
			return err
		}
		if err := data(piece); err != nil {
			return err
		}
		pos += int64(len(piece))
	}
	return nil
}
