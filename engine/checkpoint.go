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

// checkTables reads all of the tables in dir, which Checkpoint has made.
func (db *DB) checkTables(ctx context.Context, dir string) error {
	if err := db.enter(); err != nil {
		return err
	}
	defer db.active.Done()
	m, err := readManifest(db.fs, dir)
	if err != nil {
		return err
	}
	tables, err := openTables(db.fs, dir, m.tables, nil)
	if err != nil {
		return err
	}
	defer func() {
		for _, t := range tables {
			t.f.Close()
		}
	}()
	var buf []byte
	for _, t := range tables {
		for i := range t.index {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := db.pollClosing(); err != nil {
				return err
			}
			if _, buf, err = t.readBlock(i, buf); err != nil {
				return err
			}
		}
	}
	return nil
}
