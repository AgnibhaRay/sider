package engine

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"sync/atomic"
)

// Mode says who may change the database.
//
// A replica is a copy of another database that is kept up to date with Apply,
// starting from the same writes or, after Install, from a copy of its files. Its
// sequence numbers are those of the original.
type Mode int

const (
	// Primary is an ordinary database.
	Primary Mode = iota
	// Replica refuses every write with ErrReplica, except Apply and Install.
	Replica
	// LoadingReplica also refuses reads, with ErrLoading, until Install.
	LoadingReplica
)

// SetMode changes the mode and returns the sequence number of the last write in the
// old one.
func (db *DB) SetMode(m Mode) (last uint64, err error) {
	if m < Primary || m > LoadingReplica {
		return 0, fmt.Errorf("sider: unknown mode %d", m)
	}
	r := newRequest(reqMode, "")
	r.mode = m
	_, n, err := db.submit(r)
	return uint64(n), err
}

func (db *DB) setMode(m Mode) {
	db.mode = m
	db.mu.Lock()
	defer db.mu.Unlock()
	next := *db.state.Load()
	next.loading = m == LoadingReplica
	db.state.Store(&next)
}

// KeepLog changes Options.KeepLogBytes to bytes, and limits what is kept because a
// LogReader needs it to held, or not at all if that is 0.
func (db *DB) KeepLog(bytes, held int64) error {
	if err := db.enter(); err != nil {
		return err
	}
	defer db.active.Done()
	db.mu.Lock()
	db.keepLog, db.holdLimit = bytes, held
	db.mu.Unlock()
	return db.removeSegments()
}

// Apply adds records from the log of the database that this is a replica of. They
// must follow the last one here. It returns when they are as durable as a write
// would be.
func (db *DB) Apply(records []byte) error {
	r := newRequest(reqApply, "")
	r.value = records
	_, _, err := db.submit(r)
	return err
}

// apply runs as the write leader.
func (db *DB) apply(records []byte) error {
	if db.mode == Primary {
		return errNotReplica
	}
	db.ops = db.ops[:0]
	for rest := records; len(rest) > 0; {
		if len(rest) < recordHeaderSize {
			return corruptf("a record to apply is cut off")
		}
		size := recordHeaderSize + int64(le.Uint32(rest[4:]))
		if size > int64(len(rest)) || size > maxRecordSize || crc32.Checksum(rest[4:size], castagnoli) != le.Uint32(rest) {
			return corruptf("a record to apply is damaged")
		}
		next := db.lastSeq + 1 + uint64(len(db.ops))
		first, ops, err := decodePayload(rest[recordHeaderSize:size], db.ops)
		if err != nil {
			return corruptf("a record to apply: %v", err)
		}
		if first != next {
			return fmt.Errorf("sider: a record to apply starts at sequence %d instead of %d", first, next)
		}
		db.ops, rest = ops, rest[size:]
	}
	if db.memFull() {
		if err := db.rotate(true); err != nil {
			return err
		}
	}
	return db.write(records)
}

var errNotReplica = errors.New("sider: this is not a replica")

// adoption is what Install puts in place of everything.
type adoption struct {
	tables  []*table
	lastSeq uint64
	done    bool // the tables are in use
	named   bool // the files may be named by the manifest
}

// Install replaces everything in a replica by the contents of dir, which is as
// Checkpoint left it, on the same filesystem. It takes the files from there. Readers
// see either all of the old data or all of the new. The log of the old data is
// deleted; if Install returns an error it may be incomplete, and either data may be
// what is found when the database is opened again.
func (db *DB) Install(ctx context.Context, dir string) error {
	if err := db.enter(); err != nil {
		return err
	}
	defer db.active.Done()
	m, err := readManifest(db.fs, dir)
	if err != nil {
		return err
	}

	// Under new names the files are orphans until a manifest names them.
	a := &adoption{lastSeq: m.lastSeq}
	var names []string
	defer func() {
		if !a.done {
			for _, t := range a.tables {
				t.f.Close()
			}
		}
		if !a.done && !a.named {
			for _, name := range names {
				db.fs.Remove(name)
			}
		}
	}()
	for i := range m.tables {
		if err := ctx.Err(); err != nil {
			return err
		}
		old := tableName(dir, m.tables[i].num)
		m.tables[i].num = db.newFileNumber()
		name := tableName(db.opts.Dir, m.tables[i].num)
		if err := db.fs.Rename(old, name); err != nil {
			return fmt.Errorf("sider: install: %w", err)
		}
		names = append(names, name)
	}
	if err := db.fs.SyncDir(db.opts.Dir); err != nil {
		return fmt.Errorf("sider: install: %w", err)
	}
	if a.tables, err = openTables(db.fs, db.opts.Dir, m.tables, db.cache); err != nil {
		a.tables = nil // closed
		return err
	}
	r := newRequest(reqInstall, "")
	r.adopt = a
	if _, _, err := db.submit(r); err != nil {
		return err
	}
	// Until this is done, a later start would take the old log for ours.
	if err := db.removeSegments(); err != nil {
		return fmt.Errorf("sider: install: remove the old log: %w", err)
	}
	db.collectGarbage()
	kick(db.compactKick)
	return nil
}

// replaceAll runs as the write leader.
func (db *DB) replaceAll(a *adoption) error {
	if db.mode == Primary {
		return errNotReplica
	}
	// What follows goes to a segment of its own.
	if err := db.newSegment(); err != nil {
		return err
	}
	db.manifestMu.Lock()
	defer db.manifestMu.Unlock()
	db.mu.Lock()
	m := manifest{id: db.manifest.id, nextFile: db.nextFile, lastSeq: a.lastSeq, walSegment: db.wal.num, tables: metaOf(a.tables)}
	db.mu.Unlock()
	if maybeReplaced, err := writeManifest(db.fs, db.opts.Dir, &m); err != nil {
		if maybeReplaced {
			// What is written from now on would have to fit whichever manifest is
			// found later.
			a.named = true
			db.fail(err)
			return db.failure()
		}
		return fmt.Errorf("sider: install: %w", err)
	}
	a.done = true

	visible := new(atomic.Uint64)
	visible.Store(a.lastSeq)
	db.lastSeq = a.lastSeq
	db.mu.Lock()
	old := db.state.Load().tables
	for _, t := range old.tables {
		t.obsolete.Store(true)
	}
	db.state.Store(&readState{mem: newMemtable(), tables: newTableSet(a.tables), visible: visible})
	db.manifest = m
	db.segment.after = a.lastSeq
	for i := range db.oldSegments {
		db.oldSegments[i].unreadable = true
	}
	for r := range db.readers {
		r.stale, r.held = true, math.MaxUint64
	}
	db.flushErr, db.compactErr = nil, nil
	db.garbage = append(db.garbage, db.disowned...)
	db.disowned = nil
	db.installs++
	db.changedLocked()
	db.mu.Unlock()
	db.unref(old)
	if db.mode == LoadingReplica {
		db.mode = Replica
	}
	return nil
}
