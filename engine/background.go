package engine

import (
	"context"
	"errors"
	"io/fs"
	"math"
	"path/filepath"
	"slices"
	"time"
)

const (
	minFlushBackoff   = 50 * time.Millisecond
	maxFlushBackoff   = 5 * time.Second
	minCompactBackoff = time.Second
	maxCompactBackoff = time.Minute
	probeInterval     = time.Second

	// With this many tables each flush is held back for a compaction to
	// finish, or for flushDelay.
	slowdownTables = 24
	flushDelay     = time.Second
)

func kick(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

// changedLocked wakes everything in wait. db.mu must be held.
func (db *DB) changedLocked() {
	close(db.changed)
	db.changed = make(chan struct{})
}

// wait blocks until cond, called with db.mu held whenever something may have
// changed, returns true or an error.
func (db *DB) wait(ctx context.Context, cond func() (bool, error)) error {
	for {
		db.mu.Lock()
		done, err := cond()
		changed := db.changed
		db.mu.Unlock()
		if done || err != nil {
			return err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		case <-db.closing:
			return ErrClosed
		}
	}
}

// sleep returns false if the database starts closing first.
func (db *DB) sleep(d time.Duration, wake <-chan struct{}) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-wake:
	case <-db.closing:
		return false
	}
	return true
}

func (db *DB) pollClosing() error {
	select {
	case <-db.closing:
		return ErrClosed
	default:
		return nil
	}
}

// syncLoop implements SyncInterval.
func (db *DB) syncLoop() {
	defer db.background.Done()
	for db.sleep(db.opts.SyncInterval, nil) {
		if db.failure() != nil {
			return
		}
		if err := db.wal.sync(); err != nil {
			db.fail(err)
			return
		}
	}
}

// probeLoop finds out when writes work again after one has failed. It cannot be
// left to the next write: while Health reports the failure there may be none.
func (db *DB) probeLoop() {
	defer db.background.Done()
	for {
		select {
		case <-db.probeKick:
		case <-db.closing:
			return
		}
		for db.writeErr.Load() != nil {
			if !db.sleep(probeInterval, nil) {
				return
			}
			db.submit(newRequest(reqProbe, "")) // clears writeErr if it can
			if db.failure() != nil {
				return
			}
		}
	}
}

// flushLoop writes immutable memtables to tables, oldest first.
func (db *DB) flushLoop() {
	defer db.background.Done()
	backoff := minFlushBackoff
	for {
		imm := db.state.Load().imm
		if len(imm) == 0 {
			select {
			case <-db.flushKick:
				continue
			case <-db.closing:
				return
			}
		}
		if db.pollClosing() != nil {
			return
		}
		db.awaitCompaction()
		err := db.flushMemtable(imm[0])
		if err == nil || errors.Is(err, errSuperseded) {
			backoff = minFlushBackoff
			kick(db.compactKick)
			continue
		}
		if errors.Is(err, ErrClosed) {
			return
		}
		db.log.Error("sider: flush failed; data stays in the WAL and memory", "err", err, "retry_in", backoff)
		db.mu.Lock()
		db.flushErr = err
		db.flushFailures++
		db.changedLocked()
		db.mu.Unlock()
		if !db.sleep(backoff, db.flushKick) {
			return
		}
		backoff = min(backoff*2, maxFlushBackoff)
	}
}

func (db *DB) awaitCompaction() {
	ctx, cancel := context.WithTimeout(context.Background(), flushDelay)
	defer cancel()
	db.wait(ctx, func() (bool, error) {
		return len(db.state.Load().tables.tables) < slowdownTables || db.compactErr != nil, nil
	})
}

func (db *DB) flushMemtable(m *memtable) error {
	t, err := db.buildTable(m.iter("", m.lastSeq), uint64(m.keys.Load()), false, db.pollClosing)
	if err != nil {
		return err
	}
	if err := db.install(tableChange{add: t, flushed: m}); err != nil {
		return err
	}
	db.flushes.Add(1)
	db.removeSegments()
	return nil
}

// tableChange replaces a run of adjacent tables with at most one, or appends
// the table holding a flushed memtable.
type tableChange struct {
	remove  []*table
	add     *table
	flushed *memtable
}

// errSuperseded means that Install has replaced what a change was made from.
var errSuperseded = errors.New("sider: the data has been replaced")

// install commits a change: durably in the manifest first, then in memory.
// On failure it disposes of change.add.
func (db *DB) install(change tableChange) error {
	db.manifestMu.Lock()
	defer db.manifestMu.Unlock()

	// Only the active memtable, and what is appended to imm, can change without
	// manifestMu.
	st := db.state.Load()
	cur := st.tables.tables
	if change.flushed != nil && (len(st.imm) == 0 || st.imm[0] != change.flushed) ||
		len(change.remove) > 0 && !slices.Contains(cur, change.remove[0]) {
		if change.add != nil {
			change.add.f.Close()
			db.fs.Remove(tableName(db.opts.Dir, change.add.num))
		}
		return errSuperseded
	}
	next := make([]*table, 0, len(cur)+1)
	for _, t := range cur {
		if len(change.remove) > 0 && t == change.remove[0] && change.add != nil {
			next = append(next, change.add)
		}
		removed := false
		for _, r := range change.remove {
			removed = removed || r == t
		}
		if !removed {
			next = append(next, t)
		}
	}
	if len(change.remove) == 0 && change.add != nil {
		next = append(next, change.add)
	}

	db.mu.Lock()
	m := manifest{id: db.manifest.id, nextFile: db.nextFile, lastSeq: db.manifest.lastSeq, walSegment: db.manifest.walSegment, tables: metaOf(next)}
	db.mu.Unlock()
	if change.flushed != nil {
		m.lastSeq, m.walSegment = change.flushed.lastSeq, change.flushed.nextSegment
	}
	maybeReplaced, err := writeManifest(db.fs, db.opts.Dir, &m)
	if err != nil {
		if change.add != nil {
			change.add.f.Close()
			if maybeReplaced {
				// Until another manifest is durable a crash may leave this one.
				db.mu.Lock()
				db.disowned = append(db.disowned, change.add.num)
				db.mu.Unlock()
			} else {
				db.fs.Remove(tableName(db.opts.Dir, change.add.num))
			}
		}
		return err
	}

	set := newTableSet(next)
	for _, t := range change.remove {
		t.obsolete.Store(true)
	}
	db.mu.Lock()
	st = db.state.Load()
	now := *st
	now.tables = set
	if change.flushed != nil {
		now.imm = append([]*memtable(nil), st.imm[1:]...)
		db.flushErr = nil
	}
	db.state.Store(&now)
	db.manifest = m
	db.garbage = append(db.garbage, db.disowned...)
	db.disowned = nil
	db.changedLocked()
	db.mu.Unlock()
	db.unref(st.tables)
	return nil
}

func metaOf(tables []*table) []tableMeta {
	meta := make([]tableMeta, len(tables))
	for i, t := range tables {
		meta[i] = tableMeta{num: t.num, size: uint64(t.size), entries: t.entries}
	}
	return meta
}

func (db *DB) newFileNumber() uint64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	n := db.nextFile
	db.nextFile++
	return n
}

// removeSegments deletes the WAL segments that nobody needs any more: neither the
// durable manifest nor a reader that holds on to them, nor are they among the
// newest that are to be kept. Failures leave them for next time.
func (db *DB) removeSegments() error {
	db.removeMu.Lock()
	defer db.removeMu.Unlock()
	db.mu.Lock()
	n := 0
	for n < len(db.oldSegments) && db.oldSegments[n].num < db.manifest.walSegment {
		n++
	}
	held := uint64(math.MaxUint64)
	for r := range db.readers {
		held = min(held, r.held)
	}
	kept := int64(0)
	for ; n > 0; n-- {
		s := db.oldSegments[n-1]
		limit := db.keepLog
		if s.num >= held {
			limit = max(limit, db.holdLimit)
			if db.holdLimit <= 0 {
				limit = math.MaxInt64
			}
		}
		if kept += s.size; s.unreadable || kept > limit {
			break
		}
	}
	gone := slices.Clone(db.oldSegments[:n])
	db.mu.Unlock()
	if len(gone) == 0 {
		return nil
	}
	var failed error
	removed := 0
	for _, s := range gone {
		name := segmentName(db.opts.WALPath, s.num)
		if err := db.fs.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
			db.log.Warn("sider: could not remove old WAL segment", "path", name, "err", err)
			failed = err
			break
		}
		removed++
	}
	if removed == 0 {
		return failed
	}
	if err := db.fs.SyncDir(filepath.Dir(db.opts.WALPath)); err != nil {
		db.log.Warn("sider: could not sync WAL directory", "err", err)
		failed = err
	}
	db.mu.Lock()
	db.oldSegments = append([]segment(nil), db.oldSegments[removed:]...)
	db.mu.Unlock()
	return failed
}

// collectGarbage deletes the files of replaced tables nobody reads any more.
func (db *DB) collectGarbage() {
	db.mu.Lock()
	garbage := db.garbage
	db.garbage = nil
	db.mu.Unlock()
	if len(garbage) == 0 {
		return
	}
	for _, num := range garbage {
		name := tableName(db.opts.Dir, num)
		if err := db.fs.Remove(name); err != nil {
			db.log.Warn("sider: could not remove old table; it will be removed at the next start", "path", name, "err", err)
		}
	}
	if err := db.fs.SyncDir(db.opts.Dir); err != nil {
		db.log.Warn("sider: could not sync data directory", "err", err)
	}
}
