package engine

import (
	"sync/atomic"
)

// tableSet is an immutable list of tables, oldest first. Its tables stay open
// while it has references: one from being the current set, one per reader.
type tableSet struct {
	tables []*table
	refs   atomic.Int32
}

func newTableSet(tables []*table) *tableSet {
	s := &tableSet{tables: tables}
	s.refs.Store(1)
	for _, t := range tables {
		t.refs.Add(1)
	}
	return s
}

// tryRef fails if the last reference is already gone.
func (s *tableSet) tryRef() bool {
	for {
		n := s.refs.Load()
		if n == 0 {
			return false
		}
		if s.refs.CompareAndSwap(n, n+1) {
			return true
		}
	}
}

func (db *DB) unref(s *tableSet) {
	if s.refs.Add(-1) > 0 {
		return
	}
	for _, t := range s.tables {
		if t.refs.Add(-1) > 0 {
			continue
		}
		t.f.Close() // read-only; nothing to lose
		t.cache.drop(t)
		if t.obsolete.Load() {
			// The last reference may be a reader's, which must not wait for
			// disk writes, so the file is deleted by the compactor.
			db.mu.Lock()
			db.garbage = append(db.garbage, t.num)
			db.mu.Unlock()
			kick(db.compactKick)
		}
	}
}

// readState is an immutable picture of where data lives. Together with the
// visible sequence loaded after it, it is a point in time: writes that went
// into a later memtable are missing altogether, and newer entries in this one
// are skipped by their sequence.
type readState struct {
	mem     *memtable
	imm     []*memtable // waiting to be flushed, oldest first
	tables  *tableSet
	visible *atomic.Uint64 // shared by all states until Install replaces everything
	loading bool           // see LoadingReplica
}

// snapshot is a consistent view of the database. release must be called.
type snapshot struct {
	db    *DB
	state *readState
	seq   uint64
}

func (db *DB) snapshot() (snapshot, error) {
	for {
		st := db.state.Load()
		if st == nil {
			return snapshot{}, ErrClosed
		}
		seq := st.visible.Load()
		if st.tables.tryRef() {
			return snapshot{db, st, seq}, nil
		}
	}
}

func (s snapshot) release() { s.db.unref(s.state.tables) }

// iter returns the newest version of every key at or after start, including
// tombstones. Ranks below memRanks come from memtables.
func (s snapshot) iter(start string) (it *mergeIter, memRanks int) {
	st := s.state
	sources := make([]iterator, 0, 1+len(st.imm)+len(st.tables.tables))
	sources = append(sources, st.mem.iter(start, s.seq))
	for i := len(st.imm) - 1; i >= 0; i-- {
		sources = append(sources, st.imm[i].iter(start, s.seq))
	}
	memRanks = len(sources)
	for i := len(st.tables.tables) - 1; i >= 0; i-- {
		sources = append(sources, st.tables.tables[i].iter(start))
	}
	return newMergeIter(sources), memRanks
}

// Values of Entry.Tier.
const (
	tierMemtable = "memtable"
	tierTable    = "sstable"
)

// lookup returns the newest entry for key, which may be a tombstone or
// expired. The value is only valid if wantValue is set. Unless it is owned it
// aliases a memtable or the cache, so it must not be modified.
func (db *DB) lookup(key string, wantValue bool) (r record, tier string, found bool, err error) {
	for {
		st := db.state.Load()
		if st == nil {
			return r, "", false, ErrClosed
		}
		if st.loading {
			return r, "", false, ErrLoading
		}
		seq := st.visible.Load()
		n := st.mem.get(key, seq)
		for i := len(st.imm) - 1; n == nil && i >= 0; i-- {
			n = st.imm[i].get(key, seq)
		}
		if n != nil {
			return record{value: n.value, expires: n.expires, tombstone: n.tombstone}, tierMemtable, true, nil
		}
		if len(st.tables.tables) == 0 {
			return r, "", false, nil
		}
		if !st.tables.tryRef() {
			continue // replaced and drained since it was loaded
		}
		r, found, err = db.searchTables(st.tables.tables, key, wantValue)
		db.unref(st.tables)
		return r, tierTable, found, err
	}
}

func (db *DB) searchTables(tables []*table, key string, wantValue bool) (r record, found bool, err error) {
	hash := bloomHash(key)
	var checks, skips uint64
	for i := len(tables) - 1; i >= 0 && !found && err == nil; i-- {
		checks++
		if !tables[i].filter.mayContain(hash) {
			skips++
			continue
		}
		r, found, err = tables[i].get(key, wantValue)
	}
	db.bloomChecks.Add(checks)
	db.bloomSkips.Add(skips)
	return r, found, err
}
