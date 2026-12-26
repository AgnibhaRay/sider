package engine

import (
	"context"
	"errors"
	"time"
)

const (
	// compactRun is how many adjacent tables of similar size trigger a merge.
	compactRun = 4
	// maxTables forces a merge even if no such run exists.
	maxTables = 12
	// Tables below smallTable count as this large, so that tiny ones are
	// always similar to each other.
	smallTable = 256 << 10
)

// pickCompaction chooses the tables [lo, hi) to merge, given sizes oldest
// first. lo == hi means there is nothing to do.
//
// Walking back from hi, an older table joins while it is not much larger than
// everything newer in the run together. When no run is long enough, sizes grow
// geometrically with age, so the number of tables is logarithmic in the data
// and so is the number of times an entry gets rewritten.
func pickCompaction(sizes []int64) (lo, hi int) {
	size := func(i int) int64 { return max(sizes[i], smallTable) }
	for hi := len(sizes); hi >= compactRun; hi-- {
		lo, sum := hi-1, size(hi-1)
		for lo > 0 && size(lo-1) <= sum+sum/2 {
			lo--
			sum += size(lo)
		}
		if hi-lo >= compactRun {
			return lo, hi
		}
	}
	if len(sizes) < maxTables {
		return 0, 0
	}
	best := int64(-1)
	for i := 0; i+compactRun <= len(sizes); i++ {
		var sum int64
		for j := i; j < i+compactRun; j++ {
			sum += size(j)
		}
		if best < 0 || sum <= best {
			best, lo = sum, i
		}
	}
	return lo, lo + compactRun
}

func (db *DB) compactLoop() {
	defer db.background.Done()
	backoff := minCompactBackoff
	for {
		select {
		case <-db.compactKick:
		case <-db.closing:
			return
		}
		for {
			db.collectGarbage()
			more, err := db.compact(context.Background(), false)
			if err == nil {
				backoff = minCompactBackoff
				if !more {
					break
				}
				continue
			}
			if errors.Is(err, ErrClosed) {
				return
			}
			db.log.Error("sider: compaction failed", "err", err, "retry_in", backoff)
			if !db.sleep(backoff, nil) {
				return
			}
			backoff = min(backoff*2, maxCompactBackoff)
		}
	}
}

// compact merges one run of tables, or with all set every table. It reports
// whether it did anything.
func (db *DB) compact(ctx context.Context, all bool) (did bool, err error) {
	select {
	case db.compactSem <- struct{}{}:
		defer func() { <-db.compactSem }()
	case <-ctx.Done():
		return false, ctx.Err()
	case <-db.closing:
		return false, ErrClosed
	}

	snap, err := db.snapshot() // keeps the inputs open
	if err != nil {
		return false, err
	}
	defer snap.release()
	tables := snap.state.tables.tables
	var lo, hi int
	if all {
		hi = len(tables)
		if hi == 0 || (hi == 1 && tables[0].volatile == 0) {
			return false, nil
		}
	} else {
		// A table that cannot be read cannot be merged. Only what is newer is
		// considered, so that new tables do not pile up behind it.
		from := 0
		sizes := make([]int64, len(tables))
		for i, t := range tables {
			sizes[i] = t.size
			if t.unreadable.Load() {
				from = i + 1
			}
		}
		if lo, hi = pickCompaction(sizes[from:]); lo == hi {
			return false, nil
		}
		lo, hi = lo+from, hi+from
	}

	start := time.Now()
	err = db.mergeTables(ctx, tables[lo:hi], lo == 0)
	if errors.Is(err, errSuperseded) {
		return true, nil
	}
	stopped := errors.Is(err, ErrClosed) || (ctx.Err() != nil && errors.Is(err, ctx.Err()))
	db.mu.Lock()
	if !stopped {
		db.compactErr = err
		if err != nil {
			db.compactFailures++
		}
	}
	db.changedLocked()
	db.mu.Unlock()
	if err != nil {
		return false, err
	}
	db.compactions.Add(1)
	db.log.Debug("sider: compacted", "tables", hi-lo, "took", time.Since(start))
	return true, nil
}

func (db *DB) mergeTables(ctx context.Context, inputs []*table, oldest bool) error {
	var entries uint64
	sources := make([]iterator, 0, len(inputs))
	for i := len(inputs) - 1; i >= 0; i-- {
		sources = append(sources, inputs[i].iter(""))
		entries += inputs[i].entries
	}
	poll := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return db.pollClosing()
	}
	t, err := db.buildTable(newMergeIter(sources), entries, oldest, poll)
	if err != nil {
		for i, source := range sources {
			if source.err() != nil {
				bad := inputs[len(inputs)-1-i]
				bad.unreadable.Store(true)
				db.log.Error("sider: a table cannot be read and will not be compacted; what it holds may be lost: restore a backup",
					"path", bad.f.Name(), "err", source.err())
			}
		}
		return err
	}
	return db.install(tableChange{remove: inputs, add: t})
}
