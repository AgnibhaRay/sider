package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/bits"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

func TestPickCompaction(t *testing.T) {
	const mb = 1 << 20
	for _, tc := range []struct {
		sizes  []int64
		lo, hi int
	}{
		{nil, 0, 0},
		{[]int64{mb}, 0, 0},
		{[]int64{mb, mb, mb}, 0, 0},
		{[]int64{mb, mb, mb, mb}, 0, 4},
		{[]int64{1, 2, 30000, 4}, 0, 4}, // all tiny
		{[]int64{100 * mb, 8 * mb, 9 * mb, 8 * mb, 9 * mb}, 1, 5},    // leaves the big old one
		{[]int64{32 * mb, 8 * mb, 8 * mb, 8 * mb, 8 * mb}, 0, 5},     // cascades
		{[]int64{100 * mb, 9 * mb, 9 * mb, 9 * mb, 9 * mb, 1}, 1, 5}, // a run that is not the newest
		{[]int64{64 * mb, 32 * mb, 16 * mb, 8 * mb}, 0, 0},
	} {
		if lo, hi := pickCompaction(tc.sizes); lo != tc.lo || hi != tc.hi {
			t.Errorf("%v: got [%d,%d), want [%d,%d)", tc.sizes, lo, hi, tc.lo, tc.hi)
		}
	}
	steep := make([]int64, maxTables)
	for i := range steep {
		steep[i] = 1 << (60 - 3*i)
	}
	if lo, hi := pickCompaction(steep); hi != maxTables || lo != maxTables-compactRun {
		t.Errorf("too many tables: got [%d,%d)", lo, hi)
	}

	// Simulate sustained flushing: few tables, few rewrites.
	rng := testRand()
	var sizes []int64
	var written, rewritten int64
	for range 5000 {
		size := int64(mb + rng.IntN(mb))
		written += size
		sizes = append(sizes, size)
		for {
			lo, hi := pickCompaction(sizes)
			if lo == hi {
				break
			}
			var sum int64
			for _, s := range sizes[lo:hi] {
				sum += s
			}
			rewritten += sum
			sizes = append(append(append([]int64{}, sizes[:lo]...), sum), sizes[hi:]...)
		}
		if len(sizes) >= maxTables {
			t.Fatalf("%d tables", len(sizes))
		}
	}
	if limit := int64(bits.Len(5000)); rewritten > limit*written {
		t.Errorf("rewrote %.1f times what was written", float64(rewritten)/float64(written))
	}
}

func TestTableCountStaysBounded(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever, MemtableBytes: 32 << 10})
	stop := make(chan struct{})
	var wg group
	most := 0
	wg.run(func() {
		for {
			most = max(most, db.Stats().Tables)
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
			}
		}
	})
	for i := range 40000 {
		must(t, db.Put(fmt.Sprintf("k%06d", i%15000), bytes.Repeat([]byte("v"), 60), 0))
	}
	close(stop)
	wg.Wait()
	s := db.Stats()
	if s.Flushes < 50 || s.Compactions < 5 {
		t.Fatalf("test too small: %+v", s)
	}
	if most > slowdownTables+maxImmutables+1 {
		t.Errorf("up to %d tables", most)
	}
	eventually(t, "compaction settles", func() bool { return db.Stats().Tables < maxTables })
	eventually(t, "replaced files are deleted", func() bool {
		return len(glob(t, db.opts.Dir, "*.sst")) == db.Stats().Tables
	})
	if n, err := db.Count(""); n != 15000 || err != nil {
		t.Errorf("Count = %d, %v", n, err)
	}
}

func putFlush(t *testing.T, db *DB, kv ...string) {
	t.Helper()
	for i := 0; i < len(kv); i += 2 {
		if kv[i+1] == "-" {
			_, err := db.Delete(kv[i])
			must(t, err)
		} else {
			mustPut(t, db, kv[i], kv[i+1])
		}
	}
	must(t, db.Flush(bg))
}

func (db *DB) mergeForTest(lo, hi int) error {
	db.compactSem <- struct{}{}
	defer func() { <-db.compactSem }()
	return db.mergeTables(bg, db.state.Load().tables.tables[lo:hi], lo == 0)
}

// Dropping a tombstone, or an expired entry, too early brings back what it hid.
func TestCompactionKeepsTombstonesUntilOldest(t *testing.T) {
	clock := newTestClock()
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever, Now: clock.Now})
	putFlush(t, db, "deleted", "1", "expired", "1", "kept", "1")
	must(t, db.Put("expired", []byte("2"), time.Second))
	putFlush(t, db, "deleted", "-", "x", "1")
	putFlush(t, db, "y", "1")
	want := map[string]string{"kept": "1", "x": "1", "y": "1"}
	clock.advance(time.Minute)

	must(t, db.mergeForTest(1, 3))
	wantDump(t, db, want)
	tables := db.state.Load().tables.tables
	if len(tables) != 2 || tables[1].entries != 4 || tables[1].volatile != 2 {
		t.Fatalf("after a partial merge: %d tables, newest has %d entries, %d volatile", len(tables), tables[1].entries, tables[1].volatile)
	}
	if r, found, err := tables[1].get("expired", true); !found || !r.tombstone || err != nil {
		t.Errorf("expired entry became %+v, %v, %v", r, found, err)
	}
	must(t, db.mergeForTest(0, 2))
	wantDump(t, db, want)
	if tables := db.state.Load().tables.tables; len(tables) != 1 || tables[0].entries != 3 || tables[0].volatile != 0 {
		t.Fatalf("after a full merge: %d tables, %d entries", len(tables), tables[0].entries)
	}
	wantDump(t, reopen(t, db), want)
}

func TestCompact(t *testing.T) {
	clock := newTestClock()
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever, Now: clock.Now})
	must(t, db.Compact(bg)) // nothing there
	putFlush(t, db, "a", "1", "b", "1")
	putFlush(t, db, "a", "2", "b", "-")
	mustPut(t, db, "c", "3")
	must(t, db.Compact(bg))
	s := db.Stats()
	if s.Tables != 1 {
		t.Fatalf("%d tables", s.Tables)
	}
	// The compactor may be deleting them just now.
	eventually(t, "the old files are gone", func() bool { return len(glob(t, db.opts.Dir, "*.sst")) == 1 })
	must(t, db.Compact(bg))
	if n := db.Stats().Compactions; n != s.Compactions {
		t.Error("rewrote a table that has nothing to drop")
	}
	must(t, db.Put("ttl", nil, time.Second))
	must(t, db.Compact(bg))
	clock.advance(time.Hour)
	must(t, db.Compact(bg))
	if e := db.state.Load().tables.tables[0].entries; e != 2 {
		t.Errorf("%d entries after the TTL passed, want 2", e)
	}
	wantDump(t, db, map[string]string{"a": "2", "c": "3"})

	_, err := db.ClearPrefix("")
	must(t, err)
	must(t, db.Compact(bg))
	if n := db.Stats().Tables; n != 0 {
		t.Errorf("%d tables hold no data", n)
	}
	eventually(t, "their files are gone", func() bool { return len(glob(t, db.opts.Dir, "*.sst")) == 0 })
	db = reopen(t, db)
	wantDump(t, db, map[string]string{})
	mustPut(t, db, "k", "v")
	must(t, db.Flush(bg))
	wantDump(t, db, map[string]string{"k": "v"})
}

func TestCompactionFailure(t *testing.T) {
	for _, rule := range []vfs.FaultRule{
		{Op: vfs.OpOpen, Path: "*.sst"},
		{Op: vfs.OpWrite, Path: "*.sst"},
		{Op: vfs.OpSync, Path: "MANIFEST.tmp"},
		{Op: vfs.OpRename, After: true},
	} {
		t.Run(fmt.Sprintf("%s %s", rule.Op, rule.Path), func(t *testing.T) {
			db, ffs := faulty(t, Options{Sync: SyncNever})
			putFlush(t, db, "a", "1", "b", "1")
			putFlush(t, db, "a", "2")
			want := map[string]string{"a": "2", "b": "1"}
			fault := ffs.Add(rule)
			wantErr(t, db.Compact(bg), ErrStorage)
			fault.Disable()
			if s := db.Stats(); s.CompactionFailures != 1 || s.Tables != 2 {
				t.Errorf("%+v", s)
			}
			must(t, db.Health())
			wantDump(t, db, want)
			// Whichever manifest is on disk now, it must be usable. The files can
			// be copied once the flusher has removed the segments of the last flush.
			eventually(t, "old segments are gone", func() bool { return len(glob(t, db.opts.Dir, "sider.wal.*")) == 1 })
			cp := mustOpen(t, Options{Dir: copyDir(t, db.opts.Dir)})
			wantDump(t, cp, want)
			must(t, db.Compact(bg))
			wantDump(t, reopen(t, db), want)
		})
	}
}

func TestCompactCancel(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever})
	for range 2 {
		for i := range 2000 {
			mustPut(t, db, strconv.Itoa(i), "v")
		}
		must(t, db.Flush(bg))
	}
	files := len(glob(t, db.opts.Dir, "*.sst"))
	db.compactSem <- struct{}{} // as if another compaction were running
	ctx, cancel := context.WithTimeout(bg, 10*time.Millisecond)
	defer cancel()
	wantErr(t, db.Compact(ctx), context.DeadlineExceeded)
	<-db.compactSem
	ctx, cancel = context.WithCancel(bg)
	cancel()
	poll := db.mergeTables(ctx, db.state.Load().tables.tables, true)
	wantErr(t, poll, context.Canceled)
	if n := len(glob(t, db.opts.Dir, "*.sst")); n != files {
		t.Errorf("%d files, had %d: the partial table was left behind", n, files)
	}
}

// A reader that started before a compaction keeps its tables until it is done.
func TestReaderOutlivesItsTables(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever})
	putFlush(t, db, "a", "1", "b", "1")
	putFlush(t, db, "c", "1")
	snap, err := db.snapshot()
	must(t, err)
	it, _ := snap.iter("")
	must(t, db.Compact(bg))
	mustPut(t, db, "bb", "too late")
	if n := len(glob(t, db.opts.Dir, "*.sst")); n != 3 {
		t.Errorf("%d files while a reader is active, want 3", n)
	}
	must(t, db.Close())
	keys := ""
	for ; it.valid(); it.next() {
		keys += string(it.entry().key)
	}
	must(t, it.err())
	if keys != "abc" {
		t.Errorf("snapshot has %q", keys)
	}
	snap.release()
	db = mustOpen(t, Options{Dir: db.opts.Dir})
	if n := len(glob(t, db.opts.Dir, "*.sst")); n != 1 {
		t.Errorf("%d files after reopening, want 1", n)
	}
}

// Everything at once; meant for the race detector. Each writer owns its keys
// and checks that it always reads its own latest value.
func TestConcurrentEverything(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever, MemtableBytes: 8 << 10})
	deadline := time.Now().Add(1500 * time.Millisecond)
	var wg group
	var ops atomic.Int64
	for w := range 6 {
		wg.run(func() {
			for i := 0; time.Now().Before(deadline); i++ {
				key := fmt.Sprintf("w%d-%02d", w, i%40)
				want := strconv.Itoa(i)
				if i%5 == 4 {
					want = "(none)"
					if _, err := db.Delete(key); err != nil {
						t.Error(err)
					}
				} else if err := db.Put(key, []byte(want), 0); err != nil {
					t.Error(err)
				}
				if got := show(db, key); got != want {
					t.Errorf("wrote %q = %q, read %q", key, want, got)
					return
				}
				ops.Add(1)
			}
		})
	}
	background := func(pause time.Duration, f func() error) {
		wg.run(func() {
			for time.Now().Before(deadline) {
				if err := f(); err != nil {
					t.Error(err)
					return
				}
				time.Sleep(pause)
			}
		})
	}
	n := 0
	background(20*time.Millisecond, func() error { return db.Compact(bg) })
	background(7*time.Millisecond, func() error { return db.Flush(bg) })
	background(time.Millisecond, func() error { _, err := db.Count("w"); db.Stats(); return err })
	background(200*time.Millisecond, func() error {
		n++
		return db.Checkpoint(bg, filepath.Join(db.opts.Dir, "cp", strconv.Itoa(n)))
	})
	wg.Wait()
	want := dump(t, db)
	wantDump(t, reopen(t, db), want)
	if ops.Load() < 1000 {
		t.Logf("only %d operations", ops.Load())
	}
}

func TestCloseDuringEverything(t *testing.T) {
	for range 8 {
		db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever, MemtableBytes: 4 << 10})
		var acked [4]int
		var wg group
		for w := range 4 {
			wg.run(func() {
				for i := 1; ; i++ {
					if err := db.Put(fmt.Sprint("n", w), []byte(strconv.Itoa(i)), 0); err != nil {
						if !errors.Is(err, ErrClosed) {
							t.Error(err)
						}
						return
					}
					acked[w] = i
				}
			})
		}
		for _, f := range []func() error{
			func() error { return db.Compact(bg) },
			func() error { return db.Flush(bg) },
			func() error { _, _, err := db.Scan(ScanOptions{}); return err },
			func() error { _, err := db.Get("n0"); return err },
		} {
			wg.run(func() {
				for {
					if err := f(); errors.Is(err, ErrClosed) {
						return
					} else if err != nil && !errors.Is(err, ErrNotFound) {
						t.Error(err)
						return
					}
				}
			})
		}
		time.Sleep(25 * time.Millisecond)
		must(t, db.Close())
		wg.Wait()
		db = mustOpen(t, Options{Dir: db.opts.Dir})
		for w, n := range acked {
			if n > 0 {
				wantGet(t, db, fmt.Sprint("n", w), strconv.Itoa(n))
			}
		}
		must(t, db.Close())
	}
}

// One damaged block must not keep everything written later from being compacted.
func TestDamagedTableDoesNotStopCompaction(t *testing.T) {
	opts := Options{Dir: t.TempDir(), Sync: SyncNever, MemtableBytes: 16 << 10}
	db := mustOpen(t, opts)
	want := map[string]string{}
	for i := range 2000 {
		k, v := fill(i)
		mustPut(t, db, k, v)
		want[k] = v
	}
	must(t, db.Compact(bg))
	must(t, db.Close())
	flipByte(t, glob(t, opts.Dir, "*.sst")[0], 100) // the first block

	db = mustOpen(t, opts)
	if _, err := db.Delete("key01000"); err != nil {
		t.Fatal(err)
	}
	delete(want, "key01000")
	for round := 0; db.Stats().Compactions < 3; round++ {
		if round > 500 {
			t.Fatalf("no compaction: %+v", db.Stats())
		}
		for i := range 100 {
			mustPut(t, db, fmt.Sprintf("key%05d", 500+i), strings.Repeat(strconv.Itoa(round%10), 200))
			want[fmt.Sprintf("key%05d", 500+i)] = strings.Repeat(strconv.Itoa(round%10), 200)
		}
		time.Sleep(10 * time.Millisecond)
	}
	eventually(t, "the tables have been merged", func() bool { return db.Stats().Tables < maxTables })
	s := db.Stats()
	if s.UnreadableTables != 1 || s.CompactionFailures == 0 {
		t.Errorf("%+v", s)
	}
	must(t, db.Health())
	wantErr(t, db.Compact(bg), ErrCorrupt) // asked for everything
	for k, v := range want {
		if k >= "key00200" { // well clear of the damage
			wantGet(t, db, k, v)
		}
	}
	wantGet(t, db, "key01000", "(none)") // the tombstone is still needed
	_, err := db.Get("key00000")
	wantErr(t, err, ErrCorrupt)
}
