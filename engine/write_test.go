package engine

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

// gateFS lets a test hold WAL syncs.
type gateFS struct {
	vfs.FS
	held    atomic.Bool
	waiting chan struct{} // receives when a sync starts to wait
	release chan struct{}
}

type gateFile struct {
	vfs.File
	fs *gateFS
}

func newGateFS() *gateFS {
	return &gateFS{FS: vfs.OS(), waiting: make(chan struct{}, 100), release: make(chan struct{})}
}

func (g *gateFS) OpenFile(name string, flag int, perm fs.FileMode) (vfs.File, error) {
	f, err := g.FS.OpenFile(name, flag, perm)
	if err != nil || !strings.Contains(filepath.Base(name), defaultWAL) {
		return f, err
	}
	return gateFile{f, g}, nil
}

func (f gateFile) wait() {
	if f.fs.held.Load() {
		f.fs.waiting <- struct{}{}
		<-f.fs.release
	}
}

func (f gateFile) Sync() error {
	f.wait()
	return f.File.Sync()
}

func (f gateFile) SyncData() error {
	f.wait()
	return f.File.SyncData()
}

func (db *DB) queued() int {
	db.qmu.Lock()
	defer db.qmu.Unlock()
	return len(db.queue)
}

func TestGroupCommitSharesSyncs(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir()})
	const writers, each = 64, 10
	var wg group
	for w := range writers {
		wg.run(func() {
			for i := range each {
				if err := db.Put(fmt.Sprintf("%d-%d", w, i), []byte("v"), 0); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	s := db.Stats()
	if s.Writes != writers*each || s.WALSyncs != s.WriteBatches || s.WALSyncs*4 > s.Writes {
		t.Fatalf("%d writes in %d batches took %d syncs", s.Writes, s.WriteBatches, s.WALSyncs)
	}
	if n, err := db.Count(""); n != writers*each || err != nil {
		t.Fatalf("Count = %d, %v", n, err)
	}
}

// While a sync is stuck, reads must go on and must not see what it covers.
func TestReadsNeverWaitForSyncNorSeeUnsyncedWrites(t *testing.T) {
	g := newGateFS()
	db := mustOpen(t, Options{Dir: t.TempDir(), FS: g})
	mustPut(t, db, "k", "old")
	g.held.Store(true)
	var wg group
	wg.run(func() {
		if err := db.Put("k", []byte("new"), 0); err != nil {
			t.Error(err)
		}
	})
	<-g.waiting
	wantDump(t, db, map[string]string{"k": "old"})
	db.Stats()
	must(t, db.Health())
	g.held.Store(false)
	close(g.release)
	wg.Wait()
	wantGet(t, db, "k", "new")
}

// Requests in one group see each other's effects, in order, although none of
// them is visible outside yet.
func TestGroupIsEvaluatedInOrder(t *testing.T) {
	g := newGateFS()
	db := mustOpen(t, Options{Dir: t.TempDir(), FS: g})
	must(t, db.Put("flushed", []byte("1"), 0))
	must(t, db.Flush(bg))
	before := db.Stats()
	g.held.Store(true)
	var wg group
	wg.run(func() { db.Put("first", nil, 0) })
	<-g.waiting

	val := func(s string) *[]byte { b := []byte(s); return &b }
	var got [11]string
	put := func(ok bool, err error) string { return fmt.Sprint(ok, err) }
	num := func(n any, err error) string { return fmt.Sprint(n, err) }
	steps := []func() string{
		func() string { return put(db.Set("a", []byte("1"), SetOptions{NX: true})) },
		func() string { return put(db.Set("a", []byte("2"), SetOptions{NX: true})) },
		func() string { return num(db.IncrBy("a", 10)) },
		func() string { return put(db.Set("a", []byte("x"), SetOptions{IfEqual: val("11"), TTL: time.Hour})) },
		func() string { return num(db.IncrBy("a", 1)) },
		func() string { return num(db.Delete("a", "a", "flushed")) },
		func() string { return put(db.Set("a", []byte("3"), SetOptions{XX: true})) },
		func() string { return num(db.Delete("a", "flushed")) },
		func() string { return num(db.IncrBy("flushed", 5)) },
		func() string { return put(db.Expire("flushed", time.Now().Add(-time.Second))) },
		func() string { return put(db.Persist("flushed")) },
	}
	want := [11]string{
		"true <nil>", "false <nil>", "11 <nil>", "true <nil>", "0 " + ErrNotInteger.Error(), "2 <nil>",
		"false <nil>", "0 <nil>", "5 <nil>", "true <nil>", "false <nil>",
	}
	for i, step := range steps {
		wg.run(func() { got[i] = step() })
		eventually(t, "the request is queued", func() bool { return db.queued() == i+2 })
	}
	g.held.Store(false)
	close(g.release)
	wg.Wait()
	if got != want {
		t.Errorf("got  %q\nwant %q", got, want)
	}
	if n := db.Stats().WriteBatches - before.WriteBatches; n != 2 {
		t.Errorf("the requests took %d batches, not 2: the test did not test a group", n)
	}
	want2 := map[string]string{"first": ""}
	wantDump(t, db, want2)
	wantDump(t, reopen(t, db), want2)
}

func TestConcurrentIncrements(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever, MemtableBytes: 20 << 10})
	const workers, each = 16, 500
	var wg group
	var locks, winners atomic.Int64
	for w := range workers {
		wg.run(func() {
			for i := range each {
				if _, err := db.IncrBy("n", 1); err != nil {
					t.Error(err)
				}
				if ok, _ := db.Set(fmt.Sprint("once", i), []byte{byte(w)}, SetOptions{NX: true}); ok {
					winners.Add(1)
				}
				// A lock: only the holder may release it.
				me := []byte(fmt.Sprint(w, "/", i))
				if ok, _ := db.Set("lock", me, SetOptions{NX: true}); ok {
					if locks.Add(1) != 1 {
						t.Error("two holders")
					}
					locks.Add(-1)
					if ok, err := db.DeleteIfEqual("lock", me); !ok || err != nil {
						t.Errorf("release: %v, %v", ok, err)
					}
				}
			}
		})
	}
	wg.Wait()
	wantGet(t, db, "n", strconv.Itoa(workers*each))
	if winners.Load() != each {
		t.Errorf("%d NX winners for %d keys", winners.Load(), each)
	}
}

func faulty(t *testing.T, opts Options) (*DB, *vfs.FaultFS) {
	t.Helper()
	ffs := vfs.NewFaultFS(vfs.OS())
	opts.FS = ffs
	if opts.Dir == "" {
		opts.Dir = t.TempDir()
	}
	return mustOpen(t, opts), ffs
}

func TestAppendFailureIsRolledBack(t *testing.T) {
	for _, after := range []int{0, 1, 30} {
		t.Run(fmt.Sprint(after), func(t *testing.T) {
			db, ffs := faulty(t, Options{})
			mustPut(t, db, "before", "1")
			size := db.Stats().WALBytes
			fault := ffs.Add(vfs.FaultRule{Op: vfs.OpWrite, Path: "sider.wal.*", ShortWrite: after, Err: syscall.ENOSPC})
			for range 3 {
				err := db.Put("lost", []byte(strings.Repeat("x", 100)), 0)
				wantErr(t, err, ErrStorage)
				wantErr(t, err, syscall.ENOSPC)
				if errors.Is(err, ErrReadOnly) {
					t.Fatalf("a rolled back append reports read-only: %v", err)
				}
			}
			ok, err := db.Set("before", []byte("2"), SetOptions{XX: true})
			if ok || !errors.Is(err, ErrStorage) {
				t.Fatalf("Set = %v, %v", ok, err)
			}
			wantDump(t, db, map[string]string{"before": "1"})
			wantErr(t, db.Health(), ErrStorage)
			wantErr(t, db.Health(), syscall.ENOSPC)
			if n := db.Stats().WriteFailures; n != 4 {
				t.Errorf("%d refused writes counted, want 4", n)
			}
			if got := db.Stats().WALBytes; got != size {
				t.Errorf("WAL grew from %d to %d", size, got)
			}
			fault.Disable()
			// Nobody may be writing while the database reports that it is not ready.
			eventually(t, "the database notices that writes work", func() bool { return db.Health() == nil })
			mustPut(t, db, "after", "3")
			want := map[string]string{"before": "1", "after": "3"}
			wantDump(t, db, want)
			db = reopen(t, db)
			wantDump(t, db, want)
			if s := db.Stats(); s.RecoveryDropped != 0 || s.RecoveredRecords != 2 {
				t.Errorf("recovery: %+v", s)
			}
		})
	}
}

func wantReadOnly(t *testing.T, db *DB, cause error) {
	t.Helper()
	wantErr(t, db.Health(), ErrReadOnly)
	wantErr(t, db.Health(), cause)
	wantErr(t, db.Put("k2", nil, 0), ErrReadOnly)
	_, err := db.Delete("nothing")
	wantErr(t, err, ErrReadOnly)
	_, err = db.ClearPrefix("")
	wantErr(t, err, ErrReadOnly)
	_, err = db.IncrBy("n", 1)
	wantErr(t, err, ErrReadOnly)
}

func TestFailedRollbackStopsWrites(t *testing.T) {
	db, ffs := faulty(t, Options{})
	mustPut(t, db, "k", "v")
	ffs.Add(vfs.FaultRule{Op: vfs.OpWrite, Path: "sider.wal.*", ShortWrite: 5})
	truncate := ffs.Add(vfs.FaultRule{Op: vfs.OpTruncate})
	wantErr(t, db.Put("lost", nil, 0), ErrStorage)
	if truncate.Fired() == 0 {
		t.Fatal("no rollback was attempted")
	}
	wantReadOnly(t, db, vfs.ErrInjected)
	wantDump(t, db, map[string]string{"k": "v"})
	db.Close()
	db = mustOpen(t, Options{Dir: db.opts.Dir})
	wantDump(t, db, map[string]string{"k": "v"})
	if n := db.Stats().RecoveryDropped; n != 5 {
		t.Errorf("dropped %d bytes, want 5", n)
	}
}

func TestSyncFailureStopsWrites(t *testing.T) {
	db, ffs := faulty(t, Options{})
	mustPut(t, db, "k", "v")
	mustPut(t, db, "flushed", "v")
	must(t, db.Flush(bg))
	mustPut(t, db, "k", "w")
	fault := ffs.Add(vfs.FaultRule{Op: vfs.OpSync, Path: "sider.wal.*"})
	err := db.Put("lost", []byte("x"), 0)
	wantErr(t, err, ErrStorage)
	fault.Disable() // the disk recovering must not matter
	wantReadOnly(t, db, vfs.ErrInjected)
	want := map[string]string{"k": "w", "flushed": "v"}
	wantDump(t, db, want)
	if fault.Fired() != 1 {
		t.Errorf("sync was tried %d times", fault.Fired())
	}
	wantErr(t, db.Close(), ErrReadOnly)
	db = mustOpen(t, Options{Dir: db.opts.Dir})
	got := dump(t, db)
	delete(got, "lost") // may or may not have survived
	if diff := diffMaps(got, want); diff != "" {
		t.Fatal(diff)
	}
	mustPut(t, db, "k", "writable again")
}

// All requests of a group whose sync fails must fail, including one whose
// answer rests on an unsynced write.
func TestSyncFailureFailsWholeGroup(t *testing.T) {
	g := newGateFS()
	ffs := vfs.NewFaultFS(g)
	db := mustOpen(t, Options{Dir: t.TempDir(), FS: ffs})
	fault := ffs.Add(vfs.FaultRule{Op: vfs.OpSync, Path: "sider.wal.*"})
	fault.Disable()
	g.held.Store(true)
	var wg group
	wg.run(func() { db.Put("first", nil, 0) })
	<-g.waiting
	var errs [3]error
	wg.run(func() { errs[0] = db.Put("a", nil, 0) })
	eventually(t, "queued", func() bool { return db.queued() == 2 })
	wg.run(func() { _, errs[1] = db.Set("a", nil, SetOptions{NX: true}) })
	eventually(t, "queued", func() bool { return db.queued() == 3 })
	wg.run(func() { _, errs[2] = db.Delete("nothing") })
	eventually(t, "queued", func() bool { return db.queued() == 4 })
	fault.Enable()
	g.held.Store(false)
	close(g.release)
	wg.Wait()
	for i, err := range errs {
		if !errors.Is(err, ErrStorage) {
			t.Errorf("request %d: %v", i, err)
		}
	}
	wantDump(t, db, map[string]string{"first": ""})
}

func TestIntervalSync(t *testing.T) {
	db, ffs := faulty(t, Options{Sync: SyncInterval, SyncInterval: 5 * time.Millisecond})
	mustPut(t, db, "k", "v")
	eventually(t, "the background sync ran", func() bool { return db.Stats().WALSyncs == 1 })
	time.Sleep(30 * time.Millisecond)
	if n := db.Stats().WALSyncs; n != 1 {
		t.Errorf("%d syncs with nothing new to sync", n)
	}
	ffs.Add(vfs.FaultRule{Op: vfs.OpSync, Path: "sider.wal.*"})
	mustPut(t, db, "k", "w")
	eventually(t, "the failed sync is noticed", func() bool { return db.Health() != nil })
	wantReadOnly(t, db, vfs.ErrInjected)
	wantGet(t, db, "k", "w")
}

func TestSyncNeverStillSyncsOnRotation(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever})
	mustPut(t, db, "k", "v")
	if n := db.Stats().WALSyncs; n != 0 {
		t.Fatalf("%d syncs", n)
	}
	must(t, db.Flush(bg))
	if n := db.Stats().WALSyncs; n != 1 {
		t.Fatalf("%d syncs after rotation, want 1", n)
	}
}

func fill(i int) (string, string) {
	return fmt.Sprintf("key%05d", i), strings.Repeat(strconv.Itoa(i%10), 200)
}

func TestFailingFlush(t *testing.T) {
	for _, rule := range []vfs.FaultRule{
		{Op: vfs.OpOpen, Path: "*.sst"},
		{Op: vfs.OpWrite, Path: "*.sst", ShortWrite: 10},
		{Op: vfs.OpSync, Path: "*.sst"},
		{Op: vfs.OpWrite, Path: "MANIFEST.tmp"},
		{Op: vfs.OpSync, Path: "MANIFEST.tmp"},
		{Op: vfs.OpRename},
		{Op: vfs.OpRename, After: true},
	} {
		t.Run(fmt.Sprintf("%s %s %v", rule.Op, rule.Path, rule.After), func(t *testing.T) {
			db, ffs := faulty(t, Options{Sync: SyncNever, MemtableBytes: 4 << 10})
			fault := ffs.Add(rule)
			cause := vfs.ErrInjected
			if rule.ShortWrite > 0 {
				cause = syscall.ENOSPC
			}
			want := map[string]string{}
			var err error
			for i := 0; err == nil; i++ {
				if i > 1000 {
					t.Fatal("writes never started failing")
				}
				k, v := fill(i)
				if err = db.Put(k, []byte(v), 0); err == nil {
					want[k] = v
				}
			}
			wantErr(t, err, ErrStorage)
			wantErr(t, err, cause)
			if errors.Is(err, ErrReadOnly) {
				t.Fatalf("flush failure reports read-only: %v", err)
			}
			wantErr(t, db.Health(), ErrStorage)
			wantErr(t, db.Flush(bg), ErrStorage)
			s := db.Stats()
			if s.ImmutableMemtables != maxImmutables || s.FlushFailures == 0 || s.Flushes != 0 {
				t.Fatalf("%+v", s)
			}
			if n := len(glob(t, db.opts.Dir, "sider.wal.*")); n != maxImmutables+1 {
				t.Fatalf("%d WAL segments for %d memtables", n, maxImmutables+1)
			}
			wantDump(t, db, want)

			// Closing must not wait for the flush, and nothing may be lost.
			start := time.Now()
			must(t, db.Close())
			if d := time.Since(start); d > 5*time.Second {
				t.Errorf("Close took %v", d)
			}
			fault.Disable()
			db = mustOpen(t, db.opts)
			wantDump(t, db, want)

			// It recovers by itself once the fault goes away.
			eventually(t, "the recovered memtables are flushed", func() bool { return db.Stats().ImmutableMemtables == 0 })
			fault.Enable()
			mustPut(t, db, "more", "1")
			want["more"] = "1"
			wantErr(t, db.Flush(bg), ErrStorage)
			fault.Disable()
			eventually(t, "the flush was retried", func() bool { return db.Stats().ImmutableMemtables == 0 })
			must(t, db.Health())
			mustPut(t, db, "again", "2")
			want["again"] = "2"
			must(t, db.Flush(bg))
			wantDump(t, db, want)
			db = reopen(t, db)
			wantDump(t, db, want)
			if n := db.Stats().RecoveredRecords; n != 0 {
				t.Errorf("%d records left in the WAL after a flush", n)
			}
		})
	}
}

// A flush that hangs rather than fails must not hang writers for ever.
func TestStalledFlushTimesOut(t *testing.T) {
	g := &stuckTableFS{FS: vfs.OS(), release: make(chan struct{})}
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever, MemtableBytes: 1 << 10, FS: g})
	defer close(g.release)
	db.stallTimeout = 100 * time.Millisecond
	var err error
	for i := 0; err == nil && i < 1000; i++ {
		k, v := fill(i)
		err = db.Put(k, []byte(v), 0)
	}
	wantErr(t, err, ErrStorage)
	ctx, cancel := context.WithTimeout(bg, 10*time.Millisecond)
	defer cancel()
	if err := db.Flush(ctx); err == nil {
		t.Error("Flush succeeded")
	}
}

type stuckTableFS struct {
	vfs.FS
	release chan struct{}
}

func (s *stuckTableFS) OpenFile(name string, flag int, perm fs.FileMode) (vfs.File, error) {
	if strings.HasSuffix(name, ".sst") {
		<-s.release
	}
	return s.FS.OpenFile(name, flag, perm)
}

func TestCloseInterruptsStalledWriters(t *testing.T) {
	db, ffs := faulty(t, Options{Sync: SyncNever, MemtableBytes: 1 << 10})
	ffs.Add(vfs.FaultRule{Op: vfs.OpWrite, Path: "*.sst"})
	var wg group
	for w := range 8 {
		wg.run(func() {
			for i := 0; ; i++ {
				err := db.Put(fmt.Sprint(w, "-", i), make([]byte, 100), 0)
				if errors.Is(err, ErrClosed) {
					return
				}
				if err != nil && !errors.Is(err, ErrStorage) {
					t.Error(err)
				}
			}
		})
	}
	eventually(t, "memtables pile up", func() bool { return db.Stats().ImmutableMemtables == maxImmutables })
	must(t, db.Close())
	wg.Wait()
}

func TestSegmentCreationFailure(t *testing.T) {
	db, ffs := faulty(t, Options{})
	mustPut(t, db, "k", "1")
	for _, rule := range []vfs.FaultRule{
		{Op: vfs.OpOpen, Path: "sider.wal.*", Nth: 1},
		{Op: vfs.OpOpen, Path: "sider.wal.*", Nth: 1, After: true},
		{Op: vfs.OpWrite, Path: "sider.wal.*", Nth: 1, ShortWrite: 3},
		{Op: vfs.OpSync, Path: "sider.wal.*", Nth: 2}, // the first is of the old segment
		{Op: vfs.OpSyncDir, Nth: 1},
	} {
		fault := ffs.Add(rule)
		wantErr(t, db.Flush(bg), ErrStorage)
		fault.Disable()
		wantErr(t, db.Health(), ErrStorage)
		if n := len(glob(t, db.opts.Dir, "sider.wal.*")); n != 1 {
			t.Fatalf("%v: %d segments left", rule, n)
		}
		mustPut(t, db, "k", "2")
	}
	eventually(t, "the database notices that writes work", func() bool { return db.Health() == nil })
	must(t, db.Flush(bg))
	wantDump(t, reopen(t, db), map[string]string{"k": "2"})

	// If the leftover cannot be removed, appending has to stop.
	db, ffs = faulty(t, Options{})
	mustPut(t, db, "k", "1")
	ffs.Add(vfs.FaultRule{Op: vfs.OpSync, Path: "sider.wal.*", Nth: 2})
	ffs.Add(vfs.FaultRule{Op: vfs.OpRemove})
	wantErr(t, db.Flush(bg), ErrStorage)
	wantReadOnly(t, db, vfs.ErrInjected)
	db.Close()
	wantDump(t, mustOpen(t, Options{Dir: db.opts.Dir}), map[string]string{"k": "1"})
}

func TestReadErrorFailsOnlyThatRequest(t *testing.T) {
	db, ffs := faulty(t, Options{Sync: SyncNever})
	mustPut(t, db, "k", "1")
	must(t, db.Flush(bg))
	fault := ffs.Add(vfs.FaultRule{Op: vfs.OpRead, Path: "*.sst", Err: syscall.EIO})
	_, err := db.Get("k")
	wantErr(t, err, syscall.EIO)
	_, err = db.IncrBy("k", 1)
	wantErr(t, err, syscall.EIO)
	_, err = db.Delete("k")
	wantErr(t, err, syscall.EIO)
	_, err = db.Count("")
	wantErr(t, err, syscall.EIO)
	_, err = db.ClearPrefix("")
	wantErr(t, err, syscall.EIO)
	mustPut(t, db, "other", "2")
	must(t, db.Health())
	fault.Disable()
	wantDump(t, db, map[string]string{"k": "1", "other": "2"})
}

func TestPutAll(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir()})
	mustPut(t, db, "a", "old")
	must(t, db.PutAll(nil))
	wantErr(t, db.PutAll([]KeyValue{{"a", []byte("new")}, {"", nil}}), ErrEmptyKey)
	wantErr(t, db.PutAll([]KeyValue{{"a", []byte("new")}, {"b", make([]byte, 16<<20+1)}}), ErrValueTooLarge)
	wantDump(t, db, map[string]string{"a": "old"})

	before := db.Stats().WALSyncs
	pairs := []KeyValue{{"a", []byte("1")}, {"b", nil}, {"a", []byte("2")}}
	want := map[string]string{"a": "2", "b": ""}
	for i := range 5000 {
		k := fmt.Sprintf("k%04d", i)
		pairs, want[k] = append(pairs, KeyValue{k, []byte(k)}), k
	}
	must(t, db.PutAll(pairs))
	if n := db.Stats().WALSyncs - before; n != 1 {
		t.Errorf("PutAll took %d syncs", n)
	}
	wantDump(t, db, want)
	wantDump(t, reopen(t, db), want)
}

func TestPutAllIsAtomicForReaders(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever, MemtableBytes: 20 << 10})
	keys := []string{"a", "b", "c", "d"}
	put := func(i int) {
		var pairs []KeyValue
		for _, k := range keys {
			pairs = append(pairs, KeyValue{k, []byte(strconv.Itoa(i))})
		}
		if err := db.PutAll(pairs); err != nil {
			t.Error(err)
		}
	}
	put(0)
	var done atomic.Bool
	var wg group
	defer wg.Wait()
	wg.run(func() {
		for i := range 3000 {
			put(i)
		}
		done.Store(true)
	})
	for !done.Load() {
		entries, _, err := db.Scan(ScanOptions{})
		must(t, err)
		for _, e := range entries {
			if len(entries) != len(keys) || string(e.Value) != string(entries[0].Value) {
				t.Fatalf("a reader saw half a PutAll: %v", entries)
			}
		}
	}
}

// Almost full is not ready either: small writes may still fit in the last block
// of the log while most fail. One probe that succeeds must not leave a trace.
func TestHealthNeedsRoomForMoreThanOneWrite(t *testing.T) {
	db, ffs := faulty(t, Options{Sync: SyncNever})
	mustPut(t, db, "k", "1")
	fault := ffs.Add(vfs.FaultRule{Op: vfs.OpWrite, Path: "sider.wal.*", ShortWrite: 100, Nth: 1})
	wantErr(t, db.Put("lost", nil, 0), ErrStorage)
	full := ffs.Add(vfs.FaultRule{Op: vfs.OpWrite, Path: "sider.wal.*", ShortWrite: 100, Nth: 2})
	fault.Disable()
	mustPut(t, db, "small", "1")
	wantErr(t, db.Health(), ErrStorage)
	eventually(t, "a probe failed", func() bool { return full.Fired() == 1 })
	wantErr(t, db.Health(), ErrStorage)
	eventually(t, "a probe succeeded", func() bool { return db.Health() == nil })
	db = reopen(t, db)
	wantDump(t, db, map[string]string{"k": "1", "small": "1"})
	if n := db.Stats().RecoveryDropped; n != 0 {
		t.Errorf("a probe left %d bytes", n)
	}
}

// The log may have room for a probe, yet not for the writes that fail.
func TestHealthNeedsRoomForTheWriteThatFailed(t *testing.T) {
	db, ffs := faulty(t, Options{Sync: SyncNever})
	// One write fits, whatever its size, and the one after it does not.
	fault := ffs.Add(vfs.FaultRule{Op: vfs.OpWrite, Path: "sider.wal.*", ShortWrite: 100, Nth: 1})
	wantErr(t, db.Put("big", make([]byte, 2*probeSize), 0), ErrStorage)
	fault.Disable()
	second := ffs.Add(vfs.FaultRule{Op: vfs.OpWrite, Path: "sider.wal.*", ShortWrite: 100, Nth: 2})
	eventually(t, "a probe tried more than probeSize", func() bool { return second.Fired() == 1 })
	wantErr(t, db.Health(), ErrStorage)
	eventually(t, "the probe succeeded", func() bool { return db.Health() == nil })
	mustPut(t, db, "big", "1")
	db = reopen(t, db)
	wantDump(t, db, map[string]string{"big": "1"})
	if n := db.Stats().RecoveryDropped; n != 0 {
		t.Errorf("a probe left %d bytes", n)
	}
}

// The interval syncer may fail just before a rotation, which must not take the
// segment for durable: recovery accepts a torn tail only in the newest one.
func TestNoRotationAfterAFailedSync(t *testing.T) {
	db, ffs := faulty(t, Options{Sync: SyncInterval, SyncInterval: time.Hour})
	mustPut(t, db, "k", "1")
	ffs.Add(vfs.FaultRule{Op: vfs.OpSync, Path: "sider.wal.*", Nth: 1})
	if err := db.wal.sync(); err == nil {
		t.Fatal("the sync did not fail")
	}
	wantErr(t, db.Flush(bg), ErrReadOnly)
	wantErr(t, db.Put("k", nil, 0), ErrReadOnly)
	if n := db.wal.num; n != 1 {
		t.Errorf("writing to segment %d", n)
	}
}

// The log is kept longer than what it holds, but only while it is written to.
func TestReservedSpace(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir()})
	name := func(n uint64) string { return segmentName(db.opts.WALPath, n) }
	fileSize := func(n uint64) int64 {
		info, err := os.Stat(name(n))
		must(t, err)
		return info.Size()
	}
	want := map[string]string{}
	lengths := map[int64]bool{}
	for i := range 200 {
		k := fmt.Sprint("k", i)
		mustPut(t, db, k, strings.Repeat("v", 100))
		want[k] = strings.Repeat("v", 100)
		if fileSize(1) <= db.Stats().WALBytes {
			t.Fatalf("write %d: the file has %d bytes for %d", i, fileSize(1), db.Stats().WALBytes)
		}
		lengths[fileSize(1)] = true
	}
	if len(lengths) > 8 {
		t.Errorf("200 writes made the file longer %d times", len(lengths))
	}

	// What a killed process leaves is not damage.
	left := mustOpen(t, Options{Dir: copyDir(t, db.opts.Dir)})
	wantDump(t, left, want)
	if n := left.Stats().RecoveryDropped; n != 0 {
		t.Errorf("%d bytes taken for damage", n)
	}
	if files := glob(t, left.opts.Dir, "*.corrupt-*"); len(files) > 0 {
		t.Errorf("set aside %v", files)
	}

	used := db.Stats().WALBytes
	db.wal.fs = keepFiles{db.fs}
	db.fs = db.wal.fs
	must(t, db.Flush(bg))
	if got := fileSize(1); got != used {
		t.Errorf("a finished segment has %d bytes, want %d", got, used)
	}
	mustPut(t, db, "last", "1")
	used = db.Stats().WALBytes - used
	must(t, db.Close())
	if got := fileSize(2); got != used && got != db.wal.size.Load() {
		t.Errorf("the closed log has %d bytes, want %d", got, used)
	}
}

// keepFiles removes nothing.
type keepFiles struct{ vfs.FS }

func (keepFiles) Remove(string) error { return nil }

// No room to reserve is no reason to refuse a write that fits.
func TestReservingFails(t *testing.T) {
	db, ffs := faulty(t, Options{})
	fault := ffs.Add(vfs.FaultRule{Op: vfs.OpWrite, Path: "sider.wal.*", ShortWrite: 10, Nth: 2})
	for i := range 50 {
		mustPut(t, db, fmt.Sprint("k", i), "v")
	}
	if fault.Fired() != 1 {
		t.Errorf("fired %d times", fault.Fired())
	}
	must(t, db.Health())
	info, err := os.Stat(segmentName(db.opts.WALPath, 1))
	must(t, err)
	if want := db.Stats().WALBytes; info.Size() != want {
		t.Errorf("the log has %d bytes, want %d", info.Size(), want)
	}
	if n, err := reopen(t, db).Count(""); n != 50 || err != nil {
		t.Errorf("%d keys, %v", n, err)
	}
}
