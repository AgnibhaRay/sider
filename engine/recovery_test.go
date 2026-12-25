package engine

import (
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

func copyDir(t testing.TB, src string) string {
	t.Helper()
	dst := t.TempDir()
	must(t, os.CopyFS(dst, os.DirFS(src)))
	return dst
}

func flipByte(t testing.TB, name string, offset int64) {
	t.Helper()
	raw, err := os.ReadFile(name)
	must(t, err)
	if offset < 0 {
		offset += int64(len(raw))
	}
	raw[offset] ^= 0x20
	must(t, os.WriteFile(name, raw, 0o600))
}

// openFails checks that Open reports corruption and changes no file.
func openFails(t *testing.T, opts Options, want error) {
	t.Helper()
	state := func() map[string]string {
		files := map[string]string{}
		must(t, filepath.WalkDir(opts.Dir, func(path string, d os.DirEntry, err error) error {
			if err == nil && d.Type().IsRegular() && d.Name() != lockName {
				raw, _ := os.ReadFile(path)
				files[path] = string(raw)
			}
			return err
		}))
		return files
	}
	before := state()
	opts.Logger = quiet
	db, err := Open(opts)
	if err == nil {
		db.Close()
	}
	wantErr(t, err, want)
	if diff := diffMaps(state(), before); diff != "" {
		t.Errorf("the failed Open changed files: %.200s", diff)
	}
	if _, err := Open(opts); errors.Is(err, ErrLocked) {
		t.Error("the failed Open kept the lock")
	}
}

func TestRecoverTornTail(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, Options{Dir: dir})
	var ends []int64
	for i := range 4 {
		mustPut(t, db, fmt.Sprint("k", i), "value")
		ends = append(ends, db.Stats().WALBytes)
	}
	must(t, db.Close())
	const segment = "sider.wal.000001"
	raw, err := os.ReadFile(filepath.Join(dir, segment))
	must(t, err)
	if int64(len(raw)) != ends[3] {
		t.Fatalf("WAL has %d bytes, want %d", len(raw), ends[3])
	}
	damage := map[string][]byte{
		"zeros": append(raw[:ends[3]:ends[3]], make([]byte, 100)...),
		"junk":  append(raw[:ends[3]:ends[3]], "this is not a record"...),
	}
	for n := int64(0); n < ends[3]; n++ {
		damage[fmt.Sprintf("cut %d", n)] = raw[:n]
	}
	for name, content := range damage {
		want := map[string]string{}
		valid := int64(0)
		if len(content) >= int(walHeaderSize) {
			valid = walHeaderSize
		}
		for i, end := range ends {
			if end <= int64(len(content)) {
				want[fmt.Sprint("k", i)] = "value"
				valid = end
			}
		}
		dir := copyDir(t, dir)
		must(t, os.WriteFile(filepath.Join(dir, segment), content, 0o600))
		db := mustOpen(t, Options{Dir: dir})
		wantDump(t, db, want)
		tail := strings.TrimRight(string(content[valid:]), "\x00") // zeros are reserved space
		if n := db.Stats().RecoveryDropped; n != int64(len(tail)) {
			t.Fatalf("%s: dropped %d, want %d", name, n, len(tail))
		}
		saved := glob(t, dir, segment+".corrupt-*")
		if tail == "" && len(saved) != 0 {
			t.Fatalf("%s: set aside an empty tail", name)
		}
		if tail != "" {
			if len(saved) != 1 {
				t.Fatalf("%s: tail saved in %v", name, saved)
			}
			if got, err := os.ReadFile(saved[0]); err != nil || string(got) != tail {
				t.Fatalf("%s: saved %q, %v; want %q", name, got, err, tail)
			}
		}
		if seq := db.Stats().LastSequence; seq != uint64(len(want)) {
			t.Fatalf("%s: last sequence %d, want %d", name, seq, len(want))
		}
		// What is written next must be readable after another restart.
		mustPut(t, db, "next", "1")
		want["next"] = "1"
		db = reopen(t, db)
		wantDump(t, db, want)
		if s := db.Stats(); s.RecoveryDropped != 0 || s.LastSequence != uint64(len(want)) {
			t.Fatalf("%s: second recovery: %+v", name, s)
		}
		must(t, db.Close())
	}
}

// manySegments leaves a closed database with several WAL segments, each with
// data that is in no table.
func manySegments(t *testing.T) (dir string, want map[string]string) {
	db, ffs := faulty(t, Options{MemtableBytes: 2 << 10, Sync: SyncNever})
	ffs.Add(vfs.FaultRule{Op: vfs.OpOpen, Path: "*.sst"})
	want = map[string]string{}
	for i := 0; db.Stats().ImmutableMemtables < 3; i++ {
		k, v := fill(i)
		mustPut(t, db, k, v)
		want[k] = v
	}
	mustPut(t, db, "last", "1")
	want["last"] = "1"
	must(t, db.Close())
	if n := len(glob(t, db.opts.Dir, "sider.wal.*")); n != 4 {
		t.Fatalf("%d segments", n)
	}
	return db.opts.Dir, want
}

func TestRecoverManySegments(t *testing.T) {
	dir, want := manySegments(t)
	wal := func(dir string, n int) string { return filepath.Join(dir, fmt.Sprintf("sider.wal.%06d", n)) }

	t.Run("intact", func(t *testing.T) {
		for _, bytes := range []int64{0, 2 << 10, 1} {
			db := mustOpen(t, Options{Dir: copyDir(t, dir), MemtableBytes: bytes})
			wantDump(t, db, want)
			seq := db.Stats().LastSequence
			mustPut(t, db, "x", "1")
			if got := db.Stats().LastSequence; got != seq+1 || seq != uint64(len(want)) {
				t.Errorf("sequence went from %d to %d after %d writes", seq, got, len(want))
			}
			must(t, db.Flush(bg))
			eventually(t, "old segments are gone", func() bool { return len(glob(t, db.opts.Dir, "sider.wal.*")) == 1 })
			db = reopen(t, db)
			if n := len(dump(t, db)); n != len(want)+1 {
				t.Errorf("%d keys, want %d", n, len(want)+1)
			}
		}
	})
	for n := 1; n <= 3; n++ {
		t.Run(fmt.Sprintf("segment %d missing", n), func(t *testing.T) {
			dir := copyDir(t, dir)
			must(t, os.Remove(wal(dir, n)))
			openFails(t, Options{Dir: dir}, ErrCorrupt)
		})
		t.Run(fmt.Sprintf("segment %d damaged", n), func(t *testing.T) {
			dir := copyDir(t, dir)
			flipByte(t, wal(dir, n), -20)
			openFails(t, Options{Dir: dir}, ErrCorrupt)
		})
		t.Run(fmt.Sprintf("segment %d cut", n), func(t *testing.T) {
			for _, size := range []int64{0, 3, walHeaderSize, 100} {
				dir := copyDir(t, dir)
				must(t, os.Truncate(wal(dir, n), size))
				openFails(t, Options{Dir: dir}, ErrCorrupt)
			}
		})
	}
	t.Run("all missing", func(t *testing.T) {
		dir := copyDir(t, dir)
		for n := 1; n <= 4; n++ {
			must(t, os.Remove(wal(dir, n)))
		}
		openFails(t, Options{Dir: dir}, ErrCorrupt)
	})
	t.Run("segments swapped", func(t *testing.T) {
		dir := copyDir(t, dir)
		must(t, os.Rename(wal(dir, 1), wal(dir, 9)))
		must(t, os.Rename(wal(dir, 2), wal(dir, 1)))
		must(t, os.Rename(wal(dir, 9), wal(dir, 2)))
		openFails(t, Options{Dir: dir}, ErrCorrupt)
	})
}

func TestCorruptTablesAndManifest(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, Options{Dir: dir, Sync: SyncNever})
	for i := range 300 {
		k, v := fill(i)
		mustPut(t, db, k, v)
	}
	must(t, db.Flush(bg))
	mustPut(t, db, "in-wal", "1")
	must(t, db.Close())
	table := filepath.Base(glob(t, dir, "*.sst")[0])

	broken := map[string]func(dir string){
		"table missing":    func(dir string) { must(t, os.Remove(filepath.Join(dir, table))) },
		"table empty":      func(dir string) { must(t, os.Truncate(filepath.Join(dir, table), 0)) },
		"table cut":        func(dir string) { must(t, os.Truncate(filepath.Join(dir, table), 20000)) },
		"footer flipped":   func(dir string) { flipByte(t, filepath.Join(dir, table), -20) },
		"manifest flipped": func(dir string) { flipByte(t, filepath.Join(dir, manifestName), 12) },
		"manifest empty":   func(dir string) { must(t, os.Truncate(filepath.Join(dir, manifestName), 0)) },
		"manifest missing": func(dir string) { must(t, os.Remove(filepath.Join(dir, manifestName))) },
		"only WAL survives": func(dir string) {
			must(t, os.Remove(filepath.Join(dir, manifestName)))
			must(t, os.Remove(filepath.Join(dir, table)))
		},
	}
	for name, breakIt := range broken {
		t.Run(name, func(t *testing.T) {
			dir := copyDir(t, dir)
			breakIt(dir)
			openFails(t, Options{Dir: dir}, ErrCorrupt)
		})
	}
	t.Run("block flipped", func(t *testing.T) {
		dir := copyDir(t, dir)
		flipByte(t, filepath.Join(dir, table), 100)
		db := mustOpen(t, Options{Dir: dir})
		_, err := db.Get("key00000")
		wantErr(t, err, ErrCorrupt)
		_, _, err = db.Scan(ScanOptions{})
		wantErr(t, err, ErrCorrupt)
		_, err = db.Count("")
		wantErr(t, err, ErrCorrupt)
		_, err = db.Delete("key00000")
		wantErr(t, err, ErrCorrupt)
		wantErr(t, db.Compact(bg), ErrCorrupt)
		if len(glob(t, dir, table)) != 1 {
			t.Error("the damaged table was deleted")
		}
		_, v := fill(299)
		wantGet(t, db, "key00299", v) // other blocks are fine
		mustPut(t, db, "key00000", "rewritten")
		wantGet(t, db, "key00000", "rewritten")
	})
}

func TestOrphansAndForeignFiles(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, Options{Dir: dir})
	mustPut(t, db, "k", "v")
	must(t, db.Flush(bg))
	must(t, db.Close())
	keep := []string{"notes.txt", "7.sst", "x.sst", "backup.db", "sider.wal.old", "sider.wal.000001.corrupt-5", "temp_1.db"}
	remove := []string{"000900.sst", manifestTemp}
	for _, name := range append(append([]string{}, keep...), remove...) {
		must(t, os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o600))
	}
	db = mustOpen(t, Options{Dir: dir})
	wantDump(t, db, map[string]string{"k": "v"})
	for _, name := range keep {
		if len(glob(t, dir, name)) != 1 {
			t.Errorf("%s was removed", name)
		}
	}
	for _, name := range remove {
		if len(glob(t, dir, name)) != 0 {
			t.Errorf("%s was not removed", name)
		}
	}
}

func TestWALOutsideDir(t *testing.T) {
	root := t.TempDir()
	opts := Options{Dir: filepath.Join(root, "db", "data"), WALPath: filepath.Join(root, "wal", "deep", "sider.wal")}
	db := mustOpen(t, opts)
	mustPut(t, db, "k", "v")
	db = reopen(t, db)
	wantDump(t, db, map[string]string{"k": "v"})
	must(t, db.Flush(bg))
	mustPut(t, db, "l", "w")
	must(t, db.Close())
	if n := len(glob(t, opts.Dir, "sider.wal*")); n != 0 {
		t.Errorf("%d WAL files in Dir", n)
	}
	// Pointing at the wrong WAL must not quietly lose what is in the right one.
	openFails(t, Options{Dir: opts.Dir}, ErrCorrupt)
	// Nor may a new database adopt the WAL of another.
	openFails(t, Options{Dir: t.TempDir(), WALPath: opts.WALPath}, ErrCorrupt)
}

// crashWorkload runs until the power fails. It returns, for each key, the
// values a recovered database may have: the last acknowledged one, or that of
// the write that was in progress.
func crashWorkload(fsys vfs.FS, mode SyncMode) (acked map[string]string, pending map[string]string, err error) {
	acked = map[string]string{}
	db, err := Open(Options{Dir: "db/data", WALPath: "db/sider.wal", FS: fsys, Logger: quiet, MemtableBytes: 1500, Sync: mode})
	if err != nil {
		return acked, nil, err
	}
	defer db.Close()
	for i := range 40 {
		k := fmt.Sprint("k", i%7)
		pending = map[string]string{k: strings.Repeat(fmt.Sprint(i, ";"), 20)}
		switch {
		case i == 30:
			if err := db.Compact(bg); err != nil {
				return acked, nil, err
			}
			continue
		case i%9 == 8:
			pending = map[string]string{k: "", "k1": ""} // deleted together
			_, err = db.Delete(k, "k1")
		default:
			err = db.Put(k, []byte(pending[k]), 0)
		}
		if err != nil {
			return acked, pending, err
		}
		for k, v := range pending {
			acked[k] = v
		}
	}
	return acked, nil, db.Close()
}

func checkCrashed(t *testing.T, fsys vfs.FS, acked, pending map[string]string) {
	t.Helper()
	for range 2 { // recovery must be idempotent
		db, err := Open(Options{Dir: "db/data", WALPath: "db/sider.wal", FS: fsys, Logger: quiet})
		if err != nil {
			t.Fatalf("Open after crash: %v", err)
		}
		got := dump(t, db)
		matches := func(apply map[string]string) bool {
			for i := range 7 {
				k := fmt.Sprint("k", i)
				want := acked[k]
				if v, ok := apply[k]; ok {
					want = v
				}
				if got[k] != want {
					return false
				}
			}
			return true
		}
		if !matches(nil) && !matches(pending) {
			t.Fatalf("got %v\nacknowledged %v\nin progress %v", got, acked, pending)
		}
		// It must also be fully usable.
		if err := errors.Join(db.Put("probe", nil, 0), db.Flush(bg), db.Close()); err != nil {
			t.Fatalf("after recovery: %v", err)
		}
	}
}

// Cut the power at every operation the workload performs. With SyncAlways no
// acknowledged write may be lost and the one in progress must be atomic.
func TestPowerLossEverywhere(t *testing.T) {
	full := vfs.NewCrashFS()
	if _, _, err := crashWorkload(full, SyncAlways); err != nil {
		t.Fatal(err)
	}
	// Background work makes the count vary a little between runs.
	total := full.Ops() + 10
	step := int64(1)
	if testing.Short() {
		step = 7
	}
	for n := int64(1); n <= total; n += step {
		c := vfs.NewCrashFS()
		c.SetCrashPoint(n)
		acked, pending, _ := crashWorkload(c, SyncAlways)
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			checkCrashed(t, c.CrashStrict(), acked, pending)
			for seed := range int64(3) {
				checkCrashed(t, c.Crash(rand.New(rand.NewSource(n*1000+seed))), acked, pending)
			}
		})
		if t.Failed() {
			return
		}
	}
}

// Without syncs a power loss may lose recent writes, but must leave a
// database that opens.
func TestPowerLossWithoutSyncs(t *testing.T) {
	for n := int64(1); n < 120; n += 3 {
		c := vfs.NewCrashFS()
		c.SetCrashPoint(n)
		crashWorkload(c, SyncNever)
		for seed := range int64(3) {
			db, err := Open(Options{Dir: "db/data", WALPath: "db/sider.wal", FS: c.Crash(rand.New(rand.NewSource(n*1000 + seed))), Logger: quiet})
			if err != nil {
				t.Fatalf("crash point %d seed %d: %v", n, seed, err)
			}
			dump(t, db)
			must(t, db.Close())
		}
	}
}

// Power lost while recovering from a power loss.
func TestPowerLossDuringRecovery(t *testing.T) {
	c := vfs.NewCrashFS()
	c.SetCrashPoint(45)
	acked, pending, _ := crashWorkload(c, SyncAlways)
	for n := int64(1); n < 60; n++ {
		again := c.Crash(rand.New(rand.NewSource(4)))
		again.SetCrashPoint(n)
		if db, err := Open(Options{Dir: "db/data", WALPath: "db/sider.wal", FS: again, Logger: quiet}); err == nil {
			db.Flush(bg)
			db.Close()
		}
		checkCrashed(t, again.Crash(rand.New(rand.NewSource(n))), acked, pending)
	}
}

// The clock's nanoseconds name the file for a damaged tail; an existing one
// must not be overwritten.
func TestTailFileNameCollision(t *testing.T) {
	clock := newTestClock()
	dir := t.TempDir()
	for i := range 3 {
		db := mustOpen(t, Options{Dir: dir, Now: clock.Now})
		must(t, db.Close())
		f, err := os.OpenFile(filepath.Join(dir, "sider.wal.000001"), os.O_WRONLY|os.O_APPEND, 0)
		must(t, err)
		io.WriteString(f, fmt.Sprint("junk", i))
		f.Close()
	}
	mustOpen(t, Options{Dir: dir, Now: clock.Now})
	seen := map[string]bool{}
	for _, name := range glob(t, dir, "*.corrupt-*") {
		raw, _ := os.ReadFile(name)
		seen[string(raw)] = true
	}
	if len(seen) != 3 {
		t.Errorf("tails kept: %v", seen)
	}
}

// lazyFS claims to sync directories and the WAL without doing so, which leaves
// things as a process does that dies just before those syncs.
type lazyFS struct{ vfs.FS }

type lazyFile struct{ vfs.File }

func (lazyFile) Sync() error        { return nil }
func (lazyFile) SyncData() error    { return nil }
func (lazyFS) SyncDir(string) error { return nil }
func (l lazyFS) OpenFile(name string, flag int, perm os.FileMode) (vfs.File, error) {
	f, err := l.FS.OpenFile(name, flag, perm)
	if err != nil || !strings.Contains(name, defaultWAL) {
		return f, err
	}
	return lazyFile{f}, nil
}

// A process can find files that its predecessor wrote but did not live to sync.
// Building on them must make them durable.
func TestPowerLossAfterProcessCrash(t *testing.T) {
	for _, write := range []bool{false, true} {
		c := vfs.NewCrashFS()
		must(t, c.MkdirAll("db/data", 0o700))
		must(t, errors.Join(c.SyncDir("/"), c.SyncDir("db")))
		opts := Options{Dir: "db/data", WALPath: "db/sider.wal", FS: lazyFS{c}, Logger: quiet}
		db := mustOpen(t, opts)
		mustPut(t, db, "unsynced", "1")
		must(t, db.Close())
		opts.FS = c
		db = mustOpen(t, opts)
		want := map[string]string{"unsynced": "1"} // seen now, so it has to stay
		wantDump(t, db, want)
		if write {
			mustPut(t, db, "acked", "2")
			want["acked"] = "2"
		}
		opts.FS = c.CrashStrict()
		wantDump(t, mustOpen(t, opts), want)
	}
}

// Guarantee 7: once the tail has been cut off, its copy must be durable.
func TestTailCopySurvivesPowerLoss(t *testing.T) {
	c := vfs.NewCrashFS()
	opts := Options{Dir: "db", FS: c, Logger: quiet}
	db := mustOpen(t, opts)
	mustPut(t, db, "k", "v")
	must(t, db.Close())
	const junk = "damaged bytes"
	f, err := c.OpenFile("db/sider.wal.000001", os.O_WRONLY|os.O_APPEND, 0)
	must(t, err)
	_, err = io.WriteString(f, junk)
	must(t, errors.Join(err, f.Sync(), f.Close()))
	for n := int64(1); n < 12; n++ {
		c := c.CrashStrict()
		opts.FS = c
		c.SetCrashPoint(n)
		if db, err := Open(opts); err == nil {
			db.Close()
		}
		after := c.CrashStrict()
		read := func(name string) string {
			f, err := after.OpenFile("db/"+name, os.O_RDONLY, 0)
			must(t, err)
			defer f.Close()
			raw, err := io.ReadAll(f)
			must(t, err)
			return string(raw)
		}
		found := strings.HasSuffix(read("sider.wal.000001"), junk)
		entries, err := after.ReadDir("db")
		must(t, err)
		for _, e := range entries {
			found = found || strings.Contains(e.Name(), ".corrupt-") && read(e.Name()) == junk
		}
		if !found {
			t.Fatalf("crash at operation %d lost the damaged tail", n)
		}
	}
}

// dirLogFS records which new directories have not had their name synced.
type dirLogFS struct {
	vfs.FS
	unsynced map[string]bool
}

func (d dirLogFS) MkdirAll(dir string, perm os.FileMode) error {
	for p := dir; ; p = filepath.Dir(p) {
		if _, err := os.Stat(p); err == nil {
			break
		}
		d.unsynced[p] = true
	}
	return d.FS.MkdirAll(dir, perm)
}

func (d dirLogFS) SyncDir(dir string) error {
	for p := range d.unsynced {
		if filepath.Dir(p) == dir {
			delete(d.unsynced, p)
		}
	}
	return d.FS.SyncDir(dir)
}

func TestNewDirectoriesAreSynced(t *testing.T) {
	root := t.TempDir()
	d := dirLogFS{vfs.OS(), map[string]bool{}}
	db := mustOpen(t, Options{Dir: filepath.Join(root, "a", "b", "c"), WALPath: filepath.Join(root, "w", "x", "wal"), FS: d})
	must(t, db.Close())
	for _, dir := range []string{"a/b/c", "w/x"} {
		if _, err := os.Stat(filepath.Join(root, dir)); err != nil {
			t.Error(err)
		}
	}
	if len(d.unsynced) != 0 {
		t.Errorf("names never synced: %v", d.unsynced)
	}
}

// After a failed fsync Linux still shows what it did not write, and never writes
// it. The next process must not append behind that and call it durable.
func TestRestartAfterFailedSync(t *testing.T) {
	for _, mode := range []SyncMode{SyncAlways, SyncInterval, SyncNever} {
		disk := vfs.NewCrashFS()
		ffs := vfs.NewFaultFS(disk)
		opts := Options{Dir: "db", FS: ffs, Logger: quiet, Sync: mode, SyncInterval: time.Hour}
		db := mustOpen(t, opts)
		fault := ffs.Add(vfs.FaultRule{Op: vfs.OpSync, Path: "sider.wal.*"})
		for i := range 10 {
			if err := db.Put(fmt.Sprint("old", i), make([]byte, 5000), 0); mode != SyncAlways {
				must(t, err)
			}
		}
		if db.Close() == nil {
			t.Fatalf("mode %d: Close hid the failed sync", mode)
		}
		if fault.Fired() == 0 {
			t.Fatalf("mode %d: no sync failed", mode)
		}

		disk = disk.Restart()
		opts.FS, opts.Sync = disk, SyncAlways
		db = mustOpen(t, opts)
		for i := range 100 {
			mustPut(t, db, fmt.Sprint("new", i), "v")
		}
		want := dump(t, db)
		opts.FS = disk.CrashStrict()
		db = mustOpen(t, opts)
		if diff := diffMaps(dump(t, db), want); diff != "" {
			t.Errorf("mode %d: %.200s", mode, diff)
		}
	}
}

// walFiles returns the contents of everything next to a WAL path.
func walFiles(t *testing.T, walPath string) map[string]string {
	t.Helper()
	files := map[string]string{}
	for _, name := range glob(t, filepath.Dir(walPath), filepath.Base(walPath)+"*") {
		raw, err := os.ReadFile(name)
		must(t, err)
		files[name] = string(raw)
	}
	return files
}

// refuses checks that Open fails and leaves the WAL alone.
func refuses(t *testing.T, opts Options) {
	t.Helper()
	before := walFiles(t, opts.WALPath)
	opts.Logger = quiet
	db, err := Open(opts)
	if err == nil {
		db.Close()
	}
	wantErr(t, err, ErrCorrupt)
	if diff := diffMaps(walFiles(t, opts.WALPath), before); diff != "" {
		t.Fatalf("the refused Open changed the WAL: %.200s", diff)
	}
}

// Two databases, running or not, must never share a WAL path, not even while the
// log of the first is empty.
func TestWALOfAnotherDatabase(t *testing.T) {
	for _, running := range []bool{true, false} {
		for _, empty := range []bool{true, false} {
			t.Run(fmt.Sprintf("running %v, empty %v", running, empty), func(t *testing.T) {
				root := t.TempDir()
				at := func(name string) string { return filepath.Join(root, name) }
				opts := Options{Dir: at("first"), WALPath: at("sider.wal")}
				db := mustOpen(t, opts)
				want := map[string]string{"k": "v"}
				mustPut(t, db, "k", "v")
				must(t, db.Checkpoint(bg, at("backup"))) // flushes
				if !empty {
					mustPut(t, db, "l", "w")
					want["l"] = "w"
				}

				// Used once with its own log, a restored copy refers to a segment too.
				must(t, os.CopyFS(at("restored"), os.DirFS(at("backup"))))
				restored := mustOpen(t, Options{Dir: at("restored"), WALPath: at("restored.wal")})
				mustPut(t, restored, "note", "restored")
				must(t, restored.Flush(bg))
				must(t, restored.Close())

				if !running {
					must(t, db.Close())
				}
				for _, dir := range []string{"backup", "restored", "new"} {
					refuses(t, Options{Dir: at(dir), WALPath: opts.WALPath})
				}
				if running {
					mustPut(t, db, "m", "x")
					want["m"] = "x"
					must(t, db.Close())
				}
				db = mustOpen(t, opts)
				wantDump(t, db, want)
			})
		}
	}
}

// The sequence numbers of a restored copy continue those of the original, so
// they cannot tell the two logs apart.
func TestOldWALIsNotReplayedIntoRestoredCopy(t *testing.T) {
	root := t.TempDir()
	at := func(name string) string { return filepath.Join(root, name) }
	db := mustOpen(t, Options{Dir: at("data"), WALPath: at("sider.wal")})
	for i := range 20 {
		mustPut(t, db, fmt.Sprint("acct", i), "100")
	}
	must(t, db.Checkpoint(bg, at("restored")))
	if _, err := db.ClearPrefix("acct"); err != nil { // the mistake
		t.Fatal(err)
	}
	must(t, db.Close())
	db = mustOpen(t, Options{Dir: at("restored"), WALPath: at("restored.wal")})
	mustPut(t, db, "note", "ok")
	want := dump(t, db)
	must(t, db.Flush(bg))
	must(t, db.Close())
	refuses(t, Options{Dir: at("restored"), WALPath: at("sider.wal")})
	wantDump(t, mustOpen(t, Options{Dir: at("restored"), WALPath: at("restored.wal")}), want)
}

// A segment cut off while it was being created has no owner. If this database
// has never tried to create one, it is not ours.
func TestTornSegmentOfAnotherDatabase(t *testing.T) {
	root := t.TempDir()
	opts := Options{Dir: filepath.Join(root, "db"), WALPath: filepath.Join(root, "sider.wal")}
	must(t, os.WriteFile(opts.WALPath+".000001", []byte("SID"), 0o600))
	refuses(t, opts)
}

// Each copy of a backup becomes a database of its own.
func TestCopiesOfABackupDiffer(t *testing.T) {
	root := t.TempDir()
	at := func(name string) string { return filepath.Join(root, name) }
	db := mustOpen(t, Options{Dir: at("data")})
	mustPut(t, db, "k", "v")
	must(t, db.Checkpoint(bg, at("one")))
	must(t, os.CopyFS(at("two"), os.DirFS(at("one"))))
	one := mustOpen(t, Options{Dir: at("one"), WALPath: at("sider.wal")})
	must(t, one.Close())
	refuses(t, Options{Dir: at("two"), WALPath: at("sider.wal")})
}

// A segment that appears where ours should go belongs to someone else and must
// not be deleted.
func TestForeignSegmentInTheWay(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir()})
	mustPut(t, db, "k", "v")
	foreign := filepath.Join(db.opts.Dir, "sider.wal.000002")
	must(t, os.WriteFile(foreign, []byte("not ours"), 0o600))
	wantErr(t, db.Flush(bg), ErrStorage)
	if raw, err := os.ReadFile(foreign); err != nil || string(raw) != "not ours" {
		t.Fatalf("foreign segment: %q, %v", raw, err)
	}
	mustPut(t, db, "l", "w")
	wantDump(t, db, map[string]string{"k": "v", "l": "w"})
	must(t, os.Remove(foreign))
	must(t, db.Flush(bg))
}
