package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

// noWait is a context for Next that only returns what is there.
func noWait() context.Context {
	ctx, cancel := context.WithCancel(bg)
	cancel()
	return ctx
}

func lastSeq(db *DB) uint64 { return db.Stats().LastSequence }

// follow applies everything that r has.
func follow(t testing.TB, r *LogReader, replica *DB) {
	t.Helper()
	for {
		records, err := r.Next(noWait())
		if errors.Is(err, context.Canceled) {
			return
		}
		must(t, err)
		must(t, replica.Apply(records))
		if got := lastSeq(replica); got != r.Sequence() {
			t.Fatalf("the replica is at %d after records up to %d", got, r.Sequence())
		}
	}
}

func mustRead(t testing.TB, db *DB, after uint64) *LogReader {
	t.Helper()
	r, err := db.ReadLog(after)
	if err != nil {
		t.Fatalf("ReadLog(%d): %v", after, err)
	}
	t.Cleanup(r.Close)
	return r
}

func TestReadLogFromAnywhere(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), MemtableEntries: 5, KeepLogBytes: 1 << 20})
	ends := map[uint64]bool{0: true}
	for i := range 40 {
		if i%4 == 3 {
			must(t, db.PutAll([]KeyValue{{"a", []byte{byte(i)}}, {"b", nil}, {fmt.Sprint(i), []byte("x")}}))
		} else {
			mustPut(t, db, fmt.Sprint("k", i%9), strings.Repeat("v", i))
		}
		ends[lastSeq(db)] = true
	}
	must(t, db.Flush(bg))
	check := func(db *DB) {
		t.Helper()
		for after := range lastSeq(db) + 3 {
			r, err := db.ReadLog(after)
			if !ends[after] {
				wantErr(t, err, ErrLogGone)
				continue
			}
			must(t, err)
			seq := after
			for {
				records, err := r.Next(noWait())
				if errors.Is(err, context.Canceled) {
					break
				}
				must(t, err)
				for len(records) > 0 {
					size := recordHeaderSize + int(le.Uint32(records[4:]))
					first, ops, err := decodePayload(records[recordHeaderSize:size], nil)
					must(t, err)
					if first != seq+1 {
						t.Fatalf("from %d: record %d follows %d", after, first, seq)
					}
					seq += uint64(len(ops))
					records = records[size:]
				}
			}
			if seq != lastSeq(db) || r.Sequence() != seq {
				t.Fatalf("from %d: read up to %d (says %d) of %d", after, seq, r.Sequence(), lastSeq(db))
			}
			r.Close()
		}
	}
	check(db)
	if n := len(glob(t, db.opts.Dir, "sider.wal.*")); n < 5 {
		t.Fatalf("only %d segments were kept", n)
	}
	db = reopen(t, db)
	check(db)
	must(t, db.KeepLog(0, 0))
	if n := len(glob(t, db.opts.Dir, "sider.wal.*")); n != 1 {
		t.Fatalf("%d segments are left", n)
	}
	_, err := db.ReadLog(0)
	wantErr(t, err, ErrLogGone)
	mustRead(t, db, lastSeq(db))
}

// The size of what is kept is limited. For a reader that needs it there is another
// limit, or none.
func TestKeptLogIsLimited(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), MemtableBytes: 4000, KeepLogBytes: 20000})
	fill := func(n int) {
		for range n {
			mustPut(t, db, "k", strings.Repeat("v", 500))
		}
		must(t, db.Flush(bg))
	}
	fill(200)
	if n := db.Stats().WALBytes; n < 10000 || n > 26000 {
		t.Fatalf("%d bytes of log were kept", n)
	}
	slow, gone := mustRead(t, db, lastSeq(db)), mustRead(t, db, lastSeq(db))
	gone.Release()
	fill(200)
	if n := db.Stats().WALBytes; n < 100000 {
		t.Fatalf("only %d bytes of log were kept for a reader", n)
	}
	for {
		if _, err := slow.Next(noWait()); err != nil {
			wantErr(t, err, context.Canceled)
			break
		}
	}
	if slow.Sequence() != 400 {
		t.Fatalf("read up to %d", slow.Sequence())
	}
	fill(10)
	if n := db.Stats().WALBytes; n > 26000 {
		t.Fatalf("%d bytes of log are kept once the reader is past them", n)
	}
	for {
		if _, err := gone.Next(noWait()); err != nil {
			wantErr(t, err, ErrLogGone)
			break
		}
	}

	must(t, db.KeepLog(20000, 60000))
	slow = mustRead(t, db, lastSeq(db))
	fill(80)
	if n := db.Stats().WALBytes; n < 40000 {
		t.Fatalf("only %d bytes of log were kept for a reader within its limit", n)
	}
	fill(200)
	if n := db.Stats().WALBytes; n < 40000 || n > 66000 {
		t.Fatalf("%d bytes of log were kept for a reader that is too slow", n)
	}
	for {
		if _, err := slow.Next(noWait()); err != nil {
			wantErr(t, err, ErrLogGone)
			break
		}
	}
}

// Damage in the log is found once. After that the place counts as gone, so that
// whoever needs it can start over from a copy.
func TestReadDamagedLog(t *testing.T) {
	for _, active := range []bool{false, true} {
		disk := vfs.NewCrashFS()
		db := mustOpen(t, Options{Dir: "data", WALPath: "data/wal", FS: disk, KeepLogBytes: 1 << 20, Logger: quiet})
		mustPut(t, db, "k", "0")
		must(t, db.Flush(bg))
		for i := range 20 {
			mustPut(t, db, "k", strings.Repeat("v", 100+i))
		}
		f, err := disk.OpenFile(segmentName("data/wal", db.wal.num), os.O_RDWR, 0)
		must(t, err)
		_, err = f.WriteAt([]byte("damage"), 1000)
		must(t, errors.Join(err, f.Close()))
		if !active {
			must(t, db.Flush(bg))
		}
		mustPut(t, db, "k", "last")
		var failed error
		for r := mustRead(t, db, 1); failed == nil; {
			_, failed = r.Next(noWait())
		}
		wantErr(t, failed, ErrCorrupt)
		_, err = db.ReadLog(1)
		wantErr(t, err, ErrLogGone)
		r, err := db.Snapshot(bg, "data/copy")
		must(t, err)
		if r.Sequence() != 22 {
			t.Errorf("the copy ends at %d", r.Sequence())
		}
		mustPut(t, db, "k", "after")
		if _, err := r.Next(noWait()); err != nil {
			t.Errorf("after the copy: %v", err)
		}
	}
}

// A checkpoint is read as it is, unless it is damaged, even if that has only just
// happened.
func TestReadCheckpoint(t *testing.T) {
	disk := vfs.NewCrashFS()
	db := mustOpen(t, Options{Dir: "data", WALPath: "wal", FS: disk, Logger: quiet})
	mustPut(t, db, "a", strings.Repeat("large", 100_000)) // more than one piece
	for i := range 2000 {
		mustPut(t, db, fmt.Sprintf("k%04d", i), strings.Repeat("v", 500))
	}
	must(t, db.Compact(bg))
	mustPut(t, db, "small", "table")
	must(t, db.Checkpoint(bg, "copy"))
	read := func() (files map[string][]byte, err error) {
		files, name, left := map[string][]byte{}, "", int64(0)
		err = db.ReadCheckpoint("copy", func(next string, size int64) error {
			if left != 0 {
				t.Errorf("%d bytes of %s are missing", left, name)
			}
			name, left = next, size
			return nil
		}, func(piece []byte) error {
			files[name] = append(files[name], piece...)
			left -= int64(len(piece))
			return nil
		})
		return files, err
	}
	files, err := read()
	must(t, err)
	entries, err := disk.ReadDir("copy")
	must(t, err)
	if len(files) != len(entries) || len(files) != 3 {
		t.Fatalf("%d files were read, there are %d", len(files), len(entries))
	}
	for name, got := range files {
		if want, err := readFileFS(disk, filepath.Join("copy", name)); err != nil || !slices.Equal(got, want) {
			t.Errorf("%s differs, %v", name, err)
		}
	}

	name := filepath.Join("copy", entries[0].Name())
	if entries[0].Name() == manifestName {
		name = filepath.Join("copy", entries[1].Name())
	}
	size := int64(len(files[filepath.Base(name)]))
	for _, offset := range []int64{0, 5000, 510_000, size / 2, size - 2000, size - 1} {
		flip := func() {
			f, err := disk.OpenFile(name, os.O_RDWR, 0)
			must(t, err)
			b := make([]byte, 1)
			_, err = f.ReadAt(b, offset)
			must(t, err)
			b[0] ^= 16
			_, err = f.WriteAt(b, offset)
			must(t, errors.Join(err, f.Close()))
		}
		flip()
		if _, err := read(); !errors.Is(err, ErrCorrupt) {
			t.Errorf("damage at %d of %d: %v", offset, size, err)
		}
		flip()
	}
	if _, err := read(); err != nil {
		t.Errorf("repaired: %v", err)
	}
}

// Whoever has fallen too far behind can find out before the next record.
func TestLogReaderCheck(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), MemtableEntries: 3})
	must(t, db.KeepLog(0, 2000))
	r := mustRead(t, db, 0)
	for i := 0; ; i++ {
		if i == 100 {
			t.Fatal("the log is never gone")
		}
		if err := r.Check(); err != nil {
			wantErr(t, err, ErrLogGone)
			break
		}
		mustPut(t, db, fmt.Sprint(i), strings.Repeat("v", 300))
		must(t, db.Flush(bg))
	}
	for err := error(nil); err == nil; {
		if _, err = r.Next(noWait()); err != nil {
			wantErr(t, err, ErrLogGone)
		}
	}
	r = mustRead(t, db, lastSeq(db))
	must(t, r.Check())
}

// What readers may read never becomes less.
func TestPublishOnlyForward(t *testing.T) {
	w := new(wal)
	w.num = 1
	w.publish(500)
	w.publish(400)
	if end, _ := w.readEnd(); end != (logPosition{1, 500}) {
		t.Errorf("%+v", end)
	}
	w.num = 2
	w.publish(16)
	if end, _ := w.readEnd(); end != (logPosition{2, 16}) {
		t.Errorf("%+v", end)
	}
}

// Sync is for all modes, and SetReadOnly for good.
func TestSyncAndSetReadOnly(t *testing.T) {
	for _, mode := range []SyncMode{SyncAlways, SyncInterval, SyncNever} {
		disk := vfs.NewCrashFS()
		opts := Options{Dir: "data", WALPath: "wal", FS: disk, Sync: mode, SyncInterval: time.Hour, Logger: quiet}
		db := mustOpen(t, opts)
		r := mustRead(t, db, 0)
		mustPut(t, db, "k", "v")
		must(t, db.Sync())
		if _, err := r.Next(noWait()); err != nil {
			t.Errorf("mode %d: a reader does not see what was synced: %v", mode, err)
		}
		opts.FS = disk.CrashStrict()
		wantGet(t, mustOpen(t, opts), "k", "v")
		cause := errors.New("because")
		db.SetReadOnly(cause)
		err := db.Put("k", nil, 0)
		wantErr(t, err, ErrReadOnly)
		wantErr(t, db.Health(), cause)
		wantGet(t, db, "k", "v")
	}
}

// Readers wait for writes, see only what has been synced, and end with the
// database.
func TestReadLogWaits(t *testing.T) {
	for _, mode := range []SyncMode{SyncAlways, SyncInterval, SyncNever} {
		db := mustOpen(t, Options{Dir: t.TempDir(), Sync: mode, SyncInterval: 20 * time.Millisecond})
		r := mustRead(t, db, 0)
		type result struct {
			records []byte
			err     error
		}
		results := make(chan result)
		go func() {
			for {
				records, err := r.Next(bg)
				results <- result{slices.Clone(records), err}
				if err != nil {
					return
				}
			}
		}()
		for i := range 5 {
			syncs := db.Stats().WALSyncs
			mustPut(t, db, "k", fmt.Sprint("value", i))
			got := <-results
			if got.err != nil || !strings.Contains(string(got.records), fmt.Sprint("value", i)) {
				t.Fatalf("mode %d: got %q, %v", mode, got.records, got.err)
			}
			if mode != SyncNever && db.Stats().WALSyncs == syncs {
				t.Fatalf("mode %d: a write was read before it was synced", mode)
			}
		}
		must(t, db.Close())
		if got := <-results; !errors.Is(got.err, ErrClosed) {
			t.Fatalf("after Close: %v", got.err)
		}
	}
}

func TestReadLogLargeAndDamaged(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), KeepLogBytes: 1 << 30})
	big := strings.Repeat("x", 5*logChunk+123)
	mustPut(t, db, "small", "1")
	mustPut(t, db, "big", big)
	mustPut(t, db, "after", "2")
	replica := mustOpen(t, Options{Dir: t.TempDir(), Mode: Replica})
	follow(t, mustRead(t, db, 0), replica)
	wantGet(t, replica, "big", big)
	wantGet(t, replica, "after", "2")

	name := segmentName(db.opts.WALPath, 1)
	raw, err := os.ReadFile(name)
	must(t, err)
	raw[len(raw)-3]++ // 2 becomes 3
	at := strings.Index(string(raw), "after") + len("after")
	raw[at] ^= 1
	must(t, os.WriteFile(name, raw, 0o600))
	r := mustRead(t, db, 2)
	if records, err := r.Next(noWait()); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("damaged log: %q, %v", records, err)
	}
}

func TestReplicaRefusesWrites(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir()})
	mustPut(t, db, "k", "1")
	last, err := db.SetMode(Replica)
	must(t, err)
	if last != 1 {
		t.Fatalf("the last write as a primary is %d", last)
	}
	errs := map[string]error{
		"Put": db.Put("k", nil, 0), "PutAll": db.PutAll([]KeyValue{{Key: "k"}}),
	}
	_, errs["Set"] = db.Set("k", nil, SetOptions{XX: true})
	_, errs["Delete"] = db.Delete("k")
	_, errs["DeleteIfEqual"] = db.DeleteIfEqual("k", []byte("1"))
	_, errs["Expire"] = db.Expire("k", time.Now().Add(time.Hour))
	_, errs["Persist"] = db.Persist("k")
	_, errs["IncrBy"] = db.IncrBy("k", 1)
	_, errs["ClearPrefix"] = db.ClearPrefix("")
	for name, err := range errs {
		if !errors.Is(err, ErrReplica) {
			t.Errorf("%s: %v", name, err)
		}
	}
	ops := []Op{{Kind: OpSet, Key: "k", Value: []byte("2")}, {Kind: OpGet, Key: "k"}}
	if n := db.Run(ops); n != 2 || !errors.Is(ops[0].Err, ErrReplica) || string(ops[1].Entry.Value) != "1" {
		t.Errorf("Run = %d: %+v", n, ops)
	}
	wantGet(t, db, "k", "1")
	if lastSeq(db) != 1 || db.Health() != nil {
		t.Errorf("at %d, %v", lastSeq(db), db.Health())
	}

	_, err = db.SetMode(LoadingReplica)
	must(t, err)
	_, err = db.Get("k")
	wantErr(t, err, ErrLoading)
	_, _, err = db.Scan(ScanOptions{})
	wantErr(t, err, ErrLoading)
	_, err = db.Count("")
	wantErr(t, err, ErrLoading)
	ops = []Op{{Kind: OpGet, Key: "k"}}
	db.Run(ops)
	wantErr(t, ops[0].Err, ErrLoading)

	_, err = db.SetMode(Primary)
	must(t, err)
	mustPut(t, db, "k", "2")
	wantGet(t, db, "k", "2")
	wantErr(t, db.Apply(nil), errNotReplica)
	dir := filepath.Join(t.TempDir(), "copy")
	must(t, db.Checkpoint(bg, dir))
	wantErr(t, db.Install(bg, dir), errNotReplica)
}

func TestApplyChecksRecords(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), Mode: Replica})
	good := appendRecord(nil, 1, []op{{key: "a", value: []byte("1")}, {key: "b", value: []byte("2")}})
	next := appendRecord(nil, 3, []op{{key: "a", tombstone: true}})
	flipped := slices.Clone(good)
	flipped[30] ^= 1
	for name, records := range map[string][]byte{
		"a gap": next, "cut off": good[:len(good)-1], "a header only": good[:5], "damage": flipped,
		"a gap after a good one": slices.Concat(good, appendRecord(nil, 4, []op{{key: "c"}})),
		"a repetition":           slices.Concat(good, good),
	} {
		if err := db.Apply(records); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	if len(dump(t, db)) != 0 || lastSeq(db) != 0 {
		t.Fatal("something of what was refused has been applied")
	}
	must(t, db.Apply(slices.Concat(good, next)))
	wantDump(t, db, map[string]string{"b": "2"})
	db = reopen(t, db)
	wantDump(t, db, map[string]string{"b": "2"})
	if lastSeq(db) != 3 {
		t.Fatalf("at %d", lastSeq(db))
	}
}

// Install while the database is read, written, flushed and compacted.
func TestInstallUnderLoad(t *testing.T) {
	const keys = 200
	primary := mustOpen(t, Options{Dir: t.TempDir(), MemtableBytes: 20000})
	replica := mustOpen(t, Options{Dir: t.TempDir(), MemtableBytes: 10000, KeepLogBytes: 1 << 20})
	round := func(db *DB, value string) {
		pairs := make([]KeyValue, keys)
		for i := range pairs {
			pairs[i] = KeyValue{fmt.Sprintf("k%03d", i), []byte(value)}
		}
		must(t, db.PutAll(pairs))
	}
	round(replica, "own 0")
	round(primary, "new 0")

	var stop atomic.Bool
	var g group
	for range 4 {
		g.run(func() {
			for !stop.Load() {
				entries, _, err := replica.Scan(ScanOptions{})
				if err != nil || len(entries) != keys {
					t.Errorf("Scan: %d keys, %v", len(entries), err)
					return
				}
				for _, e := range entries {
					if string(e.Value) != string(entries[0].Value) {
						t.Errorf("a mix of %q and %q", e.Value, entries[0].Value)
						return
					}
				}
				if _, err := replica.Get("k100"); err != nil {
					t.Errorf("Get: %v", err)
				}
			}
		})
	}
	g.run(func() {
		for !stop.Load() {
			if err := replica.Compact(bg); err != nil {
				t.Errorf("Compact: %v", err)
			}
		}
	})
	for i := range 25 {
		// Its own writes make it longer than the primary, shorter or neither.
		_, err := replica.SetMode(Primary)
		must(t, err)
		for j := range i % 5 {
			round(replica, fmt.Sprint("own ", i, j))
		}
		_, err = replica.SetMode(Replica)
		must(t, err)
		round(primary, fmt.Sprint("new ", i))
		old := mustRead(t, replica, lastSeq(replica))

		dir := filepath.Join(replica.opts.Dir, "incoming")
		r, err := primary.Snapshot(bg, dir)
		must(t, err)
		round(primary, fmt.Sprint("newer ", i))
		must(t, replica.Install(bg, dir))
		must(t, os.RemoveAll(dir))
		if lastSeq(replica) != r.Sequence() {
			t.Fatalf("at %d, the snapshot is of %d", lastSeq(replica), r.Sequence())
		}
		wantGet(t, replica, "k007", fmt.Sprint("new ", i))
		_, err = old.Next(bg)
		wantErr(t, err, ErrLogGone)
		old.Close()
		if i%3 > 0 {
			follow(t, r, replica)
			wantGet(t, replica, "k007", fmt.Sprint("newer ", i))
		}
		r.Close()
	}
	stop.Store(true)
	g.Wait()
	want := dump(t, replica)
	replica = reopen(t, replica)
	wantDump(t, replica, want)
	eventually(t, "the old tables are gone", func() bool {
		return len(glob(t, replica.opts.Dir, "*.sst")) == replica.Stats().Tables
	})
}

func copyTree(from vfs.FS, src string, to vfs.FS, dst string) error {
	entries, err := from.ReadDir(src)
	if err != nil {
		return err
	}
	if err := mkdirAll(to, dst); err != nil {
		return err
	}
	for _, e := range entries {
		b, err := readFileFS(from, filepath.Join(src, e.Name()))
		if err != nil {
			return err
		}
		f, err := to.OpenFile(filepath.Join(dst, e.Name()), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		_, err = f.Write(b)
		if err := errors.Join(err, f.Sync(), f.Close()); err != nil {
			return err
		}
	}
	return to.SyncDir(dst)
}

func removeTree(fsys vfs.FS, dir string) {
	entries, _ := fsys.ReadDir(dir)
	for _, e := range entries {
		fsys.Remove(filepath.Join(dir, e.Name()))
	}
	fsys.Remove(dir)
}

// The power fails at every step of an Install. What is found must be all old or all
// new, and go on from there.
func TestPowerLossDuringInstall(t *testing.T) {
	source := vfs.NewCrashFS()
	primary := mustOpen(t, Options{Dir: "p", FS: source, MemtableEntries: 7})
	for i := range 30 {
		mustPut(t, primary, fmt.Sprint("new", i%20), fmt.Sprint(i))
	}
	log, err := primary.Snapshot(bg, "snap")
	must(t, err)
	defer log.Close()
	fresh := dump(t, primary)
	mustPut(t, primary, "later", "1")
	records, err := log.Next(bg)
	must(t, err)

	opts := Options{Dir: "r/data", WALPath: "r/wal", MemtableEntries: 6, Logger: quiet, KeepLogBytes: 1 << 20, Mode: Replica}
	for _, writes := range []int{0, 10, 30, 45} { // fewer than, as many as and more than the primary
		setUp := func(disk *vfs.CrashFS) (*DB, map[string]string) {
			o := opts
			o.FS, o.Mode = disk, Primary
			db, err := Open(o)
			must(t, err)
			for i := range writes {
				mustPut(t, db, fmt.Sprint("old", i%20), fmt.Sprint(i))
			}
			old := dump(t, db)
			_, err = db.SetMode(Replica)
			must(t, err)
			must(t, copyTree(source, "snap", disk, "r/data/incoming"))
			return db, old
		}
		olds, news := 0, 0
		for n := int64(1); ; n++ {
			disk := vfs.NewCrashFS()
			db, old := setUp(disk)
			disk.SetCrashPoint(disk.Ops() + n)
			installed := db.Install(bg, "r/data/incoming")
			crashed := disk.Crashed()
			images := []*vfs.CrashFS{disk.CrashStrict(), disk.Crash(rand.New(rand.NewSource(n))), disk.Crash(rand.New(rand.NewSource(-n)))}
			db.Close()
			for _, image := range images {
				o := opts
				o.FS = image
				db, err := Open(o)
				if err != nil {
					t.Fatalf("%d writes, power lost at %d: %v", writes, n, err)
				}
				got := dump(t, db)
				switch {
				case lastSeq(db) == 30 && diffMaps(got, fresh) == "":
					news++
					if installed == nil && len(db.oldSegments) > 0 {
						t.Fatalf("%d writes, power lost at %d: Install left the old log", writes, n)
					}
					must(t, db.Apply(records))
					wantGet(t, db, "later", "1")
				case installed != nil && lastSeq(db) == uint64(writes) && diffMaps(got, old) == "":
					olds++
				default:
					t.Fatalf("%d writes, power lost at %d (Install: %v): at %d with %v", writes, n, installed, lastSeq(db), got)
				}
				removeTree(image, "r/data/incoming")
				must(t, copyTree(source, "snap", image, "r/data/incoming"))
				must(t, db.Install(bg, "r/data/incoming"))
				wantDump(t, db, fresh)
				must(t, db.Close())
			}
			if !crashed {
				break
			}
		}
		if olds == 0 || news == 0 {
			t.Fatalf("%d writes: %d old and %d new", writes, olds, news)
		}
	}
}

// Faults instead of power losses: Install fails, and the database goes on with the
// old data or is replaced.
func TestInstallFails(t *testing.T) {
	source := vfs.NewCrashFS()
	primary := mustOpen(t, Options{Dir: "p", FS: source, MemtableEntries: 7})
	for i := range 30 {
		mustPut(t, primary, fmt.Sprint("new", i%20), fmt.Sprint(i))
	}
	must(t, primary.Checkpoint(bg, "snap"))
	fresh := dump(t, primary)
	faults := []vfs.FaultOp{vfs.OpRename, vfs.OpSync, vfs.OpSyncDir, vfs.OpWrite, vfs.OpOpen, vfs.OpRead, vfs.OpRemove}
	for i, fault := range append(faults, faults...) {
		for nth := 1; ; nth++ {
			disk := vfs.NewFaultFS(vfs.NewCrashFS())
			db := mustOpen(t, Options{Dir: "r", FS: disk, MemtableEntries: 6})
			for i := range 10 {
				mustPut(t, db, fmt.Sprint("old", i), "")
			}
			must(t, db.Flush(bg))
			old := dump(t, db)
			_, err := db.SetMode(Replica)
			must(t, err)
			must(t, copyTree(source, "snap", disk, "r/incoming"))
			f := disk.Add(vfs.FaultRule{Op: fault, Nth: nth, After: i >= len(faults)})
			err = db.Install(bg, "r/incoming")
			fired := f.Fired() > 0
			f.Disable()
			if got := dump(t, db); diffMaps(got, old) != "" && diffMaps(got, fresh) != "" || err == nil && diffMaps(got, fresh) != "" {
				t.Fatalf("%s %d: Install: %v, then %v", fault, nth, err, got)
			}
			if closed := db.Close(); closed != nil && !errors.Is(closed, ErrReadOnly) {
				t.Fatalf("%s %d: Close: %v", fault, nth, closed)
			}
			db = mustOpen(t, db.opts)
			if got := dump(t, db); diffMaps(got, old) != "" && diffMaps(got, fresh) != "" || err == nil && diffMaps(got, fresh) != "" {
				t.Fatalf("%s %d: Install: %v, then after opening %v", fault, nth, err, got)
			}
			mustPut(t, db, "usable", "1")
			must(t, db.Close())
			if !fired {
				if err != nil {
					t.Fatalf("%s: %v without a fault", fault, err)
				}
				break
			}
		}
	}
}

// replicaPair is a primary and a replica, each on its own simulated disk. Whatever
// happens to either, the replica at some sequence holds what the primary held at it.
type replicaPair struct {
	t       *testing.T
	rng     *rand.Rand
	clock   *testClock
	primary *replicaSide
	replica *replicaSide
	log     *LogReader       // of the primary, while connected
	history map[uint64]model // of the primary, by sequence
	pending model            // after the write that failed because of a crash
	own     map[uint64]model // of the replica since it was written to; else nil
	applied uint64           // what the replica must not lose, if it always syncs
	trace   []string
}

type replicaSide struct {
	disk *vfs.CrashFS
	opts Options
	db   *DB
}

func (s *replicaSide) open() error {
	s.opts.FS = s.disk
	db, err := Open(s.opts)
	s.db = db
	return err
}

func (p *replicaPair) logf(format string, args ...any) {
	p.trace = append(p.trace, fmt.Sprintf(format, args...))
}

func (p *replicaPair) fatalf(format string, args ...any) {
	p.t.Helper()
	p.t.Fatalf("%s\nhistory:\n  %s", fmt.Sprintf(format, args...), strings.Join(p.trace[max(0, len(p.trace)-60):], "\n  "))
}

func (p *replicaPair) disconnect() {
	if p.log != nil {
		p.log.Close()
		p.log = nil
	}
}

func (p *replicaPair) write() {
	last := slices.Max(slices.Collect(maps.Keys(p.history)))
	m := randomMutation(p.rng, p.history[last], p.clock.Now().UnixNano())
	_, err := m.run(p.primary.db)
	if p.primary.disk.Crashed() {
		p.pending = m.next
		return
	}
	if !errors.Is(err, m.wantErr) || err != nil && m.wantErr == nil {
		p.fatalf("%s: %v", m.name, err)
	}
	p.history[lastSeq(p.primary.db)] = m.next
	p.logf("%s: %d", m.name, lastSeq(p.primary.db))
}

// restart reopens a side after its disk failed, or without that.
func (p *replicaPair) restart(s *replicaSide) {
	p.disconnect()
	switch how := p.rng.Intn(3); {
	case s.disk.Crashed() || how == 0:
		p.logf("power failure (primary %v)", s == p.primary)
		next := s.disk.Crash(p.rng)
		s.db.Close()
		s.disk = next
	case how == 1:
		p.logf("kill (primary %v)", s == p.primary)
		next := s.disk.Restart()
		s.db.Close()
		s.disk = next
	default:
		if err := s.db.Close(); err != nil && !s.disk.Crashed() {
			p.fatalf("Close: %v", err)
		}
	}
	for {
		err := errors.New("the power is off")
		if !s.disk.Crashed() {
			if err = s.open(); err == nil && s.disk.Crashed() {
				s.db.Close()
			}
		}
		if !s.disk.Crashed() {
			if err != nil {
				p.fatalf("Open (primary %v): %v", s == p.primary, err)
			}
			s.disk.SetCrashPoint(0)
			break
		}
		s.disk = s.disk.Crash(p.rng)
	}
	last := lastSeq(s.db)
	p.logf("opened at %d (primary %v)", last, s == p.primary)
	if s == p.replica {
		if s.opts.Sync == SyncAlways && last < p.applied {
			p.fatalf("the replica was at %d and is at %d", p.applied, last)
		}
		p.check()
		return
	}
	if p.own == nil && last < lastSeq(p.replica.db) {
		p.fatalf("the primary is at %d, behind the replica at %d", last, lastSeq(p.replica.db))
	}
	got, err := readModel(s.db)
	if err != nil {
		p.fatalf("read: %v", err)
	}
	want, ok := p.history[last]
	if !ok {
		want = p.pending
	}
	if diff := got.diff(want.live(p.clock.Now().UnixNano())); diff != "" {
		p.fatalf("the primary at %d: %s", last, diff)
	}
	maps.DeleteFunc(p.history, func(seq uint64, _ model) bool { return seq > last })
	p.history[last] = got
}

// connect gets the replica to follow, with a copy of the primary if it must.
func (p *replicaPair) connect() {
	after := lastSeq(p.replica.db)
	var err error
	if p.own == nil {
		if p.log, err = p.primary.db.ReadLog(after); err == nil {
			p.logf("follow from %d", after)
			return
		}
		if p.log = nil; p.primary.disk.Crashed() {
			return
		} else if !errors.Is(err, ErrLogGone) {
			p.fatalf("ReadLog(%d): %v", after, err)
		}
	}
	removeTree(p.primary.disk, "p/outgoing")
	p.log, err = p.primary.db.Snapshot(bg, "p/outgoing")
	if p.primary.disk.Crashed() {
		p.log = nil
		return
	}
	if err != nil {
		p.fatalf("Snapshot: %v", err)
	}
	to := p.replica
	removeTree(to.disk, "r/incoming")
	if err = copyTree(p.primary.disk, "p/outgoing", to.disk, "r/incoming"); err == nil {
		err = to.db.Install(bg, "r/incoming")
	}
	p.logf("install %d over %d: %v", p.log.Sequence(), after, err)
	switch {
	case p.primary.disk.Crashed() || to.disk.Crashed():
		p.applied = min(p.applied, p.log.Sequence())
		p.disconnect()
	case err != nil:
		p.fatalf("Install: %v", err)
	default:
		p.own, p.applied = nil, p.log.Sequence()
		p.check()
	}
}

func (p *replicaPair) pump() {
	if p.log == nil {
		p.connect()
	}
	for p.log != nil && !p.replica.disk.Crashed() && !p.primary.disk.Crashed() {
		records, err := p.log.Next(noWait())
		if errors.Is(err, context.Canceled) {
			return
		}
		if errors.Is(err, ErrLogGone) || p.primary.disk.Crashed() {
			p.disconnect()
			return
		}
		if err != nil {
			p.fatalf("Next: %v", err)
		}
		err = p.replica.db.Apply(records)
		if p.replica.disk.Crashed() {
			p.disconnect()
			return
		}
		if err != nil {
			p.fatalf("Apply: %v", err)
		}
		p.applied = lastSeq(p.replica.db)
	}
}

func (p *replicaPair) check() {
	got, err := readModel(p.replica.db)
	if p.replica.disk.Crashed() {
		return
	}
	if err != nil {
		p.fatalf("read the replica: %v", err)
	}
	last, now := lastSeq(p.replica.db), p.clock.Now().UnixNano()
	if p.own != nil {
		if want, ok := p.own[last]; ok && got.diff(want.live(now)) == "" {
			return
		}
		p.own = nil // unless it was replaced
	}
	want, ok := p.history[last]
	if !ok {
		p.fatalf("the replica is at %d, where no write of the primary ended", last)
	}
	if diff := got.diff(want.live(now)); diff != "" {
		p.fatalf("the replica at %d: %s", last, diff)
	}
}

// diverge makes the replica a primary for a while.
func (p *replicaPair) diverge() {
	db := p.replica.db
	p.replica.disk.SetCrashPoint(0)
	if p.replica.disk.Crashed() {
		return
	}
	last, err := db.SetMode(Primary)
	if err != nil {
		p.fatalf("SetMode: %v", err)
	}
	state, err := readModel(db)
	if err != nil {
		p.fatalf("read the replica: %v", err)
	}
	p.disconnect()
	p.own = map[uint64]model{last: state}
	for range p.rng.Intn(10) {
		m := randomMutation(p.rng, state, p.clock.Now().UnixNano())
		if _, err := m.run(db); err != nil && m.wantErr == nil {
			p.fatalf("%s: %v", m.name, err)
		}
		state = m.next
		p.own[lastSeq(db)] = state
	}
	if _, err := db.SetMode(Replica); err != nil {
		p.fatalf("SetMode: %v", err)
	}
	p.applied = 0
	p.logf("the replica went its own way from %d to %d", last, lastSeq(db))
}

func TestTortureReplica(t *testing.T) {
	forSeeds(t, 60, func(t *testing.T, seed int64) {
		rng := rand.New(rand.NewSource(seed))
		p := &replicaPair{t: t, rng: rng, clock: newTestClock(), history: map[uint64]model{0: {}}}
		side := func(dir string, mode Mode) *replicaSide {
			s := &replicaSide{disk: vfs.NewCrashFS(), opts: Options{
				Dir: dir, Mode: mode, Sync: SyncMode(rng.Intn(2)), SyncInterval: time.Millisecond, Now: p.clock.Now, Logger: quiet,
				MemtableBytes: 500 + rng.Int63n(4000), KeepLogBytes: []int64{0, 3000, 1 << 20}[rng.Intn(3)],
			}}
			if err := s.open(); err != nil {
				t.Fatal(err)
			}
			return s
		}
		p.primary, p.replica = side("p", Primary), side("r", Replica)
		defer func() {
			p.disconnect()
			p.primary.db.Close()
			p.replica.db.Close()
		}()
		for range 400 {
			switch n := rng.Intn(100); {
			case n < 50:
				p.write()
			case n < 75:
				p.pump()
			case n < 80:
				p.clock.advance(time.Duration(rng.Intn(20)) * time.Second)
			case n < 84:
				s := []*replicaSide{p.primary, p.replica}[rng.Intn(2)]
				if err := s.db.Flush(bg); err != nil && !s.disk.Crashed() {
					p.fatalf("Flush: %v", err)
				}
			case n < 85:
				s := []*replicaSide{p.primary, p.replica}[rng.Intn(2)]
				if err := s.db.Compact(bg); err != nil && !s.disk.Crashed() {
					p.fatalf("Compact: %v", err)
				}
			case n < 87:
				p.disconnect()
			case n < 88:
				p.diverge()
			case n < 91:
				p.restart(p.primary)
			case n < 94:
				p.restart(p.replica)
			case n < 97:
				// The power will fail some way into what comes.
				s := []*replicaSide{p.primary, p.replica}[rng.Intn(2)]
				s.disk.SetCrashPoint(s.disk.Ops() + 1 + rng.Int63n(60))
			default:
				p.check()
			}
			for _, s := range []*replicaSide{p.primary, p.replica} {
				if s.disk.Crashed() {
					p.restart(s)
				}
			}
		}
		for _, s := range []*replicaSide{p.primary, p.replica} {
			// The power may have failed in the background since the last look.
			if s.disk.SetCrashPoint(0); s.disk.Crashed() {
				p.restart(s)
			}
		}
		if p.primary.opts.Sync == SyncInterval {
			must(t, p.primary.db.Flush(bg))
		}
		for range 3 { // connecting can take a copy
			p.pump()
		}
		if a, b := lastSeq(p.primary.db), lastSeq(p.replica.db); a != b {
			p.fatalf("the primary is at %d, the replica at %d", a, b)
		}
		p.check()
	})
}
