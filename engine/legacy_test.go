package engine

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/fnv"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

// legacyRec writes a record the way v2.1's WAL.WriteEntry and FlushMemTable do.
func legacyRec(kind byte, key, value string) string {
	buf := new(bytes.Buffer)
	buf.WriteByte(kind)
	binary.Write(buf, binary.LittleEndian, int32(len(key)))
	binary.Write(buf, binary.LittleEndian, int32(len(value)))
	buf.WriteString(key)
	buf.WriteString(value)
	return buf.String()
}

// legacyTTL is v2.1's encodeExpiringValue.
func legacyTTL(value string, at time.Time) string {
	encoded := make([]byte, 8+len(value))
	binary.LittleEndian.PutUint64(encoded[:8], uint64(at.UnixNano()))
	copy(encoded[8:], value)
	return string(encoded)
}

// legacyTable writes a table the way v2.1's FlushMemTable does.
func legacyTable(records ...string) string {
	data := strings.Join(records, "")
	buf := bytes.NewBufferString(data)
	filter := make([]byte, 1024)
	for _, r := range records {
		n := binary.LittleEndian.Uint32([]byte(r[1:5]))
		key := r[9:min(len(r), 9+int(n))]
		for _, h := range []hash.Hash32{fnv.New32a(), fnv.New32()} {
			h.Write([]byte(key))
			bit := h.Sum32() % 8192
			filter[bit/8] |= 1 << (bit % 8)
		}
	}
	buf.Write(filter)
	binary.Write(buf, binary.LittleEndian, int64(len(data)))
	return buf.String()
}

func writeFiles(t testing.TB, dir string, files map[string]string) {
	t.Helper()
	for name, content := range files {
		path := filepath.Join(dir, name)
		must(t, os.MkdirAll(filepath.Dir(path), 0o755))
		must(t, os.WriteFile(path, []byte(content), 0o644))
	}
}

// legacyFixture is a v2.1 database as cmd/sider-cloud lays it out.
func legacyFixture(clock *testClock) (files, want map[string]string) {
	soon, past := clock.Now().Add(time.Hour), clock.Now().Add(-time.Hour)
	files = map[string]string{
		// Named so that sorting by name would give the wrong order.
		"data/sstable_999.db": legacyTable(
			legacyRec(0, "a", "oldest"), legacyRec(0, "b", "oldest"), legacyRec(0, "c", "oldest"),
			legacyRec(0, "ttl-hides", "oldest"), legacyRec(0, "short", "oldest"), legacyRec(0, "wal-del", "oldest"), legacyRec(0, "nl", "x\ny\x00\xff")),
		// A compacted table, which v2.1 writes in random order.
		"data/sstable_1000_compacted.db": legacyTable(
			legacyRec(0, "z", ""), legacyRec(0, "b", "middle"), legacyRec(1, "c", ""), legacyRec(0, "a", "middle")),
		"data/sstable_1001.db": legacyTable(
			legacyRec(0, "a", "newest"), legacyRec(2, "ttl-hides", legacyTTL("gone", past)),
			legacyRec(2, "ttl", legacyTTL("alive", soon)), legacyRec(2, "short", "1234567")),
		"sider.wal": legacyRec(0, "z", "wal1") + legacyRec(0, "z", "wal2") + legacyRec(1, "wal-del", "") +
			legacyRec(2, "wal-ttl", legacyTTL("", soon)) + legacyRec(0, "", "empty key"),
	}
	return files, map[string]string{
		"a": "newest", "b": "middle", "nl": "x\ny\x00\xff", "ttl": "alive", "z": "wal2", "wal-ttl": "", "": "empty key",
	}
}

func cloudOptions(root string, clock *testClock) Options {
	return Options{Dir: filepath.Join(root, "data"), WALPath: filepath.Join(root, "sider.wal"), Now: clock.Now, Logger: quiet}
}

func TestLegacyConversion(t *testing.T) {
	clock := newTestClock()
	files, want := legacyFixture(clock)
	root := t.TempDir()
	writeFiles(t, root, files)
	db := mustOpen(t, cloudOptions(root, clock))
	wantDump(t, db, want)
	e, err := db.Get("ttl")
	must(t, err)
	if !e.ExpiresAt.Equal(clock.Now().Add(time.Hour)) {
		t.Errorf("ttl expires at %v", e.ExpiresAt)
	}
	for name, content := range files {
		got, err := os.ReadFile(filepath.Join(root, "data", legacyBackupDir, filepath.Base(name)))
		if err != nil || string(got) != content {
			t.Errorf("backup of %s: %v", name, err)
		}
		if _, err := os.Stat(filepath.Join(root, name)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("original %s still there: %v", name, err)
		}
	}
	mustPut(t, db, "new", "1")
	want["new"] = "1"
	db = reopen(t, db)
	wantDump(t, db, want)
	clock.advance(2 * time.Hour)
	delete(want, "ttl")
	delete(want, "wal-ttl")
	wantDump(t, db, want)
	must(t, db.Compact(bg))
	wantDump(t, db, want)
}

func TestLegacyVariants(t *testing.T) {
	clock := newTestClock()
	r := func(k, v string) string { return legacyRec(0, k, v) }
	full := legacyTable(r("a", "1"), r("b", "1"))
	for name, tc := range map[string]struct {
		files   map[string]string
		want    map[string]string // nil: ErrCorrupt
		dropped int64
	}{
		"empty WAL only": {map[string]string{"sider.wal": ""}, map[string]string{}, 0},
		"WAL only":       {map[string]string{"sider.wal": r("a", "1")}, map[string]string{"a": "1"}, 0},
		"tables only":    {map[string]string{"data/sstable_5.db": full}, map[string]string{"a": "1", "b": "1"}, 0},
		"all dead":       {map[string]string{"data/sstable_5.db": legacyTable(legacyRec(1, "a", ""))}, map[string]string{}, 0},
		"empty table":    {map[string]string{"data/sstable_5.db": legacyTable()}, map[string]string{}, 0},
		"WAL ends mid-record": {map[string]string{"sider.wal": r("a", "1") + r("b", "12345")[:12]},
			map[string]string{"a": "1"}, 12},
		"WAL with absurd length": {map[string]string{"sider.wal": r("a", "1") + "\x00\xff\xff\xff\x7f\xff\xff\xff\x7f" + r("b", "1")},
			map[string]string{"a": "1"}, 9 + 11},
		"WAL with negative length": {map[string]string{"sider.wal": "\x00\xff\xff\xff\xff\x02\x00\x00\x00ab"}, map[string]string{}, 11},
		"WAL with unknown kind":    {map[string]string{"sider.wal": r("a", "1") + legacyRec(9, "b", "")}, map[string]string{"a": "1"}, 10},
		// v2.1 killed while writing a table: the same data is still in the WAL.
		"torn table superseded by WAL": {map[string]string{"data/sstable_5.db": full[:15], "sider.wal": r("a", "2") + r("b", "2")},
			map[string]string{"a": "2", "b": "2"}, 0},
		"torn table superseded by a table": {map[string]string{"data/sstable_5.db": full[:30], "data/sstable_6.db": full},
			map[string]string{"a": "1", "b": "1"}, 0},
		"torn table with only the trailer missing": {map[string]string{"data/sstable_5.db": full[:len(full)-8], "sider.wal": r("a", "2") + r("b", "2")},
			map[string]string{"a": "2", "b": "2"}, 0},
		"WAL ends in zeros":            {map[string]string{"sider.wal": r("a", "1") + strings.Repeat("\x00", 50)}, map[string]string{"a": "1"}, 50},
		"table with zeros for records": {map[string]string{"data/sstable_5.db": legacyTable(r("a", "1"), strings.Repeat("\x00", 90))}, nil, 0},
		"torn table with unique data":  {map[string]string{"data/sstable_5.db": full[:len(full)-1], "sider.wal": r("a", "2")}, nil, 0},
		"torn newest table":            {map[string]string{"data/sstable_5.db": "", "data/sstable_4.db": full}, nil, 0},
		"table with bad record":        {map[string]string{"data/sstable_5.db": legacyTable("\x00\xff\xff\xff\x7f\x00\x00\x00\x00")}, nil, 0},
	} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			writeFiles(t, root, tc.files)
			must(t, os.MkdirAll(filepath.Join(root, "data"), 0o755))
			opts := cloudOptions(root, clock)
			if tc.want == nil {
				openFails(t, opts, ErrCorrupt)
				for name, content := range tc.files {
					if got, err := os.ReadFile(filepath.Join(root, name)); err != nil || string(got) != content {
						t.Errorf("%s was touched: %v", name, err)
					}
				}
				return
			}
			db := mustOpen(t, opts)
			wantDump(t, db, tc.want)
			if got := db.Stats().RecoveryDropped; got != tc.dropped {
				t.Errorf("dropped %d, want %d", got, tc.dropped)
			}
			db = reopen(t, db)
			wantDump(t, db, tc.want)
			mustPut(t, db, "more", "1")
			must(t, db.Flush(bg))
		})
	}
}

// Files that reappear after the upgrade, because an old binary was run, must
// neither shadow the converted data nor overwrite the backup.
func TestLegacyFilesAfterUpgrade(t *testing.T) {
	clock := newTestClock()
	files, want := legacyFixture(clock)
	root := t.TempDir()
	writeFiles(t, root, files)
	db := mustOpen(t, cloudOptions(root, clock))
	must(t, db.Close())
	writeFiles(t, root, map[string]string{"sider.wal": legacyRec(0, "a", "stale")})
	db = mustOpen(t, cloudOptions(root, clock))
	wantDump(t, db, want)
	backup := filepath.Join(root, "data", legacyBackupDir)
	first, _ := os.ReadFile(filepath.Join(backup, "sider.wal"))
	second, _ := os.ReadFile(filepath.Join(backup, "sider.wal.1"))
	if string(first) != files["sider.wal"] || string(second) != legacyRec(0, "a", "stale") {
		t.Errorf("backups: %q, %q", first, second)
	}
}

func TestLegacyBackupAcrossFilesystems(t *testing.T) {
	clock := newTestClock()
	files, want := legacyFixture(clock)
	root := t.TempDir()
	writeFiles(t, root, files)
	ffs := vfs.NewFaultFS(vfs.OS())
	ffs.Add(vfs.FaultRule{Op: vfs.OpRename, Path: "sider.wal", Nth: 1, Err: syscall.EXDEV})
	opts := cloudOptions(root, clock)
	opts.FS = ffs
	db := mustOpen(t, opts)
	wantDump(t, db, want)
	got, err := os.ReadFile(filepath.Join(root, "data", legacyBackupDir, "sider.wal"))
	if err != nil || string(got) != files["sider.wal"] {
		t.Errorf("backup: %q, %v", got, err)
	}
	if len(glob(t, root, "sider.wal")) != 0 {
		t.Error("the original is still there")
	}
}

// Kill the machine at every step of a conversion; the next Open must finish
// the job from the originals with nothing lost.
func TestLegacyConversionInterrupted(t *testing.T) {
	clock := newTestClock()
	files, want := legacyFixture(clock)
	// Without the backup, which TestLegacyConversion checks.
	setup := func() *vfs.CrashFS {
		c := vfs.NewCrashFS()
		must(t, c.MkdirAll("db/data", 0o755))
		for name, content := range files {
			f, err := c.OpenFile("db/"+name, os.O_CREATE|os.O_WRONLY, 0o644)
			must(t, err)
			_, err = f.Write([]byte(content))
			must(t, errors.Join(err, f.Sync(), f.Close()))
		}
		must(t, errors.Join(c.SyncDir("/"), c.SyncDir("db"), c.SyncDir("db/data")))
		return c
	}
	opts := cloudOptions("db", clock)
	convert := func(c *vfs.CrashFS) error {
		opts.FS = c
		db, err := Open(opts)
		if err != nil {
			return err
		}
		return db.Close()
	}
	c := setup()
	start := c.Ops()
	must(t, convert(c))
	total := c.Ops()
	if total-start < 20 {
		t.Fatalf("only %d operations", total-start)
	}
	for n := start + 1; n <= total; n++ {
		c := setup()
		c.SetCrashPoint(n)
		if err := convert(c); err == nil {
			t.Fatalf("operation %d did not fail", n)
		}
		for seed := range int64(4) {
			after := c.Crash(rand.New(rand.NewSource(n*10 + seed)))
			opts.FS = after
			db, err := Open(opts)
			if err != nil {
				t.Fatalf("crash at %d, seed %d: %v", n, seed, err)
			}
			wantDump(t, db, want)
			must(t, db.Close())
			for name, content := range files {
				f, err := after.OpenFile(filepath.Join("db/data", legacyBackupDir, filepath.Base(name)), os.O_RDONLY, 0)
				if err != nil {
					t.Fatalf("crash at %d, seed %d: backup of %s: %v", n, seed, name, err)
				}
				got := make([]byte, len(content)+1)
				k, _ := f.Read(got)
				if string(got[:k]) != content {
					t.Fatalf("crash at %d, seed %d: backup of %s differs", n, seed, name)
				}
				f.Close()
			}
		}
	}
}

// Many small tables, as v2.1 leaves without COMPACT, become few.
func TestLegacyManyTables(t *testing.T) {
	root := t.TempDir()
	files := map[string]string{"sider.wal": ""}
	want := map[string]string{}
	for i := range 300 {
		k, v := fmt.Sprint("k", i%100), fmt.Sprint(i)
		files[fmt.Sprintf("data/sstable_%d.db", 1700000000000000000+i)] = legacyTable(legacyRec(0, k, v))
		want[k] = v
	}
	writeFiles(t, root, files)
	db := mustOpen(t, cloudOptions(root, newTestClock()))
	wantDump(t, db, want)
	if n := db.Stats().Tables; n != 1 {
		t.Errorf("%d tables", n)
	}
}

func FuzzLegacy(f *testing.F) {
	f.Add([]byte(legacyRec(0, "k", "v") + legacyRec(1, "k", "") + legacyRec(2, "k", "12345678v")))
	f.Add([]byte("\x00\xff\xff\xff\x7f\xff\xff\xff\x7f"))
	f.Fuzz(func(t *testing.T, raw []byte) {
		valid, err := readLegacy(bytes.NewReader(raw), int64(len(raw)), func(op) {})
		if err != nil || valid < 0 || valid > int64(len(raw)) {
			t.Fatalf("valid %d of %d, %v", valid, len(raw), err)
		}
	})
}

// Starting an empty database next to old tables would hide that they were not
// converted.
func TestLegacyTablesNextToAnEmptyDirectory(t *testing.T) {
	root := t.TempDir()
	at := func(name string) string { return filepath.Join(root, name) }
	must(t, os.Mkdir(at("wal"), 0o700))
	for _, where := range []string{at(""), at("wal")} {
		old := filepath.Join(where, "sstable_1700000000000000000.db")
		must(t, os.WriteFile(old, nil, 0o600))
		opts := Options{Dir: at("tables"), WALPath: at("wal/sider.wal"), Logger: quiet}
		db, err := Open(opts)
		if err == nil {
			db.Close()
			t.Fatalf("an empty database was started next to %s", old)
		}
		if !strings.Contains(err.Error(), filepath.Clean(where)) {
			t.Errorf("the error does not name %s: %v", where, err)
		}
		must(t, os.Remove(old))
	}
	db := mustOpen(t, Options{Dir: at("tables"), WALPath: at("wal/sider.wal")})
	must(t, db.Close())
	// An existing database is not affected by what lies around it.
	must(t, os.WriteFile(at("sstable_1.db"), nil, 0o600))
	mustOpen(t, Options{Dir: at("tables"), WALPath: at("wal/sider.wal")})
}
