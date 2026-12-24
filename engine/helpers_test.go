package engine

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// testClock is a settable Options.Now.
type testClock struct{ nanos atomic.Int64 }

func newTestClock() *testClock {
	c := &testClock{}
	c.nanos.Store(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	return c
}
func (c *testClock) Now() time.Time          { return time.Unix(0, c.nanos.Load()) }
func (c *testClock) advance(d time.Duration) { c.nanos.Add(int64(d)) }

func mustOpen(t testing.TB, opts Options) *DB {
	t.Helper()
	if opts.Logger == nil {
		opts.Logger = quiet
	}
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func reopen(t testing.TB, db *DB) *DB {
	t.Helper()
	must(t, db.Close())
	return mustOpen(t, db.opts)
}

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func mustPut(t testing.TB, db *DB, key, value string) {
	t.Helper()
	if err := db.Put(key, []byte(value), 0); err != nil {
		t.Fatalf("Put(%q): %v", key, err)
	}
}

// show renders the outcome of a Get.
func show(db *DB, key string) string {
	e, err := db.Get(key)
	switch {
	case errors.Is(err, ErrNotFound):
		return "(none)"
	case err != nil:
		return "error: " + err.Error()
	}
	return string(e.Value)
}

func wantGet(t testing.TB, db *DB, key, want string) {
	t.Helper()
	if got := show(db, key); got != want {
		t.Errorf("Get(%q) = %q, want %q", key, got, want)
	}
}

func wantErr(t testing.TB, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("got error %v, want %v", err, want)
	}
}

// dump reads the whole database, checking that Scan, Get and Count agree.
func dump(t testing.TB, db *DB) map[string]string {
	t.Helper()
	entries, next, err := db.Scan(ScanOptions{})
	if err != nil || next != "" {
		t.Fatalf("Scan: next %q, err %v", next, err)
	}
	got := make(map[string]string, len(entries))
	for i, e := range entries {
		if i > 0 && e.Key <= entries[i-1].Key {
			t.Fatalf("Scan out of order: %q after %q", e.Key, entries[i-1].Key)
		}
		got[e.Key] = string(e.Value)
		if s := show(db, e.Key); s != string(e.Value) {
			t.Fatalf("Scan has %q = %q but Get says %q", e.Key, e.Value, s)
		}
	}
	if n, err := db.Count(""); err != nil || n != len(got) {
		t.Fatalf("Count = %d, %v; Scan found %d", n, err, len(got))
	}
	return got
}

func wantDump(t testing.TB, db *DB, want map[string]string) {
	t.Helper()
	if diff := diffMaps(dump(t, db), want); diff != "" {
		t.Fatal(diff)
	}
}

func diffMaps(got, want map[string]string) string {
	for k, v := range want {
		if g, ok := got[k]; !ok || g != v {
			return fmt.Sprintf("key %q: got %.40q (present %v), want %.40q", k, g, ok, v)
		}
	}
	for k, v := range got {
		if _, ok := want[k]; !ok {
			return fmt.Sprintf("unexpected key %q = %.40q", k, v)
		}
	}
	return ""
}

func eventually(t testing.TB, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !cond(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
	}
}

func glob(t testing.TB, dir, pattern string) []string {
	t.Helper()
	names, err := filepath.Glob(filepath.Join(dir, pattern))
	must(t, err)
	return names
}

func testRand() *rand.Rand { return rand.New(rand.NewPCG(1, 2)) }

// memFile is a read-only vfs.File over bytes.
type memFile struct {
	vfs.File
	*strings.Reader
	size int64
}

func newMemFile(b []byte) *memFile {
	return &memFile{Reader: strings.NewReader(string(b)), size: int64(len(b))}
}
func (f *memFile) Read(p []byte) (int, error)              { return f.Reader.Read(p) }
func (f *memFile) ReadAt(p []byte, off int64) (int, error) { return f.Reader.ReadAt(p, off) }
func (f *memFile) Name() string                            { return "test.sst" }
func (f *memFile) Close() error                            { return nil }
func (f *memFile) Stat() (fs.FileInfo, error)              { return memInfo{size: f.size}, nil }

type memInfo struct {
	fs.FileInfo
	size int64
}

func (i memInfo) Size() int64 { return i.size }

// group is a WaitGroup that starts its goroutines.
type group struct{ sync.WaitGroup }

func (g *group) run(f func()) {
	g.Add(1)
	go func() {
		defer g.Done()
		f()
	}()
}
