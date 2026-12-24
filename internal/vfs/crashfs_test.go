package vfs

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
)

const crashSeeds = 400

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func openCrash(t testing.TB, c FS, name string, flag int) File {
	t.Helper()
	f, err := c.OpenFile(name, flag, 0o644)
	must(t, err)
	return f
}

func write(t testing.TB, f File, data string) {
	t.Helper()
	n, err := f.Write([]byte(data))
	must(t, err)
	if n != len(data) {
		t.Fatalf("wrote %d of %d bytes", n, len(data))
	}
}

// put creates a file with synced contents. Its name is not durable.
func put(t testing.TB, c FS, name, data string) {
	t.Helper()
	f := openCrash(t, c, name, os.O_CREATE|os.O_TRUNC|os.O_WRONLY)
	write(t, f, data)
	must(t, f.Sync())
	must(t, f.Close())
}

// read returns the contents of a file, or "<none>" if it does not exist.
func read(t testing.TB, c FS, name string) string {
	t.Helper()
	f, err := c.OpenFile(name, os.O_RDONLY, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return "<none>"
	}
	must(t, err)
	defer f.Close()
	data, err := io.ReadAll(f)
	must(t, err)
	return string(data)
}

// outcomes crashes c with many seeds and counts the results of look.
func outcomes(c *CrashFS, look func(*CrashFS) string) map[string]int {
	seen := map[string]int{}
	for seed := range int64(crashSeeds) {
		seen[look(c.Crash(rand.New(rand.NewSource(seed))))]++
	}
	return seen
}

func wantExactly(t testing.TB, got map[string]int, want ...string) {
	t.Helper()
	for _, w := range want {
		if got[w] == 0 {
			t.Errorf("outcome %q never happened; got %v", w, got)
		}
	}
	if len(got) != len(want) {
		t.Errorf("got outcomes %v, want exactly %q", got, want)
	}
}

func TestCrashFSUnsyncedDataCanVanish(t *testing.T) {
	c := NewCrashFS()
	f := openCrash(t, c, "/f", os.O_CREATE|os.O_WRONLY)
	must(t, c.SyncDir("/"))
	write(t, f, "hello")

	got := outcomes(c, func(c *CrashFS) string { return read(t, c, "/f") })
	for _, want := range []string{"", "hell", "hello", "he\x00\x00\x00"} {
		if got[want] == 0 {
			t.Errorf("outcome %q never happened", want)
		}
	}
	garbage := false
	for s := range got {
		if len(s) > 5 {
			t.Errorf("file grew to %q", s)
		}
		if !strings.HasPrefix("hello", strings.TrimRight(s, "\x00")) {
			garbage = true
		}
	}
	if !garbage {
		t.Error("the tail was never garbage")
	}
	if s := read(t, c.CrashStrict(), "/f"); s != "" {
		t.Errorf("strict crash kept unsynced data %q", s)
	}
}

func TestCrashFSNameNeedsSyncDir(t *testing.T) {
	c := NewCrashFS()
	put(t, c, "/f", "data")
	look := func(c *CrashFS) string { return read(t, c, "/f") }
	wantExactly(t, outcomes(c, look), "<none>", "data")
	if s := look(c.CrashStrict()); s != "<none>" {
		t.Errorf("strict crash kept a name without SyncDir: %q", s)
	}

	c = NewCrashFS()
	put(t, c, "/f", "data")
	must(t, c.SyncDir("/"))
	wantExactly(t, outcomes(c, look), "data")
	if s := look(c.CrashStrict()); s != "data" {
		t.Errorf("strict crash = %q", s)
	}
}

func TestCrashFSNewDirectoryNeedsParentSync(t *testing.T) {
	c := NewCrashFS()
	must(t, c.MkdirAll("/a/b", 0o755))
	put(t, c, "/a/b/f", "data")
	must(t, c.SyncDir("/a/b"))
	look := func(c *CrashFS) string { return read(t, c, "/a/b/f") }
	wantExactly(t, outcomes(c, look), "<none>", "data")

	c = NewCrashFS()
	must(t, c.MkdirAll("/a/b", 0o755))
	put(t, c, "/a/b/f", "data")
	for _, dir := range []string{"/a/b", "/a", "/"} {
		must(t, c.SyncDir(dir))
	}
	wantExactly(t, outcomes(c, look), "data")
}

func TestCrashFSRenameIsAtomicAndRevertible(t *testing.T) {
	setup := func() *CrashFS {
		c := NewCrashFS()
		put(t, c, "/cur", "old")
		put(t, c, "/tmp", "new")
		must(t, c.SyncDir("/"))
		must(t, c.Rename("/tmp", "/cur"))
		return c
	}
	look := func(c *CrashFS) string { return read(t, c, "/cur") + "," + read(t, c, "/tmp") }

	c := setup()
	if s := look(c); s != "new,<none>" {
		t.Fatalf("before the crash: %s", s)
	}
	wantExactly(t, outcomes(c, look), "old,new", "new,<none>")
	if s := look(c.CrashStrict()); s != "old,new" {
		t.Errorf("strict crash kept an unsynced rename: %s", s)
	}

	c = setup()
	must(t, c.SyncDir("/"))
	wantExactly(t, outcomes(c, look), "new,<none>")
}

func TestCrashFSRenameDoesNotSyncData(t *testing.T) {
	c := NewCrashFS()
	put(t, c, "/cur", "old")
	f := openCrash(t, c, "/tmp", os.O_CREATE|os.O_WRONLY)
	write(t, f, "new")
	must(t, c.Rename("/tmp", "/cur"))
	must(t, c.SyncDir("/"))
	got := outcomes(c, func(c *CrashFS) string { return read(t, c, "/cur") })
	if got[""] == 0 || got["new"] == 0 || got["old"] != 0 {
		t.Errorf("got %v, want an empty file and the new contents but never the old", got)
	}
}

func TestCrashFSRenameAcrossDirectories(t *testing.T) {
	setup := func() *CrashFS {
		c := NewCrashFS()
		must(t, c.MkdirAll("/a", 0o755))
		must(t, c.MkdirAll("/b", 0o755))
		put(t, c, "/a/x", "data")
		must(t, c.SyncDir("/"))
		must(t, c.SyncDir("/a"))
		must(t, c.Rename("/a/x", "/b/x"))
		return c
	}
	look := func(c *CrashFS) string { return read(t, c, "/a/x") + "," + read(t, c, "/b/x") }

	wantExactly(t, outcomes(setup(), look), "data,<none>", "<none>,data")

	c := setup()
	must(t, c.SyncDir("/a"))
	wantExactly(t, outcomes(c, look), "data,<none>", "<none>,data")

	c = setup()
	must(t, c.SyncDir("/b"))
	wantExactly(t, outcomes(c, look), "<none>,data")
}

// Moving a durable file into a directory whose own name is not durable must
// not lose the file: journaling filesystems order the two.
func TestCrashFSMoveNeverLosesFile(t *testing.T) {
	for _, syncDst := range []bool{false, true} {
		c := NewCrashFS()
		put(t, c, "/x", "data")
		must(t, c.SyncDir("/"))
		must(t, c.MkdirAll("/new/deep", 0o755))
		must(t, c.Rename("/x", "/new/deep/x"))
		if syncDst {
			must(t, c.SyncDir("/new/deep"))
		}
		must(t, c.Rename("/new/deep/x", "/y"))
		must(t, c.Remove("/new/deep"))
		got := outcomes(c, func(c *CrashFS) string {
			var at []string
			for _, name := range []string{"/x", "/new/deep/x", "/y"} {
				if read(t, c, name) == "data" {
					at = append(at, name)
				}
			}
			return strings.Join(at, ",")
		})
		if syncDst {
			wantExactly(t, got, "/new/deep/x", "/y")
		} else {
			wantExactly(t, got, "/x", "/new/deep/x", "/y")
		}
	}
}

func TestCrashFSRemoveCanRevert(t *testing.T) {
	c := NewCrashFS()
	put(t, c, "/f", "data")
	must(t, c.SyncDir("/"))
	must(t, c.Remove("/f"))
	look := func(c *CrashFS) string { return read(t, c, "/f") }
	wantExactly(t, outcomes(c, look), "<none>", "data")
	if s := look(c.CrashStrict()); s != "data" {
		t.Errorf("strict crash kept an unsynced remove: %q", s)
	}
}

func TestCrashFSLink(t *testing.T) {
	setup := func() *CrashFS {
		c := NewCrashFS()
		must(t, c.MkdirAll("/a", 0o755))
		must(t, c.MkdirAll("/b", 0o755))
		must(t, c.SyncDir("/"))
		put(t, c, "/a/x", "1")
		must(t, c.Link("/a/x", "/b/x"))
		must(t, c.SyncDir("/b"))
		return c
	}
	look := func(c *CrashFS) string { return read(t, c, "/a/x") + "," + read(t, c, "/b/x") }
	c := setup()
	if err := c.Link("/a/x", "/b/x"); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("link over an existing name: %v", err)
	}
	wantExactly(t, outcomes(c, look), "<none>,1", "1,1")

	// Both names must still be one file after a crash.
	c = setup()
	must(t, c.SyncDir("/a"))
	after := c.CrashStrict()
	write(t, openCrash(t, after, "/a/x", os.O_WRONLY|os.O_APPEND), "2")
	if s := look(after); s != "12,12" {
		t.Errorf("after the crash the link was split: %s", s)
	}
}

// Unsynced directory operations on unrelated names need not survive in order,
// but operations on the same name must.
func TestCrashFSDirectoryOpSubsets(t *testing.T) {
	c := NewCrashFS()
	put(t, c, "/1", "")
	put(t, c, "/2", "")
	exists := func(c *CrashFS) string {
		var names []string
		list, err := c.ReadDir("/")
		must(t, err)
		for _, e := range list {
			names = append(names, e.Name())
		}
		return strings.Join(names, ",")
	}
	wantExactly(t, outcomes(c, exists), "", "1", "2", "1,2")

	c = NewCrashFS()
	put(t, c, "/f", "a")
	must(t, c.Remove("/f"))
	put(t, c, "/f", "b")
	must(t, c.Rename("/f", "/g"))
	wantExactly(t, outcomes(c, func(c *CrashFS) string { return read(t, c, "/f") + "," + read(t, c, "/g") }),
		"<none>,<none>", "a,<none>", "b,<none>", "<none>,b")
}

func TestCrashFSDirectoryRenames(t *testing.T) {
	c := NewCrashFS()
	must(t, c.MkdirAll("/a", 0o755))
	must(t, c.MkdirAll("/b", 0o755))
	put(t, c, "/a/f", "A")
	put(t, c, "/b/f", "B")
	for _, dir := range []string{"/a", "/b", "/"} {
		must(t, c.SyncDir(dir))
	}
	if err := c.Rename("/a", "/a/sub"); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("moving a directory into itself: %v", err)
	}
	// Dropping only the middle rename would make /a and /b contain each other.
	must(t, c.Rename("/a", "/b/a"))
	must(t, c.Rename("/b/a", "/a"))
	must(t, c.Rename("/b", "/a/b"))
	wantExactly(t, outcomes(c, func(c *CrashFS) string {
		var at []string
		for _, name := range []string{"/a/f", "/b/f", "/b/a/f", "/a/b/f"} {
			if s := read(t, c, name); s != "<none>" {
				at = append(at, name+s)
			}
		}
		return strings.Join(at, " ")
	}), "/a/fA /b/fB", "/b/fB /b/a/fA", "/a/fA /a/b/fB")
}

func TestCrashFSPagesPersistOutOfOrder(t *testing.T) {
	c := NewCrashFS()
	f := openCrash(t, c, "/f", os.O_CREATE|os.O_WRONLY)
	must(t, c.SyncDir("/"))
	page := func(b string) string { return strings.Repeat(b, crashPageSize) }
	write(t, f, page("s"))
	must(t, f.Sync())
	write(t, f, page("a"))
	write(t, f, page("b"))
	got := outcomes(c, func(c *CrashFS) string {
		s := read(t, c, "/f")
		if !strings.HasPrefix(s, page("s")) {
			t.Fatal("synced data was damaged")
		}
		return s[crashPageSize:]
	})
	if got[page("\x00")+page("b")] == 0 {
		t.Error("the second page never survived without the first")
	}
	if got[page("a")] == 0 || got[page("a")+page("b")] == 0 || got[""] == 0 {
		t.Error("an in-order outcome never happened")
	}

	// Within one page, a later write never survives without an earlier one.
	c = NewCrashFS()
	f = openCrash(t, c, "/f", os.O_CREATE|os.O_WRONLY)
	must(t, c.SyncDir("/"))
	write(t, f, "aaaaaaaa")
	write(t, f, "bbbbbbbb")
	for s := range outcomes(c, func(c *CrashFS) string { return read(t, c, "/f") }) {
		if strings.HasSuffix(s, "bbbbbbbb") && s != "aaaaaaaabbbbbbbb" {
			t.Errorf("half of a page went back in time: %q", s)
		}
	}
}

func TestCrashFSUnsyncedOverwrite(t *testing.T) {
	c := NewCrashFS()
	put(t, c, "/f", "oldold")
	must(t, c.SyncDir("/"))
	f := openCrash(t, c, "/f", os.O_WRONLY)
	write(t, f, "new")
	// Bytes the write did not touch are never damaged, and no byte is garbage.
	wantExactly(t, outcomes(c, func(c *CrashFS) string { return read(t, c, "/f") }),
		"oldold", "nldold", "nedold", "newold")
}

func TestCrashFSUnsyncedTruncate(t *testing.T) {
	c := NewCrashFS()
	put(t, c, "/f", "keep-drop")
	must(t, c.SyncDir("/"))
	f := openCrash(t, c, "/f", os.O_RDWR)
	must(t, f.Truncate(4))
	got := outcomes(c, func(c *CrashFS) string {
		s := read(t, c, "/f")
		if !strings.HasPrefix(s, "keep") {
			t.Fatalf("truncation damaged what it kept: %q", s)
		}
		return s
	})
	if got["keep"] == 0 || got["keep-drop"] == 0 {
		t.Errorf("got %v, want both the old and the new length", got)
	}

	// O_TRUNC is as volatile as Truncate.
	c = NewCrashFS()
	put(t, c, "/f", "data")
	must(t, c.SyncDir("/"))
	openCrash(t, c, "/f", os.O_WRONLY|os.O_TRUNC)
	if s := read(t, c, "/f"); s != "" {
		t.Fatalf("O_TRUNC left %q", s)
	}
	if s := read(t, c.CrashStrict(), "/f"); s != "data" {
		t.Errorf("strict crash kept an unsynced O_TRUNC: %q", s)
	}
}

// Once a truncation and a later extension are on disk, content from before the
// truncation must not come back.
func TestCrashFSTruncatedDataStaysGone(t *testing.T) {
	c := NewCrashFS()
	put(t, c, "/f", strings.Repeat("o", 2*crashPageSize))
	must(t, c.SyncDir("/"))
	f := openCrash(t, c, "/f", os.O_WRONLY|os.O_APPEND)
	must(t, f.Truncate(10))
	write(t, f, strings.Repeat("n", 3*crashPageSize))
	outcomes(c, func(c *CrashFS) string {
		s := read(t, c, "/f")
		if len(s) > 2*crashPageSize && strings.Contains(s[10:], strings.Repeat("o", 100)) {
			t.Fatal("truncated data reappeared inside a longer file")
		}
		return ""
	})

	// While the truncation is not on disk, neither is data that replaced what
	// it cut off: the file still points at the old blocks.
	old := strings.Repeat("o", 2*crashPageSize)
	c = NewCrashFS()
	put(t, c, "/f", old)
	must(t, c.SyncDir("/"))
	f = openCrash(t, c, "/f", os.O_WRONLY|os.O_TRUNC)
	write(t, f, strings.Repeat("n", crashPageSize))
	outcomes(c, func(c *CrashFS) string {
		if s := read(t, c, "/f"); len(s) > crashPageSize && s != old {
			t.Fatal("new data appeared in a file that was never truncated")
		}
		return ""
	})
}

func TestCrashFSSameSeedSameResult(t *testing.T) {
	run := func(seed int64) string {
		rng := rand.New(rand.NewSource(seed))
		c := NewCrashFS()
		for i := range 60 {
			f := openCrash(t, c, fmt.Sprintf("/f%d", i%20), os.O_CREATE|os.O_WRONLY|os.O_APPEND)
			write(t, f, strings.Repeat(string(rune('a'+i%26)), rng.Intn(9000)+1))
			if rng.Intn(3) == 0 {
				must(t, f.Sync())
			}
		}
		return dump(t, c.Crash(rng))
	}
	first := run(1)
	for range 10 {
		if run(1) != first {
			t.Fatal("the same seed gave a different crash")
		}
	}
	if run(2) == first {
		t.Fatal("the seed has no effect")
	}
}

func dump(t testing.TB, c *CrashFS) string {
	var b strings.Builder
	list, err := c.ReadDir("/")
	must(t, err)
	for _, e := range list {
		fmt.Fprintf(&b, "%s=%q\n", e.Name(), read(t, c, "/"+e.Name()))
	}
	return b.String()
}

func TestCrashFSDeadAfterCrash(t *testing.T) {
	c := NewCrashFS()
	put(t, c, "/f", "data")
	must(t, c.SyncDir("/"))
	f := openCrash(t, c, "/f", os.O_RDWR)
	lock, err := c.Lock("/LOCK")
	must(t, err)
	if _, err := c.Lock("/LOCK"); !errors.Is(err, ErrLocked) {
		t.Fatalf("second lock: %v", err)
	}
	must(t, c.SyncDir("/"))
	after := c.CrashStrict()

	buf := make([]byte, 1)
	for name, op := range map[string]func() error{
		"open":     func() error { _, err := c.OpenFile("/f", os.O_RDONLY, 0); return err },
		"remove":   func() error { return c.Remove("/f") },
		"rename":   func() error { return c.Rename("/f", "/g") },
		"link":     func() error { return c.Link("/f", "/g") },
		"mkdir":    func() error { return c.MkdirAll("/d", 0o755) },
		"readdir":  func() error { _, err := c.ReadDir("/"); return err },
		"stat":     func() error { _, err := c.Stat("/f"); return err },
		"syncdir":  func() error { return c.SyncDir("/") },
		"lock":     func() error { _, err := c.Lock("/L2"); return err },
		"unlock":   lock.Close,
		"read":     func() error { _, err := f.Read(buf); return err },
		"readat":   func() error { _, err := f.ReadAt(buf, 0); return err },
		"write":    func() error { _, err := f.Write(buf); return err },
		"sync":     f.Sync,
		"truncate": func() error { return f.Truncate(0) },
		"fstat":    func() error { _, err := f.Stat(); return err },
		"close":    f.Close,
	} {
		if err := op(); !errors.Is(err, ErrCrashed) {
			t.Errorf("%s after a crash: %v", name, err)
		}
	}
	if !c.Crashed() || after.Crashed() {
		t.Error("Crashed is wrong")
	}
	if s := read(t, after, "/f"); s != "data" {
		t.Errorf("survivor holds %q", s)
	}
	lock, err = after.Lock("/LOCK")
	must(t, err) // the old lock died
	must(t, lock.Close())
	if err := lock.Close(); !errors.Is(err, fs.ErrClosed) {
		t.Errorf("second unlock: %v", err)
	}
	lock, err = after.Lock("/LOCK")
	must(t, err)
	must(t, lock.Close())
}

// replaceFile atomically replaces /db/cur; the flags leave out one step each.
func replaceFile(c FS, data string, skipSync, skipSyncDir bool) error {
	f, err := c.OpenFile("/db/tmp", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write([]byte(data)); err != nil {
		return err
	}
	if !skipSync {
		if err := f.Sync(); err != nil {
			return err
		}
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := c.Rename("/db/tmp", "/db/cur"); err != nil {
		return err
	}
	if skipSyncDir {
		return nil
	}
	return c.SyncDir("/db")
}

// This is how the engine's tests use CrashFS: run a workload, cut the power at
// every operation, and check the promise. A correct protocol must pass and one
// with a missing sync must be caught.
func TestCrashFSEnumeratesCrashPoints(t *testing.T) {
	violations := func(skipSync, skipSyncDir bool) int {
		setup := func() *CrashFS {
			c := NewCrashFS()
			must(t, c.MkdirAll("/db", 0o755))
			must(t, c.SyncDir("/"))
			must(t, replaceFile(c, "v0", false, false))
			return c
		}
		workload := func(c *CrashFS) (acked int, err error) {
			for i := 1; i <= 3; i++ {
				if err := replaceFile(c, fmt.Sprintf("v%d", i), skipSync, skipSyncDir); err != nil {
					return i - 1, err
				}
			}
			return 3, nil
		}
		c := setup()
		before := c.Ops()
		_, err := workload(c)
		must(t, err)
		total := c.Ops()
		if !skipSync && !skipSyncDir && total-before != 15 {
			t.Fatalf("workload took %d operations, want 5 per replacement", total-before)
		}

		bad := 0
		for n := before + 1; n <= total+1; n++ {
			c := setup()
			c.SetCrashPoint(n)
			acked, err := workload(c)
			if n <= total != errors.Is(err, ErrCrashed) || c.Crashed() != (n <= total) {
				t.Fatalf("crash point %d of %d: err %v", n, total, err)
			}
			for seed := range int64(40) {
				got := read(t, c.Crash(rand.New(rand.NewSource(seed))), "/db/cur")
				if got != fmt.Sprintf("v%d", acked) && got != fmt.Sprintf("v%d", acked+1) {
					bad++
				}
			}
			if got := read(t, c.CrashStrict(), "/db/cur"); got != fmt.Sprintf("v%d", acked) {
				bad++
			}
		}
		return bad
	}
	if n := violations(false, false); n != 0 {
		t.Errorf("a correct protocol failed %d times", n)
	}
	if violations(true, false) == 0 {
		t.Error("a missing file sync was not caught")
	}
	if violations(false, true) == 0 {
		t.Error("a missing directory sync was not caught")
	}
}

// The operation that was running when the power failed may have reached the disk.
func TestCrashFSInFlightOperation(t *testing.T) {
	c := NewCrashFS()
	put(t, c, "/a", "data")
	must(t, c.SyncDir("/"))
	c.SetCrashPoint(c.Ops() + 1)
	if err := c.Rename("/a", "/b"); !errors.Is(err, ErrCrashed) {
		t.Fatalf("rename at the crash point: %v", err)
	}
	wantExactly(t, outcomes(c, func(c *CrashFS) string { return read(t, c, "/a") + "," + read(t, c, "/b") }),
		"data,<none>", "<none>,data")

	c = NewCrashFS()
	f := openCrash(t, c, "/f", os.O_CREATE|os.O_WRONLY)
	must(t, c.SyncDir("/"))
	write(t, f, "xy")
	c.SetCrashPoint(c.Ops() + 1)
	if err := f.Sync(); !errors.Is(err, ErrCrashed) {
		t.Fatalf("sync at the crash point: %v", err)
	}
	if s := read(t, c.CrashStrict(), "/f"); s != "" {
		t.Errorf("an interrupted sync guaranteed %q", s)
	}
}

// Random workloads: whatever is durable must survive every crash unchanged.
func TestCrashFSDurableStateAlwaysSurvives(t *testing.T) {
	for seed := range int64(200) {
		rng := rand.New(rand.NewSource(seed))
		c := NewCrashFS()
		durable := map[string]string{} // files untouched since they became durable
		current := map[string]string{}
		for range 80 {
			name := fmt.Sprintf("/f%d", rng.Intn(6))
			switch rng.Intn(6) {
			case 0, 1, 2:
				f := openCrash(t, c, name, os.O_CREATE|os.O_WRONLY|os.O_APPEND)
				data := strings.Repeat(string(rune('a'+rng.Intn(26))), rng.Intn(6000)+1)
				write(t, f, data)
				must(t, f.Sync())
				current[name] += data
				if _, ok := durable[name]; ok {
					durable[name] = current[name]
				}
			case 3:
				err := c.Remove(name)
				if _, ok := current[name]; ok != (err == nil) {
					t.Fatalf("remove %s: %v", name, err)
				}
				delete(current, name)
				delete(durable, name)
			case 4:
				to := fmt.Sprintf("/f%d", rng.Intn(6))
				if _, ok := current[name]; !ok || to == name {
					continue
				}
				must(t, c.Rename(name, to))
				current[to] = current[name]
				delete(current, name)
				delete(durable, name)
				delete(durable, to)
			case 5:
				must(t, c.SyncDir("/"))
				clear(durable)
				for k, v := range current {
					durable[k] = v
				}
			}
		}
		for name, want := range current {
			if got := read(t, c, name); got != want {
				t.Fatalf("seed %d: %s differs before the crash", seed, name)
			}
		}
		for range 5 {
			after := c.Crash(rng)
			for name, want := range durable {
				if got := read(t, after, name); got != want {
					t.Fatalf("seed %d: durable %s has %d bytes, want %d", seed, name, len(got), len(want))
				}
			}
		}
	}
}

func TestCrashFSFileSemantics(t *testing.T) {
	c := NewCrashFS()
	if _, err := c.OpenFile("/f", os.O_RDWR, 0); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("open missing: %v", err)
	}
	if _, err := c.OpenFile("/no/f", os.O_CREATE|os.O_RDWR, 0o644); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("create in a missing directory: %v", err)
	}
	f := openCrash(t, c, "f", os.O_CREATE|os.O_EXCL|os.O_RDWR)
	if _, err := c.OpenFile("/f", os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o644); !errors.Is(err, fs.ErrExist) {
		t.Errorf("exclusive create of an existing file: %v", err)
	}
	write(t, f, "0123456789")
	buf := make([]byte, 4)
	if n, err := f.ReadAt(buf, 2); n != 4 || err != nil || string(buf) != "2345" {
		t.Errorf("ReadAt = %d, %v, %q", n, err, buf)
	}
	if n, err := f.ReadAt(buf, 8); n != 2 || err != io.EOF {
		t.Errorf("short ReadAt = %d, %v", n, err)
	}
	if n, err := f.Read(buf); n != 0 || err != io.EOF {
		t.Errorf("Read at the end = %d, %v", n, err)
	}
	// Writing past a truncation leaves zeros, not the old bytes.
	must(t, f.Truncate(2))
	write(t, f, "x")
	if s := read(t, c, "/f"); s != "01\x00\x00\x00\x00\x00\x00\x00\x00x" {
		t.Errorf("sparse write gave %q", s)
	}
	info, err := f.Stat()
	must(t, err)
	if info.Size() != 11 || info.Name() != "f" || info.IsDir() {
		t.Errorf("stat = %v", info)
	}

	// An open file outlives its name.
	must(t, c.Remove("/f"))
	if n, err := f.ReadAt(buf, 0); n != 4 || err != nil {
		t.Errorf("read of a removed file = %d, %v", n, err)
	}
	must(t, f.Close())
	if _, err := f.Write(buf); !errors.Is(err, fs.ErrClosed) {
		t.Errorf("write after close: %v", err)
	}

	put(t, c, "/g", "x")
	ro := openCrash(t, c, "/g", os.O_RDONLY)
	if _, err := ro.Write(buf); err == nil {
		t.Error("wrote to a read-only file")
	}
	if err := ro.Truncate(0); err == nil {
		t.Error("truncated a read-only file")
	}

	must(t, c.MkdirAll("/d/e", 0o755))
	must(t, c.MkdirAll("/d/e", 0o755))
	if err := c.Remove("/d"); !errors.Is(err, syscall.ENOTEMPTY) {
		t.Errorf("remove of a full directory: %v", err)
	}
	if err := c.MkdirAll("/g/h", 0o755); !errors.Is(err, syscall.ENOTDIR) {
		t.Errorf("mkdir below a file: %v", err)
	}
	if err := c.Rename("/g", "/d"); !errors.Is(err, fs.ErrExist) {
		t.Errorf("rename onto a directory: %v", err)
	}
	if err := c.SyncDir("/missing"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("sync of a missing directory: %v", err)
	}
	list, err := c.ReadDir("/")
	must(t, err)
	if len(list) != 2 || list[0].Name() != "d" || !list[0].IsDir() || list[1].Name() != "g" {
		t.Errorf("ReadDir = %v", list)
	}
	// Failures and reads are not crash points.
	before := c.Ops()
	c.Remove("/missing")
	c.Stat("/g")
	read(t, c, "/g")
	if c.Ops() != before {
		t.Error("a read or a failed operation was counted")
	}
}

func TestCrashFSConcurrentUse(t *testing.T) {
	c := NewCrashFS()
	c.SetCrashPoint(300)
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			name := fmt.Sprintf("/f%d", i)
			f, err := c.OpenFile(name, os.O_CREATE|os.O_RDWR, 0o644)
			for err == nil {
				if _, err = f.Write(bytes.Repeat([]byte{byte(i)}, 100)); err == nil {
					f.ReadAt(make([]byte, 10), 0)
					err = f.Sync()
				}
				if err == nil {
					err = c.SyncDir("/")
				}
			}
			if !errors.Is(err, ErrCrashed) {
				t.Errorf("worker stopped with %v", err)
			}
		}()
	}
	wg.Wait()
	if got := c.Ops(); got != 300 {
		t.Errorf("counted %d operations, want 300", got)
	}
	c.Crash(rand.New(rand.NewSource(1)))
}

// A process that dies loses nothing it wrote, but does not make it durable.
func TestCrashFSRestart(t *testing.T) {
	c := NewCrashFS()
	if _, err := c.Lock("LOCK"); err != nil {
		t.Fatal(err)
	}
	f, err := c.OpenFile("f", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("abc")); err != nil {
		t.Fatal(err)
	}
	next := c.Restart()
	if _, err := f.Write([]byte("d")); !errors.Is(err, ErrCrashed) {
		t.Errorf("write by the dead process: %v", err)
	}
	if _, err := next.Lock("LOCK"); err != nil {
		t.Errorf("the lock outlived its process: %v", err)
	}
	if info, err := next.Stat("f"); err != nil || info.Size() != 3 {
		t.Errorf("after the restart: %v, %v", info, err)
	}
	if _, err := next.CrashStrict().Stat("f"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("restarting made an unsynced file durable: %v", err)
	}
}
