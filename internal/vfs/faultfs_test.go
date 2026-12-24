package vfs

import (
	"errors"
	"io/fs"
	"os"
	"sync"
	"syscall"
	"testing"
)

func TestFaultFSEachOperation(t *testing.T) {
	custom := errors.New("custom")
	ops := map[FaultOp]struct {
		do   func(FS, File) error
		took func(FS) bool // whether the operation had its effect; nil if it has none
	}{
		OpOpen: {
			func(f FS, _ File) error {
				_, err := f.OpenFile("/d/new", os.O_CREATE|os.O_WRONLY, 0o644)
				return err
			},
			func(f FS) bool { return read(t, f, "/d/new") == "" },
		},
		OpRead:  {do: func(_ FS, file File) error { _, err := file.ReadAt(make([]byte, 1), 0); return err }},
		OpWrite: {func(_ FS, file File) error { _, err := file.Write([]byte("DATA")); return err }, func(f FS) bool { return read(t, f, "/d/f") == "DATA" }},
		OpSync: {
			func(_ FS, file File) error { return file.Sync() },
			nil,
		},
		OpSyncDir:  {do: func(f FS, _ File) error { return f.SyncDir("/d") }},
		OpTruncate: {func(_ FS, file File) error { return file.Truncate(1) }, func(f FS) bool { return read(t, f, "/d/f") == "d" }},
		OpRename:   {func(f FS, _ File) error { return f.Rename("/d/f", "/d/g") }, func(f FS) bool { return read(t, f, "/d/g") == "data" }},
		OpRemove:   {func(f FS, _ File) error { return f.Remove("/d/f") }, func(f FS) bool { return read(t, f, "/d/f") == "<none>" }},
		OpLink:     {func(f FS, _ File) error { return f.Link("/d/f", "/d/g") }, func(f FS) bool { return read(t, f, "/d/g") == "data" }},
	}
	for op, tc := range ops {
		for _, after := range []bool{false, true} {
			inner := NewCrashFS()
			must(t, inner.MkdirAll("/d", 0o755))
			put(t, inner, "/d/f", "data")
			ffs := NewFaultFS(inner)
			file := openCrash(t, ffs, "/d/f", os.O_RDWR)
			for other := range ops {
				if other != op {
					ffs.Add(FaultRule{Op: other})
				}
			}
			ft := ffs.Add(FaultRule{Op: op, Path: "/d*", Err: custom, After: after})
			if op != OpSyncDir {
				ft.Disable()
				ft = ffs.Add(FaultRule{Op: op, Path: "/d/*", Err: custom, After: after})
			}
			before := inner.Ops()
			if err := tc.do(ffs, file); !errors.Is(err, custom) {
				t.Errorf("%s (after=%v): got error %v", op, after, err)
			}
			if ft.Fired() != 1 {
				t.Errorf("%s: fired %d times", op, ft.Fired())
			}
			if tc.took != nil && tc.took(inner) != after {
				t.Errorf("%s (after=%v): wrong effect", op, after)
			}
			if op != OpRead && (inner.Ops() > before) != after {
				t.Errorf("%s (after=%v): reached the inner filesystem: %v", op, after, inner.Ops() > before)
			}
		}
	}
}

func TestFaultFSShortWrite(t *testing.T) {
	ffs := NewFaultFS(NewCrashFS())
	f := openCrash(t, ffs, "/wal.1", os.O_CREATE|os.O_WRONLY)
	ffs.Add(FaultRule{Op: OpWrite, Path: "wal.*", Nth: 2, ShortWrite: 3})
	write(t, f, "first,")
	n, err := f.Write([]byte("second"))
	if n != 3 || !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("short write = %d, %v", n, err)
	}
	write(t, f, ",third")
	if s := read(t, ffs, "/wal.1"); s != "first,sec,third" {
		t.Errorf("file holds %q", s)
	}
}

func TestFaultFSNthAndToggle(t *testing.T) {
	ffs := NewFaultFS(NewCrashFS())
	f := openCrash(t, ffs, "/f", os.O_CREATE|os.O_WRONLY)
	nth := ffs.Add(FaultRule{Op: OpSync, Nth: 2})
	pattern := func(n int) (s string) {
		for range n {
			if err := f.Sync(); err == nil {
				s += "."
			} else if errors.Is(err, ErrInjected) {
				s += "x"
			} else {
				t.Fatal(err)
			}
		}
		return s
	}
	if got := pattern(4); got != ".x.." {
		t.Errorf("nth: %s", got)
	}
	nth.Enable()
	if got := pattern(3); got != ".x." {
		t.Errorf("nth after re-enabling: %s", got)
	}
	nth.Disable()
	every := ffs.Add(FaultRule{Op: OpSync})
	if got := pattern(3); got != "xxx" {
		t.Errorf("every: %s", got)
	}
	every.Disable()
	if got := pattern(3); got != "..." {
		t.Errorf("disabled: %s", got)
	}
	if nth.Fired() != 2 || every.Fired() != 3 {
		t.Errorf("fired %d and %d times", nth.Fired(), every.Fired())
	}
}

func TestFaultFSPaths(t *testing.T) {
	for _, tc := range []struct {
		glob, name string
		want       bool
	}{
		{"", "/db/x.sst", true},
		{"*.sst", "/db/x.sst", true},
		{"*.sst", "/db/x.wal", false},
		{"/db/*.sst", "/db/x.sst", true},
		{"/db/*.sst", "/db/sub/x.sst", false},
		{"/db/*", "/db//x.sst", true},
	} {
		ffs := NewFaultFS(NewCrashFS())
		ffs.Add(FaultRule{Op: OpRemove, Path: tc.glob})
		if err := ffs.Remove(tc.name); errors.Is(err, ErrInjected) != tc.want {
			t.Errorf("glob %q on %q: %v", tc.glob, tc.name, err)
		}
	}
	// A rename matches on its destination too.
	c := NewCrashFS()
	put(t, c, "/tmp", "x")
	ffs := NewFaultFS(c)
	ffs.Add(FaultRule{Op: OpRename, Path: "MANIFEST"})
	if err := ffs.Rename("/tmp", "/MANIFEST"); !errors.Is(err, ErrInjected) {
		t.Errorf("rename onto MANIFEST: %v", err)
	}
}

func TestFaultFSPassesThrough(t *testing.T) {
	ffs := NewFaultFS(NewCrashFS())
	ffs.Add(FaultRule{Op: OpRemove, After: true})
	if err := ffs.Remove("/missing"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the real error was hidden: %v", err)
	}
	must(t, ffs.MkdirAll("/d", 0o755))
	put(t, ffs, "/d/f", "x")
	if list, err := ffs.ReadDir("/d"); err != nil || len(list) != 1 {
		t.Errorf("ReadDir = %v, %v", list, err)
	}
	if info, err := ffs.Stat("/d/f"); err != nil || info.Size() != 1 {
		t.Errorf("Stat = %v, %v", info, err)
	}
	lock, err := ffs.Lock("/d/LOCK")
	must(t, err)
	if _, err := ffs.Lock("/d/LOCK"); err == nil {
		t.Error("locked twice")
	}
	must(t, lock.Close())
}

func TestFaultFSToggleWhileInUse(t *testing.T) {
	ffs := NewFaultFS(NewCrashFS())
	ft := ffs.Add(FaultRule{Op: OpWrite})
	var wg sync.WaitGroup
	var mu sync.Mutex
	failed := 0
	for i := range 4 {
		f := openCrash(t, ffs, string(rune('a'+i)), os.O_CREATE|os.O_WRONLY)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				if _, err := f.Write([]byte("x")); err != nil {
					mu.Lock()
					failed++
					mu.Unlock()
				}
			}
		}()
	}
	for range 100 {
		ft.Disable()
		ft.Enable()
	}
	wg.Wait()
	if ft.Fired() != failed {
		t.Errorf("fired %d times but %d writes failed", ft.Fired(), failed)
	}
}
