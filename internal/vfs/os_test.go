package vfs

import (
	"bufio"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestLockExcludesSecondHolder(t *testing.T) {
	name := filepath.Join(t.TempDir(), "LOCK")
	first, err := OS().Lock(name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OS().Lock(name); !errors.Is(err, ErrLocked) {
		t.Fatalf("second Lock = %v, want ErrLocked", err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	again, err := OS().Lock(name)
	if err != nil {
		t.Fatalf("Lock after release: %v", err)
	}
	again.Close()
}

func TestLockUnusablePathIsNotErrLocked(t *testing.T) {
	_, err := OS().Lock(filepath.Join(t.TempDir(), "missing", "LOCK"))
	if err == nil || errors.Is(err, ErrLocked) {
		t.Fatalf("Lock in a missing directory = %v, want a plain error", err)
	}
}

// The lock must be released by the kernel when its holder is killed.
func TestLockReleasedWhenProcessDies(t *testing.T) {
	if name := os.Getenv("SIDER_VFS_LOCK_CHILD"); name != "" {
		if _, err := OS().Lock(name); err != nil {
			os.Exit(3)
		}
		os.Stdout.WriteString("locked\n")
		time.Sleep(time.Minute)
		os.Exit(0)
	}
	name := filepath.Join(t.TempDir(), "LOCK")
	cmd := exec.Command(os.Args[0], "-test.run=^TestLockReleasedWhenProcessDies$")
	cmd.Env = append(os.Environ(), "SIDER_VFS_LOCK_CHILD="+name)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(out).ReadString('\n')
	if err != nil || line != "locked\n" {
		cmd.Process.Kill()
		t.Fatalf("child said %q, %v", line, err)
	}
	if _, err := OS().Lock(name); !errors.Is(err, ErrLocked) {
		t.Errorf("Lock while child holds it = %v, want ErrLocked", err)
	}
	cmd.Process.Kill()
	cmd.Wait()
	l, err := OS().Lock(name)
	if err != nil {
		t.Fatalf("Lock after child died: %v", err)
	}
	l.Close()
}

func TestSyncDir(t *testing.T) {
	dir := t.TempDir()
	if err := OS().SyncDir(dir); err != nil {
		t.Fatal(err)
	}
	if err := OS().SyncDir(filepath.Join(dir, "missing")); err == nil {
		t.Fatal("SyncDir of a missing directory succeeded")
	}
}

// The WAL relies on this: after a rollback, the next append lands at the new end.
func TestTruncateAppendHandle(t *testing.T) {
	name := filepath.Join(t.TempDir(), "f")
	f, err := OS().OpenFile(name, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for _, step := range []func() error{
		func() error { _, err := io.WriteString(f, "keepdrop"); return err },
		func() error { return f.Truncate(4) },
		func() error { _, err := io.WriteString(f, "new"); return err },
		f.Sync,
	} {
		if err := step(); err != nil {
			t.Fatal(err)
		}
	}
	got, err := os.ReadFile(name)
	if err != nil || string(got) != "keepnew" {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestOpenFileErrorReturnsNilFile(t *testing.T) {
	f, err := OS().OpenFile(filepath.Join(t.TempDir(), "missing"), os.O_RDONLY, 0)
	if err == nil || f != nil {
		t.Fatalf("got %v, %v", f, err)
	}
}
