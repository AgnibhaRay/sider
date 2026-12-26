package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

const (
	// Backups are made under this prefix, which no backup name can have, and
	// renamed when they are complete.
	partialPrefix = ".partial-"
	backupLock    = ".lock"
	maxBackupName = 128
)

var (
	errBackupsOff    = errors.New("backups are disabled; start the server with --backup-dir")
	errBackupName    = fmt.Errorf("invalid backup name: use at most %d letters, digits, dots, dashes and underscores, not starting with a dot", maxBackupName)
	errBackupExists  = errors.New("a backup with this name already exists")
	errBackupRunning = errors.New("another backup is running")
	errBackupFailed  = errors.New("backup failed; the server log has the reason")
)

// BackupDir is a directory that holds backups, one subdirectory each. It
// belongs to one server at a time.
type BackupDir struct {
	dir  string
	fs   vfs.FS
	lock io.Closer

	running     atomic.Bool
	lastSuccess atomic.Int64 // Unix seconds; 0 = none since the server started
	failures    atomic.Uint64
}

// OpenBackupDir creates dir if necessary and removes what an interrupted backup
// left in it. The database, which must exist, may not overlap with dir: backup
// names would mix with its files.
func OpenBackupDir(dir, dataDir, walPath string) (*BackupDir, error) {
	if in, err := inside(dir, dataDir); err != nil {
		return nil, err
	} else if in {
		return nil, fmt.Errorf("%s is the data directory %s or inside it", dir, dataDir)
	}
	for _, d := range []string{dataDir, filepath.Dir(walPath)} {
		if in, err := inside(d, dir); err != nil {
			return nil, err
		} else if in {
			return nil, fmt.Errorf("%s holds database files (%s); use a directory of its own", dir, d)
		}
	}

	b := &BackupDir{dir: dir, fs: vfs.OS()}
	if err := b.fs.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	// Make the path to dir durable. Best effort: not every directory above is
	// ours to open.
	for d := dir; d != filepath.Dir(d); d = filepath.Dir(d) {
		b.fs.SyncDir(filepath.Dir(d))
	}
	// Without the lock, a second server would remove the backup this one is making.
	lock, err := b.fs.Lock(filepath.Join(dir, backupLock))
	if errors.Is(err, vfs.ErrLocked) {
		return nil, fmt.Errorf("%s is in use by another server", dir)
	}
	if err != nil {
		return nil, err
	}
	b.lock = lock
	entries, err := b.fs.ReadDir(dir)
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), partialPrefix) {
			err = errors.Join(err, os.RemoveAll(filepath.Join(dir, e.Name())))
		}
	}
	if err != nil {
		lock.Close()
		return nil, err
	}
	return b, nil
}

// Close lets another server use the directory.
func (b *BackupDir) Close() error { return b.lock.Close() }

// inside reports whether path, which need not exist, is root or below it. It
// compares files, not names, because of symbolic links and case-insensitive
// filesystems.
func inside(path, root string) (bool, error) {
	want, err := os.Stat(root)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if path, err = filepath.Abs(path); err != nil {
		return false, err
	}
	for {
		resolved, err := filepath.EvalSymlinks(path)
		if err == nil {
			path = resolved
			break
		}
		if parent := filepath.Dir(path); errors.Is(err, fs.ErrNotExist) && parent != path {
			path = parent
			continue
		}
		return false, err
	}
	for {
		info, err := os.Stat(path)
		if err != nil {
			return false, err
		}
		if os.SameFile(info, want) {
			return true, nil
		}
		parent := filepath.Dir(path)
		if parent == path {
			return false, nil
		}
		path = parent
	}
}

func newBackupName(now time.Time) string {
	return fmt.Sprintf("%s-%08x", now.UTC().Format("20060102T150405Z"), rand.Uint32())
}

func validBackupName(name string) bool {
	return name != "" && len(name) <= maxBackupName && name[0] != '.' &&
		!strings.ContainsFunc(name, func(r rune) bool {
			return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '.' || r == '-' || r == '_')
		})
}

// create makes one backup. It appears under its name only once it is complete
// and durable.
func (b *BackupDir) create(ctx context.Context, store Store, name string) error {
	if !validBackupName(name) {
		return errBackupName
	}
	if !b.running.CompareAndSwap(false, true) {
		return errBackupRunning
	}
	defer b.running.Store(false)
	final, partial := filepath.Join(b.dir, name), filepath.Join(b.dir, partialPrefix+name)
	if _, err := b.fs.Stat(final); err == nil {
		return errBackupExists
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	// Left over if removing it failed the last time.
	if err := os.RemoveAll(partial); err != nil {
		return err
	}
	err := store.Checkpoint(ctx, partial)
	if err == nil {
		err = b.fs.Rename(partial, final)
	}
	if err == nil {
		if err = b.fs.SyncDir(b.dir); err != nil {
			// The name may not survive a power loss. Take it back in one step, so
			// that a half-removed backup is never visible.
			err = errors.Join(err, b.fs.Rename(final, partial))
		}
	}
	if err != nil {
		return errors.Join(err, os.RemoveAll(partial))
	}
	return nil
}

// backup runs until done even if the client that asked for it goes away; only
// shutdown stops it.
func (s *Server) backup(name string) error {
	b := s.cfg.Backups
	if b == nil {
		return errBackupsOff
	}
	if err := s.loaded(); err != nil {
		return err
	}
	start := time.Now()
	err := b.create(s.ctx, s.store, name)
	switch {
	case err == nil:
		b.lastSuccess.Store(time.Now().Unix())
		s.log.Info("backup complete", "name", name, "took", time.Since(start))
		return nil
	case errors.Is(err, errBackupName), errors.Is(err, errBackupRunning), errors.Is(err, errBackupExists):
		return err
	case s.ctx.Err() != nil:
		return errShuttingDown
	}
	b.failures.Add(1)
	s.log.Error("backup failed", "name", name, "error", err)
	return fmt.Errorf("%w: %w", errBackupFailed, err)
}
