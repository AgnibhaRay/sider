package engine

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"

	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

const (
	manifestName  = "MANIFEST"
	manifestTemp  = "MANIFEST.tmp"
	manifestMagic = "SIDRMAN1"
)

// manifest is the root of the database: what it does not name does not exist.
//
// Encoding: magic | database id(u64) | next file(u64) | last sequence(u64) |
// WAL segment(u64) | table count(u32) | per table, oldest first: number, size,
// entries (u64 each) | crc(u32) over all of it.
type manifest struct {
	// id is random and also in the header of every WAL segment, so that the log of
	// another database is never taken for ours. 0 means not chosen yet, which is
	// how Checkpoint leaves it: each copy that is opened becomes its own database.
	id       uint64
	nextFile uint64
	lastSeq  uint64 // every sequence up to this one is in the tables
	// walSegment is the oldest segment needed. 0 means the database has never
	// had a WAL, which is how Checkpoint leaves it.
	walSegment uint64
	tables     []tableMeta
}

type tableMeta struct {
	num, size, entries uint64
}

func (m *manifest) encode() []byte {
	b := []byte(manifestMagic)
	b = le.AppendUint64(b, m.id)
	b = le.AppendUint64(b, m.nextFile)
	b = le.AppendUint64(b, m.lastSeq)
	b = le.AppendUint64(b, m.walSegment)
	b = le.AppendUint32(b, uint32(len(m.tables)))
	for _, t := range m.tables {
		b = le.AppendUint64(b, t.num)
		b = le.AppendUint64(b, t.size)
		b = le.AppendUint64(b, t.entries)
	}
	return appendCRC(b, 0)
}

func decodeManifest(raw []byte) (*manifest, error) {
	const fixed = len(manifestMagic) + 4*8 + 4
	b, ok := checkCRC(raw)
	if !ok || len(b) < fixed || string(b[:len(manifestMagic)]) != manifestMagic {
		return nil, errors.New("bad checksum or header")
	}
	b = b[len(manifestMagic):]
	m := &manifest{id: le.Uint64(b), nextFile: le.Uint64(b[8:]), lastSeq: le.Uint64(b[16:]), walSegment: le.Uint64(b[24:])}
	count := le.Uint32(b[32:])
	b = b[36:]
	if uint64(len(b)) != uint64(count)*24 {
		return nil, fmt.Errorf("%d tables do not fit %d bytes", count, len(b))
	}
	seen := make(map[uint64]bool, count)
	for ; len(b) > 0; b = b[24:] {
		t := tableMeta{le.Uint64(b), le.Uint64(b[8:]), le.Uint64(b[16:])}
		if t.num == 0 || t.num >= m.nextFile || seen[t.num] || t.size > math.MaxInt64 {
			return nil, fmt.Errorf("invalid table number %d", t.num)
		}
		seen[t.num] = true
		m.tables = append(m.tables, t)
	}
	return m, nil
}

func readFileFS(fsys vfs.FS, name string) ([]byte, error) {
	f, err := fsys.OpenFile(name, os.O_RDONLY, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(f)
}

// readManifest returns an error matching fs.ErrNotExist if there is none.
func readManifest(fsys vfs.FS, dir string) (*manifest, error) {
	name := filepath.Join(dir, manifestName)
	raw, err := readFileFS(fsys, name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	if err != nil {
		return nil, fmt.Errorf("sider: read manifest: %w", err)
	}
	m, err := decodeManifest(raw)
	if err != nil {
		return nil, corruptf("%s: %v", name, err)
	}
	return m, nil
}

// writeManifest atomically replaces the manifest. On error, maybeReplaced
// reports whether the new one could nevertheless be the one found after a
// crash; if so nothing it refers to may be deleted.
func writeManifest(fsys vfs.FS, dir string, m *manifest) (maybeReplaced bool, err error) {
	temp := filepath.Join(dir, manifestTemp)
	f, err := fsys.OpenFile(temp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return false, fmt.Errorf("write manifest: %w", err)
	}
	encoded := m.encode()
	_, err = f.Write(encoded)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		fsys.Remove(temp)
		return false, fmt.Errorf("write manifest: %w", err)
	}
	name := filepath.Join(dir, manifestName)
	if err := fsys.Rename(temp, name); err != nil {
		// Almost always this means nothing happened, but it may not on a network
		// filesystem.
		current, readErr := readFileFS(fsys, name)
		replaced := readErr == nil && bytes.Equal(current, encoded) ||
			readErr != nil && !errors.Is(readErr, fs.ErrNotExist)
		return replaced, fmt.Errorf("write manifest: %w", err)
	}
	if err := fsys.SyncDir(dir); err != nil {
		return true, fmt.Errorf("write manifest: %w", err)
	}
	return true, nil
}
