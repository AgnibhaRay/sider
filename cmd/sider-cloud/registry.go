package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"time"
)

// record is the persisted part of a database. Its JSON names are those of the
// registry written by earlier releases, whose extra fields are ignored.
type record struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Owner     string    `json:"owner,omitempty"`
	Region    string    `json:"region"`
	TCPPort   int       `json:"tcp_port"`
	HTTPPort  int       `json:"http_port"`
	Token     string    `json:"token"`
	DataDir   string    `json:"data_dir"`
	WALPath   string    `json:"wal_path"`
	CreatedAt time.Time `json:"created_at"`
	// Deleting is stored before anything is removed, so that a deletion
	// interrupted by a crash is finished instead of restarting the database on
	// partly deleted files.
	Deleting bool `json:"deleting,omitempty"`
}

// dir is the directory holding everything that belongs to the database.
func (r record) dir() string { return filepath.Dir(r.DataDir) }

var idPattern = regexp.MustCompile(`^sdr-db-[0-9a-f]+$`)

func (r record) validate(key string) error {
	switch {
	case r.ID != key:
		return fmt.Errorf("id %q does not match its key", r.ID)
	case !idPattern.MatchString(r.ID):
		return errors.New("invalid id")
	case r.Token == "":
		return errors.New("no token; the database would be open to anyone")
	case r.TCPPort < 1 || r.TCPPort > 65535 || r.HTTPPort < 1 || r.HTTPPort > 65535:
		return errors.New("invalid port")
	// Deleting the database removes dir(), so it must be a directory of its own.
	case filepath.Base(r.dir()) != r.ID || filepath.Dir(r.WALPath) != r.dir():
		return errors.New("data_dir and wal_path are not inside a directory named after the id")
	}
	return nil
}

// loadRegistry returns an empty registry only when the file does not exist.
// Anything unreadable is an error: starting empty would orphan every database
// and the next save would erase the only list of them.
func loadRegistry(path string) (map[string]record, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return map[string]record{}, nil
	}
	if err != nil {
		return nil, err
	}
	var records map[string]record
	if err := json.Unmarshal(data, &records); err != nil {
		return nil, fmt.Errorf("registry %s is corrupt: %w", path, err)
	}
	if records == nil {
		return nil, fmt.Errorf("registry %s is corrupt: no object", path)
	}
	ports := make(map[int]string)
	for key, rec := range records {
		if err := rec.validate(key); err != nil {
			return nil, fmt.Errorf("registry %s is corrupt: database %q: %w", path, key, err)
		}
		for _, port := range []int{rec.TCPPort, rec.HTTPPort} {
			if other, taken := ports[port]; taken {
				return nil, fmt.Errorf("registry %s is corrupt: port %d is assigned to %s and %s", path, port, other, key)
			}
			ports[port] = key
		}
	}
	// Earlier releases wrote the tokens world-readable.
	if err := os.Chmod(path, 0o600); err != nil {
		return nil, err
	}
	return records, nil
}

func saveRegistry(path string, records map[string]record) error {
	data, err := json.MarshalIndent(records, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(path, append(data, '\n'))
}

// writeFileAtomic replaces path with a 0600 file that survives power loss.
func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*") // created 0600
	if err != nil {
		return err
	}
	defer os.Remove(f.Name()) // fails harmlessly after the rename
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(f.Name(), path); err != nil {
		return err
	}
	if runtime.GOOS == "windows" {
		return nil // directories cannot be synced there
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
