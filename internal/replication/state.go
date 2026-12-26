package replication

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/AgnibhaRay/sider/v2/engine"
	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

const (
	stateName    = "REPLICATION"
	stateTemp    = "REPLICATION.tmp"
	stateVersion = 1

	// Replicas beyond this many are forgotten, those not seen for longest first.
	maxKnownReplicas = 128
	// A replica that is further back than this many epochs gets a new copy.
	maxHistory = 256
)

// state is what a node remembers, in the file REPLICATION in the data directory. A
// database that has never been part of a group has none.
type state struct {
	Version int    `json:"version"`
	Node    string `json:"node"` // random, for good
	// Configured is Options.Primary as of the last start. If it is still the same,
	// Primary counts, which a command may have changed since.
	Configured string `json:"configured_primary,omitempty"`
	Primary    string `json:"primary,omitempty"` // address of the node to follow; empty for a primary
	// Installing is set while the data is being replaced. It could be anything then.
	Installing bool `json:"installing,omitempty"`
	// Own is set when a primary becomes a replica, until it turns out whether the new
	// primary has everything that was written here.
	Own bool `json:"own_writes,omitempty"`
	// Complete is when a replica last had everything, give or take a minute.
	Complete time.Time `json:"complete,omitzero"`
	// Term is the highest that a primary of this node had, even if nothing was ever
	// received from it.
	Term     uint64    `json:"term,omitempty"`
	History  history   `json:"history"`
	Replicas []Replica `json:"replicas,omitempty"`
}

// Replica is what is known about a replica, connected or not.
type Replica struct {
	Node      string    `json:"node"`
	Name      string    `json:"name"`
	Addr      string    `json:"addr"` // for clients
	FirstSeen time.Time `json:"first_seen"`
	LastSeen  time.Time `json:"last_seen"`
	Sequence  uint64    `json:"sequence"` // it had everything up to here
}

// history tells which primary, in which run, wrote which part of the data: each
// epoch lasts from the sequence after its Start to the Start of the next one. Two
// databases with the same write in the same epoch are equal up to it.
type history []epoch

type epoch struct {
	Term  uint64 `json:"term"` // higher after each promotion
	ID    string `json:"id"`   // random
	Start uint64 `json:"start"`
}

func (h history) term() uint64 {
	if len(h) == 0 {
		return 0
	}
	return h[len(h)-1].Term
}

// at returns the id of the epoch that seq was written in, or "" if there is none.
func (h history) at(seq uint64) string {
	for i := len(h) - 1; i >= 0; i-- {
		if h[i].Start < seq {
			return h[i].ID
		}
	}
	return ""
}

// covers reports whether a database with this history, whose last write is last, has
// everything that one has whose last write is seq in the epoch id.
func (h history) covers(id string, seq, last uint64) bool {
	if seq == 0 {
		return true
	}
	for i, e := range h {
		if e.ID == id {
			if i+1 < len(h) {
				last = h[i+1].Start
			}
			return seq > e.Start && seq <= last
		}
	}
	return false
}

// begin adds an epoch for the writes after last.
func (h history) begin(term, last uint64) history {
	kept := slices.Clone(h)
	for len(kept) > 0 && kept[len(kept)-1].Start >= last {
		kept = kept[:len(kept)-1] // nothing of it is left
	}
	if len(kept) == 0 {
		last = 0 // whatever there is belongs to this one
	}
	kept = append(kept, epoch{Term: term, ID: newID(), Start: last})
	return kept[max(0, len(kept)-maxHistory):]
}

// maxTermStep is how far the term of another node may be ahead. More would take that
// many promotions, so it is a mistake or malice, and could leave no higher ones.
const maxTermStep = 1 << 20

func (h history) valid() bool {
	for i, e := range h {
		if e.ID == "" || i > 0 && (e.Start <= h[i-1].Start || e.Term < h[i-1].Term) {
			return false
		}
	}
	return true
}

// mode is that of a replica. What it has is only shown if a primary had it.
func (s *state) mode() engine.Mode {
	if len(s.History) == 0 || s.Own {
		return engine.LoadingReplica
	}
	return engine.Replica
}

// highestTerm is the highest that this node knows of.
func (s *state) highestTerm() uint64 { return max(s.Term, s.History.term()) }

func newID() string {
	b := make([]byte, 8)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func (s *state) clone() *state {
	c := *s
	c.History, c.Replicas = slices.Clone(s.History), slices.Clone(s.Replicas)
	return &c
}

// remember adds or updates a replica.
func (s *state) remember(r Replica) {
	i := slices.IndexFunc(s.Replicas, func(old Replica) bool { return old.Node == r.Node })
	if i >= 0 {
		r.FirstSeen = s.Replicas[i].FirstSeen
		s.Replicas[i] = r
		return
	}
	if len(s.Replicas) >= maxKnownReplicas {
		oldest := 0
		for i, r := range s.Replicas {
			if r.LastSeen.Before(s.Replicas[oldest].LastSeen) {
				oldest = i
			}
		}
		s.Replicas = slices.Delete(s.Replicas, oldest, oldest+1)
	}
	s.Replicas = append(s.Replicas, r)
}

func (s *state) forget(node string) {
	s.Replicas = slices.DeleteFunc(s.Replicas, func(r Replica) bool { return r.Node == node })
}

const checksumPrefix = "\ncrc32c "

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func (s *state) encode() []byte {
	b, _ := json.MarshalIndent(s, "", "  ") // cannot fail for these types
	return fmt.Appendf(b, "%s%08x\n", checksumPrefix, crc32.Checksum(b, castagnoli))
}

func decodeState(b []byte) (*state, error) {
	i := bytes.LastIndex(b, []byte(checksumPrefix))
	if i < 0 || string(b[i:]) != fmt.Sprintf("%s%08x\n", checksumPrefix, crc32.Checksum(b[:i], castagnoli)) {
		return nil, errors.New("bad checksum")
	}
	s := new(state)
	if err := json.Unmarshal(b[:i], s); err != nil {
		return nil, err
	}
	if s.Version != stateVersion {
		return nil, fmt.Errorf("version %d is not supported", s.Version)
	}
	if s.Node == "" || !s.History.valid() {
		return nil, errors.New("it makes no sense")
	}
	return s, nil
}

// InUse reports whether the database in dir has been part of a group.
func InUse(fsys vfs.FS, dir string) bool {
	_, err := fsys.Stat(filepath.Join(dir, stateName))
	return err == nil
}

// loadState returns nil if there is no state.
func loadState(fsys vfs.FS, dir string) (*state, error) {
	name := filepath.Join(dir, stateName)
	f, err := fsys.OpenFile(name, os.O_RDONLY, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(f)
	if err != nil {
		return nil, err
	}
	s, err := decodeState(b)
	if err != nil {
		return nil, fmt.Errorf("%s is damaged: %w", name, err)
	}
	return s, nil
}

// save replaces the file atomically. If it fails, replaced says whether the file may be
// the new one all the same.
func (s *state) save(fsys vfs.FS, dir string) (replaced bool, err error) {
	temp := filepath.Join(dir, stateTemp)
	f, err := fsys.OpenFile(temp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return false, err
	}
	_, err = f.Write(s.encode())
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		fsys.Remove(temp)
		return false, err
	}
	if err := fsys.Rename(temp, filepath.Join(dir, stateName)); err != nil {
		fsys.Remove(temp)
		return true, err
	}
	return true, fsys.SyncDir(dir)
}
