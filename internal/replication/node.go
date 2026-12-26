// Package replication keeps copies of a database on other machines up to date.
//
// One node of a group is the primary. It takes the writes and sends its log to any
// number of replicas, which can be read and one of which can take over. That is for
// people to decide: no node ever promotes itself. See docs/REPLICATION.md.
package replication

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/AgnibhaRay/sider/v2/engine"
	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

const (
	incomingDir    = "incoming"
	outgoingPrefix = "outgoing-"
	replacedPrefix = "replaced-"
	keepingPrefix  = "keeping-" // to be a replaced- once it is complete
)

// Options configures Open. DB and Dir are required.
type Options struct {
	DB  *engine.DB
	Dir string // the data directory of DB
	FS  vfs.FS // that of DB; default vfs.OS()

	Primary   string // address of the node to follow; empty for a primary
	Name      string // shown on the other nodes
	Advertise string // where clients reach this node; ":port" leaves the host to the primary
	Token     string // the group shares one
	TLS       *tls.Config
	LogBytes  int64 // of the log to keep for replicas that are away; default 256 MiB
	Logger    *slog.Logger

	// For tests.
	pingEvery, patience time.Duration
	maxBackoff          time.Duration
	dial                func(ctx context.Context, addr string) (net.Conn, error)
}

// Node is one member of a group, or a database that is not in one yet.
type Node struct {
	opts Options
	db   *engine.DB
	fs   vfs.FS
	log  *slog.Logger

	ctx  context.Context // until Close
	stop context.CancelFunc

	changing sync.Mutex // held while the role changes, and to admit a replica
	saving   sync.Mutex // held while the state changes; taken after changing, before mu

	mu       sync.Mutex
	state    *state // as saved; nil if there never was one
	follower *follower
	sessions map[string]*session // of connected replicas, by node
	changed  chan struct{}       // closed when an acknowledgement arrives; nil if nobody waits
	members  int                 // changes when the list of replicas does
	active   sync.WaitGroup      // sessions
}

// Open makes DB part of a group again, or for the first time if Options.Primary is
// set. The mode of DB is the business of the node from here on.
func Open(opts Options) (*Node, error) {
	if opts.FS == nil {
		opts.FS = vfs.OS()
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.LogBytes <= 0 {
		opts.LogBytes = DefaultLogBytes
	}
	if opts.pingEvery <= 0 {
		opts.pingEvery = time.Second
	}
	if opts.patience <= 0 {
		opts.patience = 30 * time.Second
	}
	if opts.maxBackoff <= 0 {
		opts.maxBackoff = 10 * time.Second
	}
	n := &Node{opts: opts, db: opts.DB, fs: opts.FS, log: opts.Logger, sessions: make(map[string]*session)}
	if opts.dial == nil {
		n.opts.dial = n.dialPrimary
	}
	n.ctx, n.stop = context.WithCancel(context.Background())
	if err := n.start(); err != nil {
		n.stop()
		return nil, fmt.Errorf("replication: %w", err)
	}
	return n, nil
}

// DefaultLogBytes is the default of Options.LogBytes.
const DefaultLogBytes = 256 << 20

// While a replica gets a copy, and until it has caught up after that, the log it needs
// may be this many times as large as Options.LogBytes. There has to be some limit,
// because the disk of the primary is worth more than one replica.
const catchUpFactor = 4

func (n *Node) start() error {
	saved, err := loadState(n.fs, n.opts.Dir)
	if err != nil {
		return err
	}
	n.setState(saved)
	n.removeLeftovers()
	configured, st := n.opts.Primary, saved
	if st == nil {
		if configured == "" {
			return nil
		}
		st = &state{Version: stateVersion, Node: newID(), Configured: configured, Primary: configured}
	} else {
		st = st.clone()
	}
	switch {
	case st.Configured == configured && st.Primary == configured:
	case st.Configured == configured && st.Primary == "":
		n.log.Warn("replication: this node was promoted, so it stays the primary although it is configured to follow another; "+
			"remove --replica-of, or change it to follow a new primary", "replica_of", configured)
	case st.Configured == configured:
		n.log.Warn("replication: this node was told to follow another primary than the configured one, and still does", "primary", st.Primary, "replica_of", configured)
	default:
		if configured == "" && st.Primary != "" {
			n.log.Warn("replication: this node was a replica and is now a primary, because it is no longer configured as a replica", "followed", st.Primary)
			if err := n.promote(st, n.db.Stats().LastSequence); err != nil {
				return err
			}
		} else if configured != "" && st.Primary == "" {
			st.Own, st.Complete = true, time.Now().UTC()
		}
		st.Configured, st.Primary = configured, configured
	}
	n.keepLog()
	if st.Primary == "" {
		if st.Installing {
			return errIncomplete(n.opts.Dir)
		}
		// After a crash the last writes can be missing, though a replica has them. What
		// is written from now on must not be taken for the same.
		next := st.clone()
		next.History = st.History.begin(max(1, st.History.term()), n.db.Stats().LastSequence)
		err := n.save(next)
		if err != nil && saved != nil && saved.Primary == "" {
			// Better to be read than not to start at all, for example on a full disk.
			n.db.SetReadOnly(fmt.Errorf("replication: %w; start it again once that works", err))
			return nil
		}
		return err
	}
	if saved != nil && bytes.Equal(st.encode(), saved.encode()) {
		n.setState(st)
	} else if err := n.save(st); err != nil {
		return err
	}
	if _, err := n.db.SetMode(st.mode()); err != nil {
		return err
	}
	n.follow(st.Primary)
	return nil
}

func (n *Node) keepLog() {
	if err := n.db.KeepLog(n.opts.LogBytes, catchUpFactor*n.opts.LogBytes); err != nil {
		n.log.Warn("replication: could not trim the log", "error", err)
	}
}

func errIncomplete(dir string) error {
	return fmt.Errorf("this node was about to replace its data with that of the primary, so it cannot be one itself; "+
		"to use whatever is there anyway, delete %s", filepath.Join(dir, stateName))
}

// promote turns st into that of a primary, in whose data last is the last write that
// another node can have.
func (n *Node) promote(st *state, last uint64) error {
	if st.Installing {
		return errIncomplete(n.opts.Dir)
	}
	st.Primary, st.Own, st.Complete = "", false, time.Time{}
	st.History = st.History.begin(st.highestTerm()+1, last)
	st.forget(st.Node)
	return nil
}

// save makes st the state of the node, or leaves everything as it was.
func (n *Node) save(st *state) error {
	if replaced, err := st.save(n.fs, n.opts.Dir); err != nil {
		if old := n.current(); replaced && old != nil {
			old.save(n.fs, n.opts.Dir) // as well as it goes
		} else if replaced {
			n.fs.Remove(filepath.Join(n.opts.Dir, stateName))
		}
		return fmt.Errorf("save the state: %w", err)
	}
	n.setState(st)
	return nil
}

func (n *Node) setState(st *state) {
	n.mu.Lock()
	n.state = st
	n.mu.Unlock()
}

// update changes the state, creating one if necessary.
func (n *Node) update(change func(st *state) error) error {
	n.saving.Lock()
	defer n.saving.Unlock()
	st := n.current()
	if st == nil {
		st = &state{Version: stateVersion, Node: newID(), Configured: n.opts.Primary}
	}
	if err := change(st); err != nil {
		return err
	}
	return n.save(st)
}

// current returns a copy of the state, or nil.
func (n *Node) current() *state {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.state == nil {
		return nil
	}
	return n.state.clone()
}

func (n *Node) removeLeftovers() {
	entries, err := n.fs.ReadDir(n.opts.Dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if e.Name() == incomingDir || strings.HasPrefix(e.Name(), outgoingPrefix) || strings.HasPrefix(e.Name(), keepingPrefix) {
			n.removeDir(filepath.Join(n.opts.Dir, e.Name()))
		}
	}
}

// removeDir removes a directory of files.
func (n *Node) removeDir(dir string) {
	entries, err := n.fs.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		n.fs.Remove(filepath.Join(dir, e.Name()))
	}
	if err := n.fs.Remove(dir); err != nil {
		n.log.Warn("replication: could not remove a temporary directory", "path", dir, "error", err)
	}
}

// Close ends all connections. DB may not be closed before.
func (n *Node) Close() {
	n.changing.Lock()
	defer n.changing.Unlock()
	n.stop()
	n.stopFollower()
	n.endSessions()
}

// ErrClosed is returned by calls after Close.
var ErrClosed = errors.New("replication: closed")

// Promote makes a replica the primary, with all it has received. A primary stays
// one; if it has heard of a newer one, it takes precedence over that from now on.
func (n *Node) Promote() error {
	n.changing.Lock()
	defer n.changing.Unlock()
	if n.ctx.Err() != nil {
		return ErrClosed
	}
	st := n.current()
	if st == nil || st.Primary == "" && st.highestTerm() == st.History.term() {
		return nil
	}
	if err := n.db.Health(); err != nil {
		return fmt.Errorf("replication: this node cannot be the primary, because it cannot write: %w", err)
	}
	if st.Primary == "" {
		n.endSessions() // they have to learn of the new epoch before what is written in it
		// This waits for writes that a replica may have though they are not finished here.
		last, err := n.db.SetMode(engine.Primary)
		if err == nil {
			err = n.update(func(st *state) error { return n.promote(st, last) })
		}
		if err != nil {
			return fmt.Errorf("replication: %w", err)
		}
		n.log.Warn("replication: promoted again, because there was a newer primary", "term", n.current().History.term())
		return nil
	}
	followed := st.Primary
	n.stopFollower()
	st = n.current()
	// The state has to be saved before the first write.
	err := n.update(func(st *state) error { return n.promote(st, n.db.Stats().LastSequence) })
	if err == nil {
		if _, err = n.db.SetMode(engine.Primary); err != nil {
			if undo := n.update(func(now *state) error { *now = *st; return nil }); undo != nil {
				err = fmt.Errorf("%w; and this could not be undone, so it will be the primary after a restart: %w", err, undo)
			}
		}
	}
	if err != nil {
		n.follow(followed)
		return fmt.Errorf("replication: %w", err)
	}
	n.log.Warn("replication: promoted to primary", "followed", followed, "sequence", n.db.Stats().LastSequence, "term", n.current().History.term())
	return nil
}

// Follow makes the node a replica of the one at addr. If that does not have all that
// is here, what is here is replaced and a copy is kept. Until that is known, a former
// primary cannot be read.
func (n *Node) Follow(addr string) error {
	n.changing.Lock()
	defer n.changing.Unlock()
	if n.ctx.Err() != nil {
		return ErrClosed
	}
	st := n.current()
	if st == nil {
		st = new(state)
	}
	if st.Primary == addr {
		return nil
	}
	old := st.Primary
	if old == "" {
		// No more writes. Those that are not at the new primary are not to be seen.
		if _, err := n.db.SetMode(engine.LoadingReplica); err != nil {
			return fmt.Errorf("replication: %w", err)
		}
		n.endSessions()
	} else {
		n.stopFollower() // which may be busy with a new copy until now
	}
	err := n.update(func(st *state) error {
		if st.Primary = addr; old == "" {
			st.Own, st.Complete = true, time.Now().UTC()
		}
		return nil
	})
	if err != nil {
		if old == "" {
			n.db.SetMode(engine.Primary)
		} else {
			n.follow(old)
		}
		return fmt.Errorf("replication: %w", err)
	}
	n.log.Warn("replication: following a primary", "primary", addr, "was_primary", old == "")
	n.follow(addr)
	return nil
}

// What Forget returns.
var (
	ErrUnknownReplica = errors.New("replication: there is no such replica")
	ErrConnected      = errors.New("replication: that replica is connected")
)

// Forget removes a replica that is not connected from the record.
func (n *Node) Forget(node string) error {
	n.changing.Lock()
	defer n.changing.Unlock()
	return n.update(func(st *state) error {
		n.mu.Lock()
		connected := n.sessions[node] != nil
		n.members++
		n.mu.Unlock()
		if !slices.ContainsFunc(st.Replicas, func(r Replica) bool { return r.Node == node }) {
			return ErrUnknownReplica
		}
		if connected {
			return ErrConnected
		}
		st.forget(node)
		return nil
	})
}

// Status describes the node and what it knows of the others.
type Status struct {
	Role string `json:"role"` // "primary" or "replica"
	Node string `json:"node,omitempty"`
	Name string `json:"name"`
	Term uint64 `json:"term"`
	// HighestTerm is above Term if a primary has heard of a newer one, which has
	// probably replaced it.
	HighestTerm uint64          `json:"highest_term"`
	Epoch       string          `json:"epoch,omitempty"`
	Sequence    uint64          `json:"sequence"`
	Primary     *PrimaryStatus  `json:"primary,omitempty"` // of a replica
	Replicas    []ReplicaStatus `json:"replicas"`
}

// PrimaryStatus is a replica's view of its primary.
type PrimaryStatus struct {
	Addr string `json:"addr"`
	Node string `json:"node,omitempty"`
	Name string `json:"name,omitempty"`
	// State is StateConnecting, StateCopying or StateFollowing.
	State string `json:"state"`
	// Loaded is false until there is data that can be read.
	Loaded      bool      `json:"loaded"`
	LastContact time.Time `json:"last_contact,omitzero"`
	Sequence    uint64    `json:"sequence"` // of the primary, when last heard of
	// LagSeconds is how long ago the replica last had everything.
	LagSeconds float64 `json:"lag_seconds"`
	Error      string  `json:"error,omitempty"` // of the last attempt, while not following
	Copies     uint64  `json:"copies"`          // of the whole database received
}

// ReplicaStatus is a known replica.
type ReplicaStatus struct {
	Replica
	// State is StateOffline, StateCopying or StateFollowing. On a replica it is empty,
	// because only the primary knows.
	State string `json:"state,omitempty"`
	// Behind is how many operations of the primary it has not confirmed.
	Behind uint64 `json:"behind"`
}

// Status returns what is known now.
func (n *Node) Status() Status {
	last := n.db.Stats().LastSequence
	n.mu.Lock()
	defer n.mu.Unlock()
	s := Status{Role: "primary", Name: n.opts.Name, Sequence: last, Replicas: []ReplicaStatus{}}
	if n.state == nil {
		return s
	}
	s.Node, s.Term, s.HighestTerm, s.Epoch = n.state.Node, n.state.History.term(), n.state.highestTerm(), n.state.History.at(last)
	if n.state.Primary != "" {
		s.Role = "replica"
		p := PrimaryStatus{Addr: n.state.Primary, State: StateConnecting}
		if n.follower != nil {
			p = n.follower.status(last)
		}
		p.Loaded = n.state.mode() == engine.Replica
		s.Primary = &p
	}
	for _, r := range n.state.Replicas {
		known := ReplicaStatus{Replica: r}
		if s.Role == "primary" {
			known.State = StateOffline
			if session := n.sessions[r.Node]; session != nil {
				known.State = session.state()
				known.Sequence, known.LastSeen = session.acked.Load(), time.Now()
			}
		}
		known.LastSeen = known.LastSeen.Round(0).UTC()
		if known.Sequence < last {
			known.Behind = last - known.Sequence
		}
		s.Replicas = append(s.Replicas, known)
	}
	return s
}

// IsReplica reports whether the node follows another.
func (n *Node) IsReplica() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.state != nil && n.state.Primary != ""
}

// States of a replica.
const (
	StateConnecting = "connecting"
	StateOffline    = "offline"
	StateCopying    = "copying"
	StateFollowing  = "following"
)
