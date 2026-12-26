package replication

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/AgnibhaRay/sider/v2/engine"
)

const (
	// How often the record of a connected replica is saved.
	recordEvery = time.Minute
	// How long Drain waits for replicas at most.
	maxDrain = 5 * time.Second
)

// hello is what a replica says about itself.
type hello struct {
	node, name, addr string
	term             uint64
	epoch            string // that its last write was in; "-" if it does not know
	seq              uint64
}

// parseHello reads the arguments of REPLICATE.
func parseHello(args []string) (h hello, err error) {
	if len(args) < 1 || args[0] != protocolVersion {
		return h, errors.New("this version of Sider speaks version " + protocolVersion + " of the replication protocol")
	}
	if len(args) != 7 {
		return h, errors.New("wrong number of arguments for 'replicate' command")
	}
	h = hello{node: args[1], name: args[2], addr: args[3], epoch: args[5]}
	var termErr, seqErr error
	h.term, termErr = strconv.ParseUint(args[4], 10, 64)
	h.seq, seqErr = strconv.ParseUint(args[6], 10, 64)
	if termErr != nil || seqErr != nil || h.node == "" || len(h.node) > 64 || len(h.name) > 256 || len(h.addr) > 256 {
		return h, errors.New("malformed REPLICATE")
	}
	return h, nil
}

func (h hello) args() []string {
	return []string{"REPLICATE", protocolVersion, h.node, h.name, h.addr,
		strconv.FormatUint(h.term, 10), h.epoch, strconv.FormatUint(h.seq, 10)}
}

// session is a connected replica.
type session struct {
	n      *Node
	hello  hello
	nc     net.Conn
	w      *frameWriter
	ctx    context.Context
	cancel context.CancelFunc

	acked atomic.Uint64
	heard atomic.Int64 // when it last confirmed something; Unix nanoseconds
	// The replica has to confirm this sequence before it is more than a copy in the
	// making.
	base     atomic.Uint64
	lastPing time.Time
	members  int // of the node, as last sent
}

func (s *session) state() string {
	if s.acked.Load() < s.base.Load() {
		return StateCopying
	}
	return StateFollowing
}

// alive reports whether the replica has been heard of just now.
func (s *session) alive() bool {
	return s.ctx.Err() == nil && time.Since(time.Unix(0, s.heard.Load())) < 5*s.n.opts.pingEvery
}

// Serve sends the log to a replica that has sent REPLICATE with the given
// arguments, until the connection ends. first has what was read from nc after that.
func (n *Node) Serve(nc net.Conn, first io.Reader, args []string) {
	s, err := n.admit(nc, args)
	if err != nil {
		nc.SetWriteDeadline(time.Now().Add(n.opts.patience))
		fmt.Fprintf(nc, "-ERR %s\r\n", err)
		return
	}
	defer n.dismiss(s)
	stop := context.AfterFunc(s.ctx, func() { nc.Close() })
	defer stop()

	acks := make(chan error, 1)
	go func() {
		err := s.readAcks(first)
		s.cancel()
		acks <- err
	}()
	n.log.Info("replication: a replica has connected", "replica", s.hello.name, "node", s.hello.node, "addr", s.hello.addr, "sequence", s.hello.seq)
	err = s.run()
	stopped := s.ctx.Err() != nil
	s.cancel()
	if ackErr := <-acks; stopped && ackErr != nil {
		err = ackErr // it came first
	}
	n.log.Warn("replication: a replica has disconnected", "replica", s.hello.name, "node", s.hello.node, "sequence", s.acked.Load(), "error", err)
}

// admit checks whether the replica can follow this node, and registers it.
func (n *Node) admit(nc net.Conn, args []string) (*session, error) {
	h, err := parseHello(args)
	if err != nil {
		return nil, err
	}
	// A replica that listens on all interfaces does not know its address.
	if host, port, err := net.SplitHostPort(h.addr); err == nil && host == "" {
		if peer, _, err := net.SplitHostPort(nc.RemoteAddr().String()); err == nil {
			h.addr = net.JoinHostPort(peer, port)
		}
	}
	n.changing.Lock()
	defer n.changing.Unlock()
	if n.ctx.Err() != nil {
		return nil, errors.New("server is shutting down")
	}
	now := time.Now().UTC()
	err = n.update(func(st *state) error {
		if st.Primary != "" {
			return fmt.Errorf("this node is a replica itself; follow its primary, %s", st.Primary)
		}
		if st.Node == h.node {
			return errors.New("the replica has the identity of this node, probably because its data directory is a copy; " +
				"delete the file " + stateName + " there")
		}
		n.mu.Lock()
		twin := n.sessions[h.node]
		n.mu.Unlock()
		if twin != nil && twin.alive() {
			return fmt.Errorf("a replica with the same identity is connected already, from %s. If that goes on, one's data directory is a copy of the other's; "+
				"delete the file %s in one of them", twin.hello.addr, stateName)
		}
		if h.term > st.highestTerm()+maxTermStep {
			return fmt.Errorf("the term of the replica, %d, makes no sense", h.term)
		}
		if len(st.History) == 0 {
			st.History = st.History.begin(1, 0)
		}
		if term := st.History.term(); h.term > term {
			n.log.Error("replication: refused a replica that knows of a newer primary. Has this node been replaced? Then it should follow the new one. If this is the right one, promote it again",
				"replica", h.name, "its_term", h.term, "term", term)
			return &olderError{term, h.term}
		}
		st.remember(Replica{Node: h.node, Name: h.name, Addr: h.addr, FirstSeen: now, LastSeen: now, Sequence: h.seq})
		return nil
	})
	if older := new(olderError); errors.As(err, &older) {
		// So that promoting this node again makes it the newest.
		if st := n.current(); st == nil || st.highestTerm() < older.theirs {
			saveErr := n.update(func(st *state) error {
				if len(st.History) == 0 {
					st.History = st.History.begin(1, 0)
				}
				st.Term = older.theirs
				return nil
			})
			if saveErr != nil {
				return nil, saveErr
			}
		}
	}
	if err != nil {
		return nil, err
	}
	n.keepLog()
	s := &session{n: n, hello: h, nc: nc, w: newFrameWriter(nc, n.opts.patience), members: -1}
	s.base.Store(1) // not yet known
	s.heard.Store(now.UnixNano())
	s.ctx, s.cancel = context.WithCancel(n.ctx)
	n.mu.Lock()
	if old := n.sessions[h.node]; old != nil {
		old.cancel() // nothing has been heard of it for a while
	}
	n.sessions[h.node] = s
	n.members++
	n.active.Add(1)
	n.mu.Unlock()
	return s, nil
}

// olderError refuses a replica that knows of a primary with a higher term.
type olderError struct{ ours, theirs uint64 }

func (e *olderError) Error() string {
	return fmt.Sprintf("this primary is older (term %d) than one the replica knows of (term %d); "+
		"if it is the right one all the same, promote it again", e.ours, e.theirs)
}

func (n *Node) dismiss(s *session) {
	defer n.active.Done()
	s.cancel()
	s.record()
	n.mu.Lock()
	if n.sessions[s.hello.node] == s {
		delete(n.sessions, s.hello.node)
	}
	n.wakeLocked()
	n.mu.Unlock()
}

// record saves how far the replica is.
func (s *session) record() {
	err := s.n.update(func(st *state) error {
		for i := range st.Replicas {
			if r := &st.Replicas[i]; r.Node == s.hello.node {
				r.LastSeen = time.Now().UTC()
				if acked := s.acked.Load(); acked > 0 {
					r.Sequence = acked
				}
			}
		}
		return nil
	})
	if err != nil {
		s.n.log.Warn("replication: could not record the state of a replica", "error", err)
	}
}

// endSessions disconnects all replicas.
func (n *Node) endSessions() {
	n.mu.Lock()
	for _, s := range n.sessions {
		s.cancel()
	}
	n.mu.Unlock()
	n.active.Wait()
}

func (s *session) readAcks(first io.Reader) error {
	in := newFrameReader(s.nc, first, s.n.opts.patience, maxAckFrame)
	for {
		kind, payload, err := in.next()
		if err != nil {
			return err
		}
		if kind != frameAck {
			return fmt.Errorf("unexpected frame %q", kind)
		}
		seq, err := number(payload)
		if err != nil {
			return err
		}
		s.heard.Store(time.Now().UnixNano())
		if s.acked.Swap(seq) != seq {
			s.n.mu.Lock()
			s.n.wakeLocked()
			s.n.mu.Unlock()
		}
	}
}

func (n *Node) wakeLocked() {
	if n.changed != nil {
		close(n.changed)
		n.changed = nil
	}
}

func (s *session) run() error {
	n := s.n
	st := n.current()
	var log *engine.LogReader
	if st.History.covers(s.hello.epoch, s.hello.seq, n.db.Stats().LastSequence) {
		var err error
		log, err = n.db.ReadLog(s.hello.seq)
		if err != nil && !errors.Is(err, engine.ErrLogGone) {
			n.log.Error("replication: cannot read the log, so the replica gets a new copy", "error", err)
		}
	}
	reply := replyContinue
	if log == nil {
		reply = replySnapshot
	} else {
		defer log.Close()
		s.base.Store(s.hello.seq)
	}
	if _, err := s.w.w.WriteString(reply + "\r\n"); err != nil {
		return err
	}
	if err := s.w.sendJSON(frameHistory, st.History); err != nil {
		return err
	}
	if log == nil {
		var err error
		if log, err = s.sendSnapshot(); err != nil {
			return err
		}
		defer log.Close()
	}
	return s.sendLog(log)
}

var passed = func() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}()

func (s *session) sendLog(log *engine.LogReader) error {
	caughtUp := false
	recorded := time.Now()
	for {
		records, err := log.Next(passed) // what is there already
		if errors.Is(err, context.Canceled) {
			if !caughtUp {
				// Until now nothing it needs could go. From here on it must keep up, or
				// start again.
				caughtUp = true
				log.Release()
			}
			wait, cancel := context.WithDeadline(s.ctx, s.lastPing.Add(s.n.opts.pingEvery))
			records, err = log.Next(wait)
			cancel()
			if s.ctx.Err() != nil {
				return s.ctx.Err()
			}
		}
		switch {
		case errors.Is(err, context.DeadlineExceeded):
		case err != nil:
			err = tooSlow(err)
			s.w.send(frameError, []byte("the primary cannot send its log: "+err.Error()))
			return err
		default:
			if err := s.w.send(frameLog, records); err != nil {
				return err
			}
		}
		if time.Since(s.lastPing) >= s.n.opts.pingEvery {
			if err := s.ping(); err != nil {
				return err
			}
			if time.Since(recorded) > recordEvery {
				recorded = time.Now()
				s.record()
			}
		}
	}
}

// ping tells the replica that the connection is alive, and what there is to know.
func (s *session) ping() error {
	n := s.n
	s.lastPing = time.Now()
	n.mu.Lock()
	version := n.members
	n.mu.Unlock()
	if version != s.members {
		s.members = version
		st := n.current()
		m := members{Primary: Replica{Node: st.Node, Name: n.opts.Name, Addr: n.opts.Advertise}, Replicas: st.Replicas}
		if err := s.w.sendJSON(frameMembers, m); err != nil {
			return err
		}
	}
	return s.w.sendNumber(framePing, n.db.Stats().LastSequence)
}

// sendSnapshot sends a copy of everything and returns the log from there.
func (s *session) sendSnapshot() (*engine.LogReader, error) {
	n := s.n
	n.log.Info("replication: sending a copy of everything", "replica", s.hello.name, "node", s.hello.node)
	dir := filepath.Join(n.opts.Dir, outgoingPrefix+newID())
	type result struct {
		log *engine.LogReader
		err error
	}
	made := make(chan result, 1)
	go func() {
		log, err := n.db.Snapshot(s.ctx, dir)
		made <- result{log, err}
	}()
	defer n.removeDir(dir)
	tick := time.NewTicker(n.opts.pingEvery)
	defer tick.Stop()
	var pingErr error
	var got result
	for waiting := true; waiting; {
		select {
		case got = <-made:
			waiting = false
		case <-tick.C:
			if pingErr == nil {
				if pingErr = s.ping(); pingErr != nil {
					s.cancel()
				}
			}
		}
	}
	if got.err != nil {
		if s.ctx.Err() == nil {
			n.log.Error("replication: cannot make a copy for a replica", "replica", s.hello.name, "error", got.err)
		}
		s.w.send(frameError, []byte("the primary cannot make a copy: "+got.err.Error()))
		return nil, got.err
	}
	err := pingErr
	if err == nil {
		err = s.sendFiles(dir, got.log)
	}
	if err != nil {
		got.log.Close()
		return nil, err
	}
	return got.log, nil
}

// sendFiles sends the checkpoint in dir, which ends where log begins.
func (s *session) sendFiles(dir string, log *engine.LogReader) error {
	n, seq := s.n, log.Sequence()
	s.base.Store(max(1, seq))
	start, total := time.Now(), int64(0)
	var sendErr error // the connection is of no use after this
	err := n.db.ReadCheckpoint(dir, func(name string, size int64) error {
		total += size
		sendErr = s.w.sendJSON(frameFile, fileHeader{name, size})
		return sendErr
	}, func(piece []byte) error {
		if err := log.Check(); err != nil { // the rest would be for nothing
			return tooSlow(err)
		}
		sendErr = s.w.send(frameData, piece)
		return sendErr
	})
	if err != nil {
		if sendErr == nil {
			n.log.Error("replication: cannot make a copy for a replica", "replica", s.hello.name, "error", err)
			s.w.send(frameError, []byte("the primary cannot make a copy: "+err.Error()))
		}
		return err
	}
	if err := s.w.sendNumber(frameEnd, seq); err != nil {
		return err
	}
	n.log.Info("replication: sent a copy of everything", "replica", s.hello.name, "node", s.hello.node, "bytes", total, "sequence", seq, "took", time.Since(start))
	return nil
}

func tooSlow(err error) error {
	if errors.Is(err, engine.ErrLogGone) {
		return fmt.Errorf("this replica cannot keep up, or --replica-log-bytes of the primary is too small: %w", err)
	}
	return err
}

// Wait returns once want replicas have everything up to seq, or ctx is done, with
// how many do.
func (n *Node) Wait(ctx context.Context, seq uint64, want int) int {
	for {
		n.mu.Lock()
		have := 0
		for _, s := range n.sessions {
			if s.state() == StateFollowing && s.acked.Load() >= seq {
				have++
			}
		}
		if n.changed == nil {
			n.changed = make(chan struct{})
		}
		changed := n.changed
		n.mu.Unlock()
		if have >= want || ctx.Err() != nil {
			return have
		}
		select {
		case <-changed:
		case <-ctx.Done():
		}
	}
}

// Drain waits for the connected replicas to receive everything, but no longer than
// maxDrain, and disconnects them. A planned switch to one of them then loses nothing.
func (n *Node) Drain() {
	ctx, cancel := context.WithTimeout(context.Background(), maxDrain)
	defer cancel()
	if err := n.db.Sync(); err != nil { // nothing is sent before
		n.log.Warn("replication: could not sync the log before stopping", "error", err)
	}
	last := n.db.Stats().LastSequence
	n.mu.Lock()
	following := 0
	for _, s := range n.sessions {
		if s.state() == StateFollowing {
			following++
		}
	}
	n.mu.Unlock()
	n.Wait(ctx, last, following)
	complete, incomplete := []string{}, []string{}
	if st := n.Status(); st.Primary == nil {
		for _, r := range st.Replicas {
			if r.Behind == 0 && r.State != StateCopying {
				complete = append(complete, r.Name)
			} else {
				incomplete = append(incomplete, r.Name)
			}
		}
	}
	if len(incomplete) > 0 {
		n.log.Warn("replication: stopping before all replicas have everything", "complete", complete, "incomplete", incomplete)
	} else if len(complete) > 0 {
		n.log.Info("replication: all replicas have everything", "complete", complete)
	}
	n.changing.Lock()
	defer n.changing.Unlock()
	n.endSessions()
}
