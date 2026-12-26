package replication

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AgnibhaRay/sider/v2/engine"
	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

const (
	dialTimeout = 10 * time.Second
	minBackoff  = 100 * time.Millisecond
	// A copy is a lot of work for both sides. If it fails again and again, the wait
	// gets longer than Options.maxBackoff, up to this many times.
	copyBackoff = 6
	// A copy is synced in pieces of this size, so that no sync takes so long that
	// the primary gives up.
	syncEvery = 64 << 20
)

// follower keeps the database up to date with the primary at addr.
type follower struct {
	n      *Node
	addr   string
	cancel context.CancelFunc
	done   chan struct{}

	confirmed atomic.Uint64 // what the primary may count on
	kick      chan struct{} // confirmed has changed

	// Of the goroutine that runs.
	since    time.Time // following
	copied   bool      // on this connection
	recorded time.Time // the last complete that was saved

	mu sync.Mutex
	st PrimaryStatus
	// The primary was at the sequence mark at the time marked. Once that is here too,
	// nothing was missing at that time, which is what complete says.
	mark             uint64
	marked, complete time.Time
}

// follow starts a follower. n.changing must be held, except at the start.
func (n *Node) follow(addr string) {
	ctx, cancel := context.WithCancel(n.ctx)
	f := &follower{
		n: n, addr: addr, cancel: cancel, done: make(chan struct{}), kick: make(chan struct{}, 1),
		st: PrimaryStatus{Addr: addr, State: StateConnecting}, complete: n.current().Complete,
	}
	if f.complete.IsZero() {
		f.complete = time.Now()
	}
	f.recorded = f.complete
	n.mu.Lock()
	n.follower = f
	n.mu.Unlock()
	go f.run(ctx)
}

func (n *Node) stopFollower() {
	n.mu.Lock()
	f := n.follower
	n.follower = nil
	n.mu.Unlock()
	if f != nil {
		f.cancel()
		<-f.done
	}
}

func (f *follower) status(applied uint64) PrimaryStatus {
	f.mu.Lock()
	defer f.mu.Unlock()
	st := f.st
	if st.State == StateFollowing && applied >= st.Sequence && time.Since(st.LastContact) < 5*f.n.opts.pingEvery {
		return st
	}
	st.LagSeconds = max(0, time.Since(f.complete).Seconds())
	return st
}

func (f *follower) set(change func(st *PrimaryStatus)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change(&f.st)
}

// heard notes a sign of life from the primary.
func (f *follower) heard(last uint64) {
	f.mu.Lock()
	f.st.LastContact, f.st.Sequence = time.Now(), last
	if f.marked.IsZero() {
		f.mark, f.marked = last, f.st.LastContact
	}
	f.mu.Unlock()
	f.compare()
}

func (f *follower) compare() {
	confirmed := f.confirmed.Load()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.st.State == StateFollowing && !f.marked.IsZero() && confirmed >= f.mark {
		f.complete, f.marked = f.marked, time.Time{}
	}
}

// record saves when the database was last complete, so that a restart does not make it
// look newer than it is.
func (f *follower) record() {
	f.mu.Lock()
	complete := f.complete
	f.mu.Unlock()
	if !complete.After(f.recorded) {
		return
	}
	f.recorded = complete
	err := f.n.update(func(st *state) error {
		st.Complete = complete.UTC()
		return nil
	})
	if err != nil {
		f.n.log.Warn("replication: could not record the state of this replica", "error", err)
	}
}

func (f *follower) run(ctx context.Context) {
	defer close(f.done)
	defer f.cancel()
	backoff, reported := minBackoff, ""
	for {
		err := f.connect(ctx)
		f.record()
		if ctx.Err() != nil {
			return
		}
		was := ""
		f.set(func(st *PrimaryStatus) {
			was = st.State
			st.State, st.Error = StateConnecting, err.Error()
		})
		// If it ends as soon as it has begun, it is not worth much that it began.
		if was == StateFollowing && time.Since(f.since) > 10*backoff {
			backoff, reported = minBackoff, ""
		}
		longest := f.n.opts.maxBackoff
		if was == StateCopying || f.copied {
			longest *= copyBackoff
		}
		backoff = min(backoff, longest)
		if text := err.Error(); text != reported { // not again for every attempt
			f.n.log.Warn("replication: not connected to the primary; will keep trying", "primary", f.addr, "error", err)
			reported = text
		}
		select {
		case <-time.After(backoff/2 + rand.N(backoff)):
		case <-ctx.Done():
			return
		}
		backoff *= 2
	}
}

func (n *Node) dialPrimary(ctx context.Context, addr string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	if n.opts.TLS == nil {
		return new(net.Dialer).DialContext(ctx, "tcp", addr)
	}
	return (&tls.Dialer{Config: n.opts.TLS}).DialContext(ctx, "tcp", addr)
}

// connect follows the primary until something goes wrong.
func (f *follower) connect(ctx context.Context) error {
	n := f.n
	f.copied = false
	if err := n.db.Health(); err != nil {
		return fmt.Errorf("cannot write what the primary would send: %w", err)
	}
	nc, err := n.opts.dial(ctx, f.addr)
	if err != nil {
		return err
	}
	defer nc.Close()
	stop := context.AfterFunc(ctx, func() { nc.Close() })
	defer stop()

	st := n.current()
	h := hello{node: st.Node, name: n.opts.Name, addr: n.opts.Advertise, term: st.highestTerm(), seq: n.db.Stats().LastSequence}
	if h.epoch = st.History.at(h.seq); h.epoch == "" {
		h.epoch = "-"
	}
	in := bufio.NewReaderSize(&patientReader{nc, n.opts.patience}, 64<<10)
	reply, err := f.greet(nc, in, h)
	if err != nil {
		return err
	}

	frames := &frameReader{r: in, max: maxFrame}
	kind, payload, err := frames.next()
	if err != nil {
		return err
	}
	var theirs history
	if kind != frameHistory || json.Unmarshal(payload, &theirs) != nil || len(theirs) == 0 || !theirs.valid() {
		return errors.New("the primary did not send its history")
	}
	if theirs.term() > st.highestTerm()+maxTermStep {
		return fmt.Errorf("the term of the primary, %d, makes no sense", theirs.term())
	}
	if theirs.term() > st.highestTerm() {
		err := n.update(func(st *state) error {
			st.Term = theirs.term()
			return nil
		})
		if err != nil {
			return err
		}
	}

	// From here on the primary hears from us all the time.
	f.confirmed.Store(0)
	f.mu.Lock()
	f.marked = time.Time{}
	f.mu.Unlock()
	acks, done := context.WithCancel(ctx)
	acking := make(chan struct{})
	go func() {
		defer close(acking)
		f.sendAcks(acks, nc)
	}()
	defer func() {
		done()
		nc.Close()
		<-acking
	}()

	if reply == replyContinue {
		if !slices.Equal(st.History, theirs) || st.Installing || st.Own {
			err := n.update(func(st *state) error {
				st.Installing, st.Own, st.History = false, false, theirs
				return nil
			})
			if err != nil {
				return err
			}
		}
		if _, err := n.db.SetMode(engine.Replica); err != nil {
			return err
		}
	} else {
		f.set(func(st *PrimaryStatus) { st.State = StateCopying })
		if err := f.receive(ctx, frames, theirs); err != nil {
			return fmt.Errorf("receive a copy: %w", err)
		}
	}
	f.confirm()
	f.since = time.Now()
	f.set(func(st *PrimaryStatus) { st.State, st.Error = StateFollowing, "" })
	n.log.Info("replication: following", "primary", f.addr, "sequence", n.db.Stats().LastSequence, "copied", reply == replySnapshot)

	for {
		kind, payload, err := frames.next()
		if err != nil {
			return err
		}
		if kind != frameLog {
			if err := f.handle(kind, payload); err != nil {
				return err
			}
			continue
		}
		if err := n.db.Apply(payload); err != nil {
			return err
		}
		f.confirm()
	}
}

// greet logs in and returns the answer to REPLICATE.
func (f *follower) greet(nc net.Conn, in *bufio.Reader, h hello) (string, error) {
	var out []byte
	answers := 1
	if token := f.n.opts.Token; token != "" {
		out = appendCommand(out, "AUTH", token)
		answers = 2
	}
	out = appendCommand(out, h.args()...)
	nc.SetWriteDeadline(time.Now().Add(dialTimeout))
	if _, err := nc.Write(out); err != nil {
		return "", err
	}
	nc.SetWriteDeadline(time.Time{})
	for {
		line, err := in.ReadSlice('\n')
		if err != nil {
			return "", fmt.Errorf("the primary did not answer: %w", err)
		}
		reply := strings.TrimRight(string(line), "\r\n")
		if strings.HasPrefix(reply, "-") {
			return "", fmt.Errorf("the primary refused: %s", reply[1:])
		}
		if answers--; answers == 0 {
			if reply != replyContinue && reply != replySnapshot {
				return "", fmt.Errorf("unexpected answer %q", reply)
			}
			return reply, nil
		}
	}
}

func appendCommand(b []byte, args ...string) []byte {
	b = fmt.Appendf(b, "*%d\r\n", len(args))
	for _, arg := range args {
		b = fmt.Appendf(b, "$%d\r\n%s\r\n", len(arg), arg)
	}
	return b
}

// confirm lets the primary know that everything here is as durable as it gets.
func (f *follower) confirm() {
	f.confirmed.Store(f.n.db.Stats().LastSequence)
	f.compare()
	select {
	case f.kick <- struct{}{}:
	default:
	}
}

func (f *follower) sendAcks(ctx context.Context, nc net.Conn) {
	w := newFrameWriter(nc, f.n.opts.patience)
	tick := time.NewTicker(f.n.opts.pingEvery)
	defer tick.Stop()
	for {
		if err := w.sendNumber(frameAck, f.confirmed.Load()); err != nil {
			nc.Close()
			return
		}
		select {
		case <-f.kick:
		case <-tick.C:
		case <-ctx.Done():
			return
		}
	}
}

// handle deals with the frames that can come at any time.
func (f *follower) handle(kind byte, payload []byte) error {
	switch kind {
	case framePing:
		last, err := number(payload)
		if err != nil {
			return err
		}
		f.heard(last)
		if time.Since(f.recorded) > recordEvery {
			f.record()
		}
	case frameMembers:
		var m members
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		f.set(func(st *PrimaryStatus) { st.Node, st.Name = m.Primary.Node, m.Primary.Name })
		return f.n.adoptMembers(m.Replicas)
	case frameError:
		return errors.New(string(payload))
	default:
		return fmt.Errorf("unexpected frame %q", kind)
	}
	return nil
}

// adoptMembers remembers the other replicas, for the case that this one takes over.
func (n *Node) adoptMembers(replicas []Replica) error {
	return n.update(func(st *state) error {
		st.Replicas = replicas[:min(len(replicas), maxKnownReplicas)]
		return nil
	})
}

// receive replaces the database by the copy that the primary sends.
func (f *follower) receive(ctx context.Context, frames *frameReader, theirs history) error {
	n := f.n
	n.log.Info("replication: receiving a copy of everything", "primary", f.addr)
	dir := filepath.Join(n.opts.Dir, incomingDir)
	n.removeDir(dir)
	if err := n.fs.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	defer n.removeDir(dir)

	var file vfs.File
	defer func() {
		if file != nil {
			file.Close()
		}
	}()
	var left, unsynced int64
	for {
		kind, payload, err := frames.next()
		if err != nil {
			return err
		}
		switch kind {
		case frameFile:
			var h fileHeader
			if err := json.Unmarshal(payload, &h); err != nil {
				return err
			}
			// Nothing but the files of a checkpoint may be written, and nowhere else.
			if h.Name != filepath.Base(h.Name) || h.Name != "MANIFEST" && filepath.Ext(h.Name) != ".sst" || h.Size <= 0 || file != nil {
				return fmt.Errorf("unexpected file %q", h.Name)
			}
			file, err = n.fs.OpenFile(filepath.Join(dir, h.Name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
			if err != nil {
				return err
			}
			left, unsynced = h.Size, 0
		case frameData:
			if file == nil || int64(len(payload)) > left {
				return errors.New("more data than announced")
			}
			if _, err := file.Write(payload); err != nil {
				return err
			}
			left -= int64(len(payload))
			if unsynced += int64(len(payload)); unsynced >= syncEvery || left == 0 {
				unsynced = 0
				if err := file.Sync(); err != nil {
					return err
				}
			}
			if left == 0 {
				err := file.Close()
				if file = nil; err != nil {
					return err
				}
			}
		case frameEnd:
			if file != nil {
				return errors.New("a file is incomplete")
			}
			seq, err := number(payload)
			if err != nil {
				return err
			}
			if err := n.fs.SyncDir(dir); err != nil {
				return err
			}
			return f.install(ctx, dir, seq, theirs)
		default:
			if err := f.handle(kind, payload); err != nil {
				return err
			}
		}
	}
}

// install puts the copy in dir, which ends at seq, in place of the database.
func (f *follower) install(ctx context.Context, dir string, seq uint64, theirs history) error {
	n := f.n
	st, last := n.current(), n.db.Stats().LastSequence
	if !st.Installing && !theirs.covers(st.History.at(last), last, seq) {
		// It is not that this replica is behind. It has something the primary does not.
		name := time.Now().UTC().Format("20060102-150405.000")
		keeping, kept := filepath.Join(n.opts.Dir, keepingPrefix+name), filepath.Join(n.opts.Dir, replacedPrefix+name)
		err := n.db.Checkpoint(ctx, keeping)
		if err == nil {
			if err = n.fs.Rename(keeping, kept); err == nil {
				err = n.fs.SyncDir(n.opts.Dir)
			}
		}
		if err != nil {
			n.removeDir(keeping)
			return fmt.Errorf("keep a copy of what is to be replaced: %w", err)
		}
		n.log.Warn("replication: this database has writes that its primary does not have. It is replaced; a copy of it is kept, which you can delete or start a server on",
			"copy", kept, "sequence", last, "primary", f.addr)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// If anything goes wrong between here and the end, only a new copy will help. So
	// this is not to be interrupted, above all not by a promotion. It does not take
	// long.
	ctx = context.WithoutCancel(ctx)
	err := n.update(func(st *state) error {
		st.Installing, st.History = true, nil
		return nil
	})
	if err != nil {
		return err
	}
	if err := n.db.Install(ctx, dir); err != nil {
		return err
	}
	err = n.update(func(st *state) error {
		st.Installing, st.Own, st.History = false, false, theirs
		return nil
	})
	if err != nil {
		return err
	}
	f.copied = true
	f.set(func(st *PrimaryStatus) { st.Copies++ })
	return nil
}
