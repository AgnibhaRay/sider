package replication

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"net"
	"strings"
	"testing"
	"time"
)

// In these tests one of the two sides is played by the test, so that it can stop at
// the worst moment.
type peer struct {
	t  testing.TB
	nc net.Conn
	in *frameReader
	w  *frameWriter
}

func newPeer(t testing.TB, nc net.Conn) *peer {
	t.Cleanup(func() { nc.Close() })
	return &peer{t, nc, newFrameReader(nc, nil, 5*time.Second, maxFrame), newFrameWriter(nc, 5*time.Second)}
}

func (p *peer) line() string {
	p.t.Helper()
	s, err := p.in.r.ReadString('\n')
	must(p.t, err)
	return strings.TrimSpace(s)
}

func (p *peer) next() (kind byte, payload []byte) {
	p.t.Helper()
	kind, payload, err := p.in.next()
	must(p.t, err)
	if kind == frameError {
		p.t.Fatalf("the other side gives up: %s", payload)
	}
	return kind, payload
}

// playPrimary starts m as a replica of the test, which answers its first connection
// with reply and h.
func playPrimary(t testing.TB, m *member, reply string, h history) *peer {
	conns := make(chan net.Conn)
	m.opts.Primary = "played"
	m.opts.dial = func(ctx context.Context, addr string) (net.Conn, error) {
		ours, theirs := net.Pipe()
		select {
		case conns <- ours:
			return theirs, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	m.mustStart()
	p := newPeer(t, <-conns)
	args, err := readCommand(p.in.r)
	must(t, err)
	if args[0] != "REPLICATE" {
		t.Fatalf("the replica sent %q", args)
	}
	p.w.w.WriteString(reply + "\r\n")
	must(t, p.w.sendJSON(frameHistory, h))
	return p
}

// A primary counts on what a replica confirms, so that may only be what it has.
func TestConfirmsOnlyWhatItHas(t *testing.T) {
	source := newMember(t, "source").mustStart()
	b := newMember(t, "b")
	p := playPrimary(t, b, replyContinue, history{{1, "epoch", 0}})
	confirmed := func() uint64 {
		t.Helper()
		kind, payload := p.next()
		if kind != frameAck {
			t.Fatalf("the replica sent %q", kind)
		}
		seq, err := number(payload)
		must(t, err)
		return seq
	}
	must(t, p.w.sendNumber(framePing, 1000))
	for range 10 {
		if seq := confirmed(); seq != 0 {
			t.Fatalf("it has nothing and confirms %d", seq)
		}
	}
	if s := b.node.Status().Primary; s.Sequence != 1000 || s.State != StateFollowing || s.LagSeconds == 0 {
		t.Errorf("behind, but its status is %+v", s)
	}

	for i := range 3 {
		source.put("k", strings.Repeat("v", i))
	}
	log, err := source.db.ReadLog(0)
	must(t, err)
	defer log.Close()
	records, err := log.Next(bg)
	must(t, err)
	must(t, p.w.send(frameLog, records))
	for seq := uint64(0); seq != 3; {
		if seq = confirmed(); seq != 0 && seq != 3 {
			t.Fatalf("it confirms %d of 3", seq)
		}
	}
	if e, err := b.db.Get("k"); err != nil || string(e.Value) != "vv" {
		t.Errorf("it has %q, %v", e.Value, err)
	}
}

// A replica that has heard of a primary, but has nothing of it yet, takes over. It
// must not be mistaken for an older one.
func TestPromotedBeforeTheFirstCopy(t *testing.T) {
	b := newMember(t, "b")
	p := playPrimary(t, b, replySnapshot, history{{5, "epoch", 0}})
	must(t, p.w.sendJSON(frameFile, fileHeader{"000001.sst", 100}))
	eventually(t, "the copy begins", func() bool { return b.node.Status().Primary.State == StateCopying })
	must(t, b.node.Promote())
	if s := b.node.Status(); s.Role != "primary" || s.Term != 6 {
		t.Errorf("after the promotion: %+v", s)
	}
	b.put("k", "b")
	if len(kept(b)) != 0 {
		t.Error("an empty database was kept")
	}
}

// The log is kept for a replica until it has caught up once, however little of it is
// kept otherwise. A slow one would need one copy after the other.
func TestLogIsKeptUntilCaughtUp(t *testing.T) {
	for _, tc := range []struct{ epoch, seq, reply string }{{"-", "0", replyContinue}, {"unknown", "5", replySnapshot}} {
		t.Run(tc.reply, func(t *testing.T) {
			a := newMember(t, "a")
			a.opts.LogBytes = 60_000 // so it must not hold more than 240,000
			a.mustStart()
			value := bytes.Repeat([]byte("v"), 1000)
			write := func(n int) {
				for range n {
					must(t, a.db.Put("k", value, 0))
				}
			}
			write(1)
			ours, theirs := net.Pipe()
			served := make(chan struct{})
			go func() {
				defer close(served)
				defer theirs.Close()
				a.node.Serve(theirs, nil, []string{protocolVersion, "node", "slow", "", "0", tc.epoch, tc.seq})
			}()
			p := newPeer(t, ours)
			defer func() {
				ours.Close()
				<-served
			}()
			go func() { // signs of life
				for p.w.sendNumber(frameAck, 0) == nil {
					time.Sleep(100 * time.Millisecond)
				}
			}()

			// A pipe holds nothing, so what is not read here has not been sent.
			if got := p.line(); got != tc.reply {
				t.Fatalf("the answer is %q", got)
			}
			last := uint64(0)
			if tc.reply == replySnapshot {
				for kind := byte(0); kind != frameFile; {
					kind, _ = p.next()
				}
				write(100) // goes to the log that follows
				for {
					kind, payload := p.next()
					if kind == frameEnd {
						last, _ = number(payload)
						break
					}
				}
			}
			write(100)
			for last < a.db.Stats().LastSequence {
				kind, payload := p.next()
				if kind != frameLog {
					continue
				}
				for len(payload) > 0 { // checksum, length and what begins with the sequence
					seq := binary.LittleEndian.Uint64(payload[8:])
					if seq != last+1 {
						t.Fatalf("%d comes after %d", seq, last)
					}
					last = seq
					payload = payload[8+binary.LittleEndian.Uint32(payload[4:]):]
				}
			}

			go func() {
				for {
					if _, _, err := p.in.next(); err != nil {
						return
					}
				}
			}()
			eventually(t, "the log is not kept any longer", func() bool {
				write(1)
				return a.db.Stats().WALBytes < 80_000
			})
		})
	}
}

// A promotion arrives just when the database is about to be replaced by a copy. It
// has to wait, because there is nothing to promote in between.
func TestPromotionDuringInstall(t *testing.T) {
	a, b := newMember(t, "a").mustStart(), newMember(t, "b")
	a.put("k", "a")
	promoted := make(chan error, 1)
	b.wrap = whenRenamed(stateName, func() {
		if !stateOnDisk(t, b, stateTemp).Installing {
			return
		}
		go func() { promoted <- b.node.Promote() }()
		for stopping := false; !stopping; time.Sleep(10 * time.Millisecond) {
			b.node.mu.Lock()
			stopping = b.node.follower == nil
			b.node.mu.Unlock()
		}
	})
	b.mustStart()
	b.put("k", "its own, so that it needs a copy")
	must(t, b.node.Follow(a.addr()))
	select {
	case err := <-promoted:
		must(t, err)
	case <-time.After(20 * time.Second):
		t.Fatal("nothing was installed, or the promotion hangs")
	}
	if s := b.node.Status(); s.Role != "primary" || s.Term != 2 {
		t.Errorf("after the promotion: %+v", s)
	}
	if e, err := b.db.Get("k"); err != nil || string(e.Value) != "a" {
		t.Errorf("it has %q, %v", e.Value, err)
	}
	b.put("k", "b")
	b.stop()
	b.wrap = nil
	b.mustStart()
	if e, err := b.db.Get("k"); err != nil || string(e.Value) != "b" {
		t.Errorf("after a restart it has %q, %v", e.Value, err)
	}
}

// playBriefly is a primary that hangs up as soon as a replica follows, or as soon as
// the copy begins if that is the reply to this connection. It notes when.
func playBriefly(hungUp chan<- time.Time, reply func(connection int) string) func(context.Context, string) (net.Conn, error) {
	connection := 0
	return func(context.Context, string) (net.Conn, error) {
		ours, theirs := net.Pipe()
		answer := reply(connection)
		connection++
		go func() {
			defer ours.Close()
			r := bufio.NewReader(ours)
			if _, err := readCommand(r); err != nil {
				return
			}
			w := newFrameWriter(ours, time.Second)
			w.w.WriteString(answer + "\r\n")
			w.sendJSON(frameHistory, history{{1, "epoch", 0}})
			newFrameReader(ours, r, time.Second, maxAckFrame).next()
			hungUp <- time.Now()
		}()
		return theirs, nil
	}
}
