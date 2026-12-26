package replication

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/engine"
	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

var bg = context.Background()

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func eventually(t testing.TB, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
	}
}

// member is a node with its own disk, reachable at an address that stays the same
// when it restarts.
type member struct {
	t      testing.TB
	name   string
	disk   *vfs.CrashFS
	engine engine.Options
	opts   Options
	db     *engine.DB
	node   *Node

	listener net.Listener
	mu       sync.Mutex
	conns    map[net.Conn]bool
	serving  sync.WaitGroup
	down     atomic.Bool
	logs     *syncBuffer
	wrap     func(disk vfs.FS) vfs.FS // to interfere with what is written, if set
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

func newMember(t testing.TB, name string) *member {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	m := &member{t: t, name: name, disk: vfs.NewCrashFS(), listener: l, conns: map[net.Conn]bool{}, logs: new(syncBuffer)}
	log := slog.New(slog.NewTextHandler(m.logs, nil))
	m.engine = engine.Options{Dir: "data", Logger: log, MemtableBytes: 4000}
	m.opts = Options{Dir: "data", Name: name, Advertise: m.addr(), LogBytes: 1 << 20, Logger: log, pingEvery: 5 * time.Millisecond, patience: 5 * time.Second, maxBackoff: 200 * time.Millisecond}
	go m.accept()
	t.Cleanup(func() {
		l.Close()
		m.stop()
		if t.Failed() {
			t.Logf("log of %s:\n%s", name, m.logs)
		}
	})
	return m
}

func (m *member) addr() string { return m.listener.Addr().String() }

func (m *member) accept() {
	for {
		nc, err := m.listener.Accept()
		if err != nil {
			return
		}
		m.mu.Lock()
		if m.down.Load() {
			m.mu.Unlock()
			nc.Close()
			continue
		}
		m.conns[nc] = true
		m.serving.Add(1)
		node := m.node
		m.mu.Unlock()
		go func() {
			defer m.serving.Done()
			defer nc.Close()
			r := bufio.NewReader(nc)
			args, err := readCommand(r)
			if err != nil {
				return
			}
			first, _ := r.Peek(r.Buffered())
			node.Serve(nc, bytes.NewReader(bytes.Clone(first)), args[1:])
			m.mu.Lock()
			delete(m.conns, nc)
			m.mu.Unlock()
		}()
	}
}

func readCommand(r *bufio.Reader) ([]string, error) {
	number := func() (int, error) {
		line, err := r.ReadString('\n')
		if err != nil {
			return 0, err
		}
		return strconv.Atoi(strings.TrimSpace(line[1:]))
	}
	n, err := number()
	args := make([]string, 0, 8)
	for ; n > 0 && err == nil; n-- {
		var size int
		if size, err = number(); err == nil {
			b := make([]byte, size+2)
			_, err = io.ReadFull(r, b)
			args = append(args, string(b[:size]))
		}
	}
	return args, err
}

func (m *member) start() error {
	o := m.engine
	o.FS = m.disk
	if m.wrap != nil {
		o.FS = m.wrap(m.disk)
	}
	if InUse(m.disk, o.Dir) {
		o.KeepLogBytes = m.opts.LogBytes
	}
	db, err := engine.Open(o)
	if err != nil {
		return err
	}
	m.opts.DB, m.opts.FS = db, o.FS
	node, err := Open(m.opts)
	if err != nil {
		db.Close()
		return err
	}
	m.mu.Lock()
	m.db, m.node = db, node
	m.down.Store(false)
	m.mu.Unlock()
	return nil
}

func (m *member) mustStart() *member {
	m.t.Helper()
	if err := m.start(); err != nil {
		m.t.Fatalf("start %s: %v", m.name, err)
	}
	return m
}

func (m *member) stop() {
	m.mu.Lock()
	node, db := m.node, m.db
	m.down.Store(true)
	m.node, m.db = nil, nil
	m.mu.Unlock()
	if node != nil {
		node.Close()
		m.serving.Wait()
		db.Close()
	}
}

// cut breaks all connections that others have to m.
func (m *member) cut() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for nc := range m.conns {
		nc.Close()
	}
}

func (m *member) put(key, value string) {
	m.t.Helper()
	if err := m.db.Put(key, []byte(value), 0); err != nil {
		m.t.Fatalf("put on %s: %v", m.name, err)
	}
}

func dump(db *engine.DB) (map[string]string, error) {
	entries, _, err := db.Scan(engine.ScanOptions{})
	if err != nil {
		return nil, err
	}
	got := make(map[string]string, len(entries))
	for _, e := range entries {
		got[e.Key] = string(e.Value)
	}
	return got, nil
}

// waitFor waits until b has everything that a has.
func waitFor(t testing.TB, a, b *member) {
	t.Helper()
	eventually(t, b.name+" has everything of "+a.name, func() bool {
		s := b.node.Status()
		return s.Primary != nil && s.Primary.State == StateFollowing && s.Sequence == a.db.Stats().LastSequence
	})
	want, err := dump(a.db)
	must(t, err)
	got, err := dump(b.db)
	must(t, err)
	if !maps.Equal(got, want) {
		t.Fatalf("%s has %d keys, %s has %d, or their values differ", a.name, len(want), b.name, len(got))
	}
}

func group(t testing.TB) (a, b *member) {
	a, b = newMember(t, "a"), newMember(t, "b")
	b.opts.Primary = a.addr()
	return a.mustStart(), b.mustStart()
}

func kept(m *member) (dirs []string) {
	entries, _ := m.disk.ReadDir("data")
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), replacedPrefix) {
			dirs = append(dirs, filepath.Join("data", e.Name()))
		}
		if e.Name() == incomingDir || strings.HasPrefix(e.Name(), outgoingPrefix) || strings.HasPrefix(e.Name(), keepingPrefix) {
			m.t.Errorf("%s left %s behind", m.name, e.Name())
		}
	}
	return dirs
}

func TestFollow(t *testing.T) {
	a := newMember(t, "a").mustStart()
	if InUse(a.disk, "data") {
		t.Error("a database that is alone has a state file")
	}
	for i := range 300 {
		a.put(fmt.Sprint("k", i%70), strings.Repeat("v", i))
	}
	b := newMember(t, "b")
	b.opts.Primary = a.addr()
	b.mustStart()
	waitFor(t, a, b)
	if s := b.node.Status().Primary; s.Copies != 1 {
		t.Errorf("%d copies were made", s.Copies)
	}
	a.put("later", "1")
	waitFor(t, a, b)
	if err := b.db.Put("k", nil, 0); !errors.Is(err, engine.ErrReplica) {
		t.Errorf("a write on the replica: %v", err)
	}

	// Both restart. What was missed comes from the log.
	b.stop()
	for i := range 200 {
		a.put(fmt.Sprint("k", i%70), strings.Repeat("w", i))
	}
	b.mustStart()
	waitFor(t, a, b)
	a.stop()
	eventually(t, "the replica notices", func() bool { return b.node.Status().Primary.State == StateConnecting })
	if s := b.node.Status().Primary; s.Error == "" || !s.Loaded {
		t.Errorf("without the primary: %+v", s)
	}
	if _, err := b.db.Get("k1"); err != nil {
		t.Errorf("without the primary: %v", err)
	}
	a.mustStart()
	a.put("after", "restart")
	waitFor(t, a, b)
	if s := b.node.Status().Primary; s.Copies != 0 {
		t.Errorf("%d more copies were made", s.Copies)
	}
	if len(kept(a)) != 0 || len(kept(b)) != 0 {
		t.Error("a copy was kept though nothing was lost")
	}

	eventually(t, "both know each other", func() bool {
		s, r := a.node.Status(), b.node.Status()
		return len(s.Replicas) == 1 && s.Replicas[0].State == StateFollowing && s.Replicas[0].Behind == 0 &&
			s.Replicas[0].Name == "b" && s.Replicas[0].Addr == b.addr() && s.Role == "primary" && r.Role == "replica" &&
			len(r.Replicas) == 1 && r.Replicas[0].Name == "b" && r.Primary.Name == "a" && r.Primary.Addr == a.addr() &&
			r.Primary.LagSeconds == 0 && s.Term == 1 && r.Term == 1 && s.Epoch == r.Epoch
	})
}

func TestPrimaryRemembersReplicas(t *testing.T) {
	a, b := group(t)
	a.put("k", "1")
	waitFor(t, a, b)
	a.node.Wait(bg, 1, 1) // until it has told
	node := b.node.Status().Node
	b.stop()
	eventually(t, "it is offline", func() bool { return a.node.Status().Replicas[0].State == StateOffline })
	a.put("k", "2")
	a.stop()
	a.mustStart()
	s := a.node.Status()
	if len(s.Replicas) != 1 || s.Replicas[0].Node != node || s.Replicas[0].Sequence != 1 || s.Replicas[0].Behind != 1 || s.Replicas[0].LastSeen.IsZero() {
		t.Fatalf("after a restart: %+v", s)
	}
	b.mustStart()
	waitFor(t, a, b)
	if err := a.node.Forget(node); err == nil {
		t.Error("a connected replica was forgotten")
	}
	b.stop()
	eventually(t, "it can be forgotten", func() bool { return a.node.Forget(node) == nil })
	if len(a.node.Status().Replicas) != 0 {
		t.Error("it is still there")
	}
	if a.node.Forget(node) == nil {
		t.Error("it was forgotten twice")
	}
}

func TestWait(t *testing.T) {
	a, b := group(t)
	a.put("k", "1")
	waitFor(t, a, b)
	for i := range 20 {
		a.put("k", fmt.Sprint(i))
		if n := a.node.Wait(bg, a.db.Stats().LastSequence, 1); n != 1 {
			t.Fatalf("Wait = %d", n)
		}
		if e, err := b.db.Get("k"); err != nil || string(e.Value) != fmt.Sprint(i) {
			t.Fatalf("the replica has %q, %v", e.Value, err)
		}
	}
	short, cancel := context.WithTimeout(bg, 20*time.Millisecond)
	defer cancel()
	if n := a.node.Wait(short, a.db.Stats().LastSequence, 2); n != 1 {
		t.Fatalf("Wait for a second one = %d", n)
	}
	b.stop()
	eventually(t, "it is gone", func() bool { return a.node.Wait(bg, 0, 0) == 0 })
}

func TestPromote(t *testing.T) {
	a, b := group(t)
	for i := range 50 {
		a.put(fmt.Sprint("k", i), "1")
	}
	waitFor(t, a, b)
	a.stop()
	must(t, b.node.Promote())
	must(t, b.node.Promote())
	b.put("k1", "written on b")
	if s := b.node.Status(); s.Role != "primary" || s.Term != 2 || s.Primary != nil || len(s.Replicas) != 0 {
		t.Fatalf("after the promotion: %+v", s)
	}

	// It stays the primary, though it is still configured as a replica.
	b.stop()
	b.mustStart()
	b.put("k2", "written on b")
	if s := b.node.Status(); s.Role != "primary" || s.Term != 2 {
		t.Fatalf("after a restart: %+v", s)
	}

	// The old primary comes back. Nobody may take it for the current one.
	a.mustStart()
	c := newMember(t, "c")
	c.opts.Primary = b.addr()
	c.mustStart()
	waitFor(t, b, c)
	must(t, c.node.Follow(a.addr()))
	eventually(t, "the old primary is refused", func() bool { return strings.Contains(c.node.Status().Primary.Error, "older") })
	if s := a.node.Status(); s.Term != 1 || s.HighestTerm != 2 {
		t.Errorf("the old primary does not know: %+v", s)
	}
	must(t, c.node.Follow(b.addr()))

	// It has nothing of its own, so it can go on from where it was.
	must(t, a.node.Follow(b.addr()))
	waitFor(t, b, a)
	if n := a.node.Status().Primary.Copies; n != 0 || len(kept(a)) != 0 {
		t.Errorf("%d copies were made, %d kept", n, len(kept(a)))
	}
	b.put("k3", "both follow")
	waitFor(t, b, a)
	waitFor(t, b, c)
}

// The older primary turns out to be the right one.
func TestPromoteAgain(t *testing.T) {
	a, b := group(t)
	c := newMember(t, "c")
	c.opts.Primary = a.addr()
	c.mustStart()
	a.put("k", "a")
	waitFor(t, a, b)
	waitFor(t, a, c)
	must(t, b.node.Promote())
	b.put("k", "b")
	a.put("k", "a again")
	waitFor(t, a, c)
	must(t, b.node.Follow(a.addr()))
	eventually(t, "it is refused", func() bool { return strings.Contains(b.node.Status().Primary.Error, "promote it again") })
	must(t, a.node.Promote())
	if s := a.node.Status(); s.Term != 3 || s.HighestTerm != 3 {
		t.Errorf("after the promotion: %+v", s)
	}
	a.put("k", "a at last")
	waitFor(t, a, b)
	waitFor(t, a, c)
	if s := a.node.Status(); c.node.Status().Epoch != s.Epoch || c.node.Status().Term != 3 {
		t.Errorf("a replica that was connected all the time does not know of the promotion: %+v, %+v", s, c.node.Status())
	}
	if len(kept(b)) != 1 || len(kept(c)) != 0 || c.node.Status().Primary.Copies != 0 {
		t.Errorf("b kept %v, c kept %v and got %d copies", kept(b), kept(c), c.node.Status().Primary.Copies)
	}
}

// A primary that has been replaced has writes that nobody else has. It gets a copy
// of the new one, and those writes are kept aside.
func TestDivergedPrimary(t *testing.T) {
	a, b := group(t)
	a.put("both", "1")
	waitFor(t, a, b)
	b.stop()
	b.opts.Primary = ""
	a.put("only on a", "1")
	a.put("both", "changed on a")
	lost, err := dump(a.db)
	must(t, err)
	b.mustStart() // promoted by its configuration
	if s := b.node.Status(); s.Role != "primary" || s.Term != 2 {
		t.Fatalf("%+v", s)
	}
	for i := range 5 {
		b.put("only on b", fmt.Sprint(i))
	}
	a.stop()
	a.opts.Primary = b.addr()
	a.mustStart()
	waitFor(t, b, a)
	dirs := kept(a)
	if len(dirs) != 1 {
		t.Fatalf("kept %v", dirs)
	}
	copied, err := engine.Open(engine.Options{Dir: dirs[0], FS: a.disk})
	must(t, err)
	defer copied.Close()
	if got, err := dump(copied); err != nil || !maps.Equal(got, lost) {
		t.Fatalf("the copy has %v, %v; want %v", got, err, lost)
	}
}

// Data that never came from the primary is not thrown away, nor shown as if it did.
func TestFollowWithOwnData(t *testing.T) {
	a := newMember(t, "a").mustStart()
	a.put("k", "a")
	b := newMember(t, "b").mustStart()
	b.put("k", "b")
	b.stop()
	b.opts.Primary = "127.0.0.1:1" // nobody is there
	b.mustStart()
	if _, err := b.db.Get("k"); !errors.Is(err, engine.ErrLoading) {
		t.Fatalf("before the first copy: %v", err)
	}
	if b.node.Status().Primary.Loaded {
		t.Error("loaded")
	}

	// The configuration was a mistake: everything is as it was.
	b.stop()
	b.opts.Primary = ""
	b.mustStart()
	if e, err := b.db.Get("k"); err != nil || string(e.Value) != "b" {
		t.Fatalf("%q, %v", e.Value, err)
	}
	b.put("k2", "b")

	must(t, b.node.Follow(a.addr()))
	waitFor(t, a, b)
	if len(kept(b)) != 1 {
		t.Fatalf("kept %v", kept(b))
	}
	if s := b.node.Status(); !s.Primary.Loaded || s.Primary.Copies != 1 {
		t.Errorf("%+v", s.Primary)
	}
}

func TestRefusals(t *testing.T) {
	a, b := group(t)
	a.put("k", "1")
	waitFor(t, a, b)
	c := newMember(t, "c")
	c.opts.Primary = b.addr()
	c.mustStart()
	eventually(t, "a replica refuses", func() bool {
		return strings.Contains(c.node.Status().Primary.Error, "follow its primary, "+a.addr())
	})

	// A data directory that was copied together with the identity.
	d := newMember(t, "d")
	a.stop()
	d.disk = a.disk.CrashStrict()
	a.disk = a.disk.CrashStrict()
	a.mustStart()
	d.opts.Primary = a.addr()
	d.mustStart()
	eventually(t, "a twin is refused", func() bool { return strings.Contains(d.node.Status().Primary.Error, "identity") })

	for _, args := range [][]string{nil, {"2"}, {"1", "x"}, {"1", "n", "", "", "x", "-", "0"}, {"1", "n", "", "", "0", "-", "-1"}, {"1", "", "", "", "0", "-", "0"}} {
		if _, err := parseHello(args); err == nil {
			t.Errorf("%q was accepted", args)
		}
	}
}

func TestInterruptedInstallCannotBePromoted(t *testing.T) {
	a, b := group(t)
	a.put("k", "1")
	waitFor(t, a, b)
	must(t, b.node.update(func(st *state) error {
		st.Installing, st.History = true, nil
		return nil
	}))
	if err := b.node.Promote(); err == nil || !strings.Contains(err.Error(), stateName) {
		t.Fatalf("Promote: %v", err)
	}
	b.stop()
	configured := b.opts.Primary
	b.opts.Primary = ""
	if err := b.start(); err == nil || !strings.Contains(err.Error(), stateName) {
		t.Fatalf("start as a primary: %v", err)
	}
	b.opts.Primary = configured
	b.mustStart()
	waitFor(t, a, b)
	if len(kept(b)) != 0 {
		t.Error("something incomplete was kept")
	}
}

func TestStateFile(t *testing.T) {
	disk := vfs.NewCrashFS()
	must(t, disk.MkdirAll("d", 0o700))
	st := &state{Version: 1, Node: "n", Primary: "p:1", History: history{{1, "a", 0}, {1, "b", 7}, {3, "c", 9}},
		Replicas: []Replica{{Node: "r", Name: "é\n", LastSeen: time.Now().UTC().Round(0)}}}
	_, err := st.save(disk, "d")
	must(t, err)
	got, err := loadState(disk, "d")
	must(t, err)
	if string(got.encode()) != string(st.encode()) {
		t.Fatalf("%s\n%s", got.encode(), st.encode())
	}
	raw := st.encode()
	for i := range raw {
		bad := slices.Clone(raw)
		bad[i] ^= 4
		if _, err := decodeState(bad); err == nil {
			t.Fatalf("a flipped bit in byte %d went unnoticed", i)
		}
		if _, err := decodeState(raw[:i]); err == nil {
			t.Fatalf("%d of %d bytes are enough", i, len(raw))
		}
	}
	for i := range 2 * maxKnownReplicas {
		st.remember(Replica{Node: fmt.Sprint(i), LastSeen: time.Unix(int64(i), 0)})
	}
	if len(st.Replicas) != maxKnownReplicas || st.Replicas[maxKnownReplicas-1].Node != fmt.Sprint(2*maxKnownReplicas-1) {
		t.Fatalf("%d replicas are known", len(st.Replicas))
	}
}

func TestHistory(t *testing.T) {
	h := history{}.begin(1, 50)
	if len(h) != 1 || h[0].Start != 0 {
		t.Fatalf("%+v", h)
	}
	a := h[0].ID
	h = h.begin(1, 100)
	h = h.begin(1, 100) // nothing was written in between
	h = h.begin(2, 120)
	if len(h) != 3 || !h.valid() || h.term() != 2 {
		t.Fatalf("%+v", h)
	}
	b, c := h[1].ID, h[2].ID
	for seq, want := range map[uint64]string{0: "", 1: a, 100: a, 101: b, 120: b, 121: c, 500: c} {
		if got := h.at(seq); got != want {
			t.Errorf("%d is in %q, want %q", seq, got, want)
		}
	}
	for _, x := range []struct {
		id   string
		seq  uint64
		want bool
	}{{a, 1, true}, {a, 100, true}, {a, 101, false}, {b, 100, false}, {b, 101, true}, {b, 121, false}, {c, 130, true}, {c, 131, false}, {"-", 5, false}, {"-", 0, true}} {
		if got := h.covers(x.id, x.seq, 130); got != x.want {
			t.Errorf("covers(%q, %d) = %v", x.id, x.seq, got)
		}
	}
	// Writes were lost: all of c and some of b.
	h = h.begin(2, 110)
	if h.covers(b, 111, 200) || !h.covers(b, 110, 200) || h.covers(c, 121, 200) || !h.valid() {
		t.Fatalf("%+v", h)
	}
	for i := range uint64(1000) {
		h = h.begin(2, 200+i)
	}
	if len(h) != maxHistory || !h.valid() {
		t.Fatalf("%d epochs", len(h))
	}
}

func TestFrames(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	big := bytes.Repeat([]byte("big"), 3<<20)
	go func() {
		w := newFrameWriter(a, time.Second)
		w.send('l', nil)
		w.send('d', big)
		w.sendNumber('p', 7)
		w.w.Write([]byte{'p', 0, 0, 0, 0, 1, 2, 3, 4})
		w.w.Flush()
	}()
	r := newFrameReader(b, nil, time.Second, maxFrame)
	for _, want := range []struct {
		kind    byte
		payload []byte
	}{{'l', nil}, {'d', big}, {'p', []byte{7, 0, 0, 0, 0, 0, 0, 0}}} {
		kind, payload, err := r.next()
		if err != nil || kind != want.kind || !bytes.Equal(payload, want.payload) {
			t.Fatalf("got %q with %d bytes, %v", kind, len(payload), err)
		}
	}
	if _, _, err := r.next(); err == nil {
		t.Fatal("a damaged frame was accepted")
	}
	small := newFrameReader(nil, nil, 0, maxAckFrame)
	small.r = bufio.NewReader(bytes.NewReader([]byte{'a', 255, 255, 255, 255, 0, 0, 0, 0}))
	if _, _, err := small.next(); err == nil {
		t.Fatal("a huge frame was accepted")
	}
}

// Nothing that a primary sends may be written outside of the directory for it.
func TestReceivedFileNames(t *testing.T) {
	for _, name := range []string{"../MANIFEST", "/etc/x.sst", "a/b.sst", "LOCK", "REPLICATION", "", ".", "x"} {
		db, err := engine.Open(engine.Options{Dir: "data", FS: vfs.NewCrashFS()})
		must(t, err)
		n := &Node{opts: Options{Dir: "data"}, db: db, fs: vfs.NewCrashFS(), log: slog.New(slog.NewTextHandler(io.Discard, nil))}
		must(t, n.fs.MkdirAll("data", 0o700))
		var sent bytes.Buffer
		w := &frameWriter{bufio.NewWriter(&sent)}
		w.sendJSON(frameFile, fileHeader{name, 3})
		w.send(frameData, []byte("abc"))
		f := &follower{n: n}
		err = f.receive(bg, &frameReader{r: bufio.NewReader(&sent), max: maxFrame}, nil)
		if err == nil || !strings.Contains(err.Error(), "unexpected file") {
			t.Errorf("%q: %v", name, err)
		}
		db.Close()
	}
}

// cluster is three nodes that crash, lose their connections and replace each other
// while one of them is written to. What a node holds must always be what the primary
// of that epoch held at that sequence, and what all replicas have confirmed must
// survive a promotion.
type cluster struct {
	t       *testing.T
	rng     *rand.Rand
	members []*member
	primary *member
	history map[position]map[string]string
	written int
	safe    uint64 // the last sequence that both replicas have confirmed to this primary
	trace   []string
}

type position struct {
	epoch string
	seq   uint64
}

func (c *cluster) logf(format string, args ...any) {
	c.trace = append(c.trace, fmt.Sprintf(format, args...))
}

func (c *cluster) fatalf(format string, args ...any) {
	c.t.Helper()
	c.t.Fatalf(format, args...)
}

func at(m *member) position {
	s := m.node.Status()
	return position{s.Epoch, s.Sequence}
}

// contents reads m, and checks that it is what it should be. It returns false if
// there is nothing to be read yet.
func (c *cluster) contents(m *member) (map[string]string, position, bool) {
	c.t.Helper()
	for {
		before := at(m)
		got, err := dump(m.db)
		if at(m) != before {
			continue // it is being written
		}
		if errors.Is(err, engine.ErrLoading) || before.epoch == "" && before.seq > 0 {
			return nil, before, false // in the second case it is just being replaced
		}
		if err != nil {
			c.fatalf("read %s: %v", m.name, err)
		}
		if want, ok := c.history[before]; !ok || !maps.Equal(got, want) {
			c.fatalf("%s at %v is not what a primary was (known: %v)", m.name, before, ok)
		}
		return got, before, true
	}
}

// write does some writes on m, which is a primary, if not necessarily the only one.
func (c *cluster) write(m *member, n int) {
	state, _, _ := c.contents(m)
	for range n {
		key, value := fmt.Sprint("k", c.rng.Intn(40)), fmt.Sprintf("%s wrote %d %s", m.name, c.written, strings.Repeat(".", c.rng.Intn(200)))
		c.written++
		state = maps.Clone(state)
		var err error
		if c.rng.Intn(5) == 0 {
			delete(state, key)
			// A replica can be there before Delete returns.
			_, err = m.db.Delete(key)
		} else {
			state[key] = value
			err = m.db.Put(key, []byte(value), 0)
		}
		if err != nil {
			c.fatalf("write on %s: %v", m.name, err)
		}
		c.history[at(m)] = state
	}
}

func (c *cluster) replicas() []*member {
	return slices.DeleteFunc(slices.Clone(c.members), func(m *member) bool { return m == c.primary })
}

func (c *cluster) wait() {
	ctx, cancel := context.WithTimeout(bg, time.Duration(c.rng.Intn(200))*time.Millisecond)
	defer cancel()
	last := c.primary.db.Stats().LastSequence
	if n := c.primary.node.Wait(ctx, last, 2); n >= 2 && c.primary.engine.Sync == engine.SyncAlways {
		c.safe = last
		c.logf("both have %d", last)
	}
}

func (c *cluster) restart(m *member) {
	was := at(m)
	power := c.rng.Intn(2) == 0
	if power {
		image := m.disk.Crash(c.rng)
		m.stop()
		m.disk = image
	} else {
		m.stop()
	}
	if err := m.start(); err != nil {
		c.fatalf("start %s: %v", m.name, err)
	}
	c.logf("%s restarts (power failure %v), and was at %v", m.name, power, was)
	if _, is, _ := c.contents(m); m == c.primary && is != was {
		if !power || m.engine.Sync == engine.SyncAlways || is.seq > was.seq {
			c.fatalf("%s was at %v and is at %v", m.name, was, is)
		}
		c.logf("  and has lost what came after %v", is)
	}
}

// replace makes one of the replicas the primary, with or without a crash of the old
// one, and has the others follow it.
func (c *cluster) replace() {
	old := c.primary
	next := c.replicas()[c.rng.Intn(2)]
	crash := c.rng.Intn(2) == 0
	if crash {
		image := old.disk.Crash(c.rng)
		old.stop()
		old.disk = image
	}
	if err := next.node.Promote(); err != nil {
		c.logf("%s cannot be promoted: %v", next.name, err)
		if !strings.Contains(err.Error(), stateName) || c.safe > 0 {
			c.fatalf("promote %s: %v", next.name, err)
		}
		if crash {
			old.mustStart()
		}
		return
	}
	_, is, ok := c.contents(next)
	c.logf("%s replaces %s (crashed: %v) at %v; both had %d", next.name, old.name, crash, is, c.safe)
	if !ok || is.seq < c.safe {
		c.fatalf("%s had confirmed %d", next.name, c.safe)
	}
	if !crash && c.rng.Intn(2) == 0 {
		// It does not know yet, and takes writes that will be lost.
		c.write(old, 1+c.rng.Intn(5))
	}
	c.primary, c.safe = next, 0
	c.write(next, 1+c.rng.Intn(5))
	for _, m := range c.members {
		if m == next {
			continue
		}
		if m == old && crash {
			m.opts.Primary = next.addr()
			m.mustStart()
			if m.node.IsReplica() {
				continue
			} // else it was promoted while configured like this, and stays the primary
		}
		if err := m.node.Follow(next.addr()); err != nil {
			c.fatalf("follow: %v", err)
		}
	}
}

func newCluster(t *testing.T, rng *rand.Rand) *cluster {
	c := &cluster{t: t, rng: rng, history: map[position]map[string]string{{}: {}}}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("history:\n%s", strings.Join(c.trace, "\n"))
		}
	})
	return c
}

// A former primary gets a copy of the new one, and its power fails at any moment of
// that. Whatever it has afterwards, it has to know what it is.
func TestPowerFailsWhileReplaced(t *testing.T) {
	finished := false
	for after := int64(0); !finished; after++ {
		t.Run(fmt.Sprint(after), func(t *testing.T) {
			c := newCluster(t, rand.New(rand.NewSource(after)))
			a, b := newMember(t, "a"), newMember(t, "b")
			b.opts.Primary = a.addr()
			c.members, c.primary = []*member{a.mustStart(), b.mustStart()}, a
			eventually(t, "it knows that it is in a group", func() bool { return a.node.Status().Term > 0 })
			c.write(a, 20)
			waitFor(t, a, b)
			must(t, b.node.Promote())
			c.write(b, 20)
			c.write(a, 100)
			lost, err := dump(a.db)
			must(t, err)

			a.disk.SetCrashPoint(a.disk.Ops() + 1 + after)
			err = a.node.Follow(b.addr())
			eventually(t, "it follows or its power fails", func() bool {
				finished = !a.disk.Crashed() && err == nil && a.node.Status().Primary.State == StateFollowing
				return finished || a.disk.Crashed()
			})
			image := a.disk.Crash(c.rng)
			a.stop()
			a.disk = image
			a.mustStart()
			_, is, ok := c.contents(a)
			c.logf("a is at %v (readable: %v)", is, ok)
			if a.node.IsReplica() {
				waitFor(t, b, a)
				c.contents(a)
				dirs := kept(a)
				if len(dirs) == 0 {
					t.Error("nothing was kept")
				}
				for _, dir := range dirs { // whole, however often it took
					db, err := engine.Open(engine.Options{Dir: dir, WALPath: dir + "/wal", FS: a.disk})
					must(t, err)
					if got, err := dump(db); err != nil || !maps.Equal(got, lost) {
						t.Errorf("%s has %d of %d keys, %v", dir, len(got), len(lost), err)
					}
					must(t, db.Close())
				}
			} else if err == nil {
				t.Error("it has forgotten that it follows another")
			}
		})
	}
}

func TestTortureCluster(t *testing.T) {
	seeds, first := int64(12), int64(1)
	if s := os.Getenv("SIDER_TORTURE_SEED"); s != "" {
		first, _ = strconv.ParseInt(s, 10, 64)
	}
	seconds, _ := strconv.Atoi(os.Getenv("SIDER_TORTURE_SECONDS"))
	deadline := time.Now().Add(time.Duration(seconds) * time.Second)
	for seed := first; (seed < first+seeds || time.Now().Before(deadline)) && !t.Failed(); seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			rng := rand.New(rand.NewSource(seed))
			c := newCluster(t, rng)
			sync := []engine.SyncMode{engine.SyncAlways, engine.SyncAlways, engine.SyncInterval, engine.SyncNever}[rng.Intn(4)]
			for _, name := range []string{"a", "b", "c"} {
				m := newMember(t, name)
				m.opts.LogBytes = []int64{1, 5000, 1 << 20}[rng.Intn(3)]
				m.engine.MemtableBytes = 1000 + rng.Int63n(10000)
				m.engine.Sync, m.engine.SyncInterval = sync, 10*time.Millisecond
				if len(c.members) > 0 {
					m.opts.Primary = c.members[0].addr()
				}
				c.members = append(c.members, m.mustStart())
			}
			c.primary = c.members[0]
			eventually(t, "it knows that it is in a group", func() bool { return c.primary.node.Status().Term > 0 })
			for range 60 {
				switch n := rng.Intn(100); {
				case n < 40:
					c.write(c.primary, 1+rng.Intn(30))
				case n < 55:
					c.wait()
				case n < 65:
					time.Sleep(time.Duration(rng.Intn(5)) * time.Millisecond)
				case n < 75:
					c.primary.cut()
				case n < 82:
					c.restart(c.replicas()[rng.Intn(2)])
				case n < 86:
					c.restart(c.primary)
				case n < 91:
					c.replace()
				default:
					for _, m := range c.members {
						c.contents(m)
					}
				}
			}
			for _, m := range c.replicas() {
				eventually(t, m.name+" is not refused", func() bool {
					s := m.node.Status().Primary
					if strings.Contains(s.Error, "promote it again") {
						must(t, c.primary.node.Promote())
					}
					return s.State == StateFollowing
				})
				waitFor(t, c.primary, m)
				if _, is, ok := c.contents(m); !ok || is != at(c.primary) {
					c.fatalf("%s is at %v, but %s is at %v", m.name, is, c.primary.name, at(c.primary))
				}
				kept(m)
			}
		})
	}
}
