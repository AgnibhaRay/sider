package replication

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/engine"
	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

// Disks that are full or damaged, operators who make mistakes, and replicas that are
// too slow.

// hookFS calls hook before something in the data directory is renamed to name.
type hookFS struct {
	vfs.FS
	name string
	hook func()
}

func (h hookFS) Rename(oldName, newName string) error {
	if newName == filepath.Join("data", h.name) {
		h.hook()
	}
	return h.FS.Rename(oldName, newName)
}

func whenRenamed(name string, hook func()) func(vfs.FS) vfs.FS {
	return func(disk vfs.FS) vfs.FS { return hookFS{disk, name, hook} }
}

// stateOnDisk reads what m has in the file name.
func stateOnDisk(t testing.TB, m *member, name string) *state {
	f, err := m.disk.OpenFile(filepath.Join("data", name), os.O_RDONLY, 0)
	if err != nil {
		t.Error(err)
		return new(state)
	}
	defer f.Close()
	b, err := io.ReadAll(f)
	if err != nil {
		t.Error(err)
	}
	st, err := decodeState(b)
	if err != nil {
		t.Error(err)
		return new(state)
	}
	return st
}

// withFaults gives m a disk that can be made to fail.
func withFaults(m *member) *vfs.FaultFS {
	faults := vfs.NewFaultFS(m.disk)
	m.wrap = func(vfs.FS) vfs.FS { return faults }
	return faults
}

func (m *member) logged(text string) int { return strings.Count(m.logs.String(), text) }

func (m *member) files(part string) (names []string) {
	entries, _ := m.disk.ReadDir("data")
	for _, e := range entries {
		if strings.Contains(e.Name(), part) {
			names = append(names, filepath.Join("data", e.Name()))
		}
	}
	return names
}

func (m *member) damage(name string, offset int64) {
	m.t.Helper()
	f, err := m.disk.OpenFile(name, os.O_RDWR, 0)
	must(m.t, err)
	_, err = f.WriteAt([]byte("damage"), offset)
	must(m.t, errors.Join(err, f.Close()))
}

func (m *member) wantGet(key, want string) {
	m.t.Helper()
	if e, err := m.db.Get(key); err != nil || string(e.Value) != want {
		m.t.Errorf("%s has %q = %q, %v; want %q", m.name, key, e.Value, err, want)
	}
}

// The primary is started over from a backup, which says nothing about the group. The
// replicas have seen a failover before.
func TestPrimaryFromBackup(t *testing.T) {
	a, b := group(t)
	a.put("k", "1")
	waitFor(t, a, b)
	must(t, b.node.Promote())
	b.put("k", "2")

	restored := newMember(t, "restored").mustStart()
	restored.put("k", "from the backup")
	must(t, b.node.Follow(restored.addr()))
	eventually(t, "it is refused", func() bool { return strings.Contains(b.node.Status().Primary.Error, "promote it again") })
	if s := restored.node.Status(); s.Term != 1 || s.HighestTerm != 2 {
		t.Errorf("before the promotion: %+v", s)
	}
	must(t, restored.node.Promote())
	waitFor(t, restored, b)
	b.wantGet("k", "from the backup")
	if len(kept(b)) != 1 {
		t.Errorf("kept %v", kept(b))
	}
}

// A replica that reads more slowly than the primary writes does not fill its disk.
func TestSlowReplicaIsGivenUp(t *testing.T) {
	a := newMember(t, "a")
	a.opts.LogBytes = 20_000
	a.mustStart()
	a.put("k", "v")
	ours, theirs := net.Pipe()
	served := make(chan struct{})
	go func() {
		defer close(served)
		defer theirs.Close()
		a.node.Serve(theirs, nil, []string{protocolVersion, "node", "slow", "", "0", "-", "0"})
	}()
	p := newPeer(t, ours)
	p.line()
	for range 300 {
		a.put("k", strings.Repeat("v", 1000))
	}
	// The limit, and the segment that is being written. While tables are being written,
	// their segments come on top.
	eventually(t, "no more log is kept than allowed", func() bool { return a.db.Stats().WALBytes <= catchUpFactor*20_000+6000 })
	if n := a.db.Stats().WALBytes; n < 40_000 {
		t.Errorf("only %d bytes of log are kept for it", n)
	}
	for {
		kind, payload, err := p.in.next()
		must(t, err)
		if kind == frameError {
			if !strings.Contains(string(payload), "--replica-log-bytes") {
				t.Errorf("it is told %q", payload)
			}
			break
		}
	}
	ours.Close()
	<-served
}

// A promotion that fails has not happened, not even after a restart.
func TestFailedPromotion(t *testing.T) {
	for _, when := range []string{"before", "while"} {
		t.Run(when, func(t *testing.T) {
			a, b := newMember(t, "a").mustStart(), newMember(t, "b")
			b.opts.Primary = a.addr()
			faults := vfs.NewFaultFS(b.disk)
			b.wrap = func(vfs.FS) vfs.FS {
				return hookFS{faults, stateName, func() {
					if when == "while" && stateOnDisk(t, b, stateTemp).Primary == "" {
						faults.Add(vfs.FaultRule{Op: vfs.OpSyncDir, Path: "data", Nth: 1}) // after the rename
					}
				}}
			}
			b.mustStart()
			a.put("k", "1")
			waitFor(t, a, b)
			if when == "before" {
				rule := faults.Add(vfs.FaultRule{Op: vfs.OpSync, Path: "*wal*"})
				a.put("k", "2")
				eventually(t, "it cannot write any more", func() bool { return b.db.Health() != nil })
				rule.Disable()
			}
			if err := b.node.Promote(); err == nil || (when == "before") != strings.Contains(err.Error(), "cannot write") {
				t.Fatalf("Promote: %v", err)
			}
			for _, restarted := range []bool{false, true} {
				if s := b.node.Status(); s.Role != "replica" || s.Term != 1 || s.HighestTerm != 1 {
					t.Errorf("restarted %v: %+v", restarted, s)
				}
				if s := a.node.Status(); s.HighestTerm != 1 {
					t.Errorf("the primary thinks that there is a newer one: %+v", s)
				}
				if !restarted {
					b.stop()
					b.mustStart()
				}
			}
			a.put("k", "3")
			waitFor(t, a, b)
		})
	}
}

// If the state cannot be saved when a node starts, it has not forgotten who it is by the
// next time.
func TestStartWithoutSaving(t *testing.T) {
	for _, op := range []vfs.FaultOp{vfs.OpRename, vfs.OpSyncDir} {
		for _, role := range []string{"primary", "promoted", "replica"} {
			t.Run(fmt.Sprint(op, " ", role), func(t *testing.T) {
				a, b := group(t)
				a.put("k", "1")
				waitFor(t, a, b)
				eventually(t, "the replica knows the others", func() bool { return len(b.node.Status().Replicas) == 1 })
				m := b
				switch role {
				case "primary":
					m = a
				case "promoted":
					must(t, b.node.Promote())
				}
				before := m.node.Status()
				m.stop()
				if role == "replica" {
					m.opts.Primary = "127.0.0.1:1" // otherwise there is nothing to save
				}
				faults := vfs.NewFaultFS(m.disk)
				m.wrap = func(vfs.FS) vfs.FS {
					return hookFS{faults, stateName, func() {
						rule := vfs.FaultRule{Op: op, Path: "data", Nth: 1}
						if op == vfs.OpRename {
							rule.Path = stateName
						}
						faults.Add(rule)
					}}
				}
				if err := m.start(); (err != nil) != (role == "replica") {
					t.Errorf("start: %v", err)
				}
				m.stop()
				m.wrap = nil
				m.opts.Primary = b.opts.Primary
				if role == "primary" {
					m.opts.Primary = ""
				}
				m.mustStart()
				if s := m.node.Status(); s.Node != before.Node || s.Role != before.Role || s.Term != before.Term || len(s.Replicas) != len(before.Replicas) {
					t.Errorf("it was %+v and is %+v", before, s)
				}
			})
		}
	}
}

// Nobody can use up the terms, by mistake or otherwise.
func TestAbsurdTerms(t *testing.T) {
	a := newMember(t, "a").mustStart()
	const absurd = "18446744073709551615"
	if _, err := a.node.admit(nil, []string{protocolVersion, "node", "x", "h:1", absurd, "-", "0"}); err == nil || !strings.Contains(err.Error(), "no sense") {
		t.Errorf("a replica with an absurd term: %v", err)
	}
	if s := a.node.Status(); s.HighestTerm > 1 {
		t.Errorf("%+v", s)
	}
	b := newMember(t, "b")
	playPrimary(t, b, replyContinue, history{{1 << 63, "epoch", 0}})
	eventually(t, "it is refused", func() bool { return strings.Contains(b.node.Status().Primary.Error, "no sense") })
	if s := b.node.Status(); s.HighestTerm > 1 {
		t.Errorf("%+v", s)
	}
}

// A copy is not sent to its end if it is certain that it will be of no use.
func TestCopyIsBrokenOff(t *testing.T) {
	a := newMember(t, "a")
	a.opts.LogBytes, a.engine.MemtableBytes = 5000, 1<<20
	a.mustStart()
	for i := range 2000 {
		a.put(fmt.Sprint("k", i), strings.Repeat("v", 500))
	}
	ours, theirs := net.Pipe()
	served := make(chan struct{})
	go func() {
		defer close(served)
		defer theirs.Close()
		a.node.Serve(theirs, nil, []string{protocolVersion, "node", "slow", "", "0", "unknown", "5"})
	}()
	p := newPeer(t, ours)
	p.line()
	for kind := byte(0); kind != frameFile; {
		kind, _ = p.next()
	}
	for range 3 {
		a.put("k", strings.Repeat("v", 20_000))
		must(t, a.db.Flush(bg))
	}
	for received := 0; ; {
		kind, payload, err := p.in.next()
		must(t, err)
		if received += len(payload); received > 700_000 {
			t.Error("it goes on though the log that has to follow is gone")
		}
		if kind == frameError {
			break
		}
	}
	ours.Close()
	<-served
}

// The log that is only kept for replicas is damaged. The data itself is not.
func TestDamagedLog(t *testing.T) {
	a, b := group(t)
	a.put("k", "1")
	waitFor(t, a, b)
	b.stop()
	for i := range 50 {
		a.put(fmt.Sprint("k", i), strings.Repeat("v", 500))
	}
	must(t, a.db.Flush(bg))
	a.damage(a.files("wal")[1], 1000)
	b.mustStart()
	waitFor(t, a, b)
	if s := b.node.Status().Primary; s.Copies != 1 {
		t.Errorf("%d copies were made", s.Copies)
	}
}

// Damaged data does not replace good data.
func TestDamagedPrimary(t *testing.T) {
	a, b := newMember(t, "a"), newMember(t, "b")
	a.opts.LogBytes, a.engine.MemtableBytes = 1, 1<<20
	b.opts.Primary = a.addr()
	a.mustStart()
	b.mustStart()
	for i := range 200 {
		a.put(fmt.Sprintf("k%03d", i), strings.Repeat("v", 500))
	}
	must(t, a.db.Compact(bg))
	waitFor(t, a, b)
	want, err := dump(b.db)
	must(t, err)
	b.stop()
	a.damage(a.files(".sst")[0], 5000)
	for i := range 3 {
		a.put("x", fmt.Sprint(i))
		must(t, a.db.Flush(bg))
	}
	b.mustStart()
	eventually(t, "the copy is refused", func() bool { return strings.Contains(b.node.Status().Primary.Error, "cannot make a copy") })
	if got, err := dump(b.db); err != nil || len(got) != len(want) {
		t.Errorf("it has %d of %d keys, %v", len(got), len(want), err)
	}
	must(t, b.node.Promote())
	b.put("x", "saved")
}

// A replica that cannot write does not keep the primary busy.
func TestReplicaCannotWrite(t *testing.T) {
	a, b := newMember(t, "a").mustStart(), newMember(t, "b")
	b.opts.Primary = a.addr()
	faults := withFaults(b)
	b.mustStart()
	a.put("k", "1")
	waitFor(t, a, b)
	full := faults.Add(vfs.FaultRule{Op: vfs.OpWrite, Err: syscall.ENOSPC})
	a.put("k", "2")
	eventually(t, "it says why", func() bool { return strings.Contains(b.node.Status().Primary.Error, "cannot write") })
	before := a.logged("a replica has connected")
	time.Sleep(time.Second)
	if n := a.logged("a replica has connected") - before; n > 0 {
		t.Errorf("it connected %d times though it cannot write", n)
	}
	b.wantGet("k", "1")
	full.Disable()
	waitFor(t, a, b)
}

func TestBackoff(t *testing.T) {
	b := newMember(t, "b")
	b.opts.Primary, b.opts.maxBackoff = "played", 10*time.Second
	hungUp := make(chan time.Time, 100)
	b.opts.dial = playBriefly(hungUp, func(int) string { return replyContinue })
	b.mustStart()
	defer b.stop()
	first := <-hungUp
	time.Sleep(3 * time.Second)
	if n := len(hungUp); n < 2 || n > 6 {
		t.Errorf("%d connections in %v that end as soon as they have begun", n+1, time.Since(first))
	}
}

// Failed copies make it wait longer, but only for the next copy.
func TestBackoffAfterCopies(t *testing.T) {
	const copies = 5
	b := newMember(t, "b")
	b.opts.Primary = "played"
	hungUp := make(chan time.Time, 100)
	b.opts.dial = playBriefly(hungUp, func(connection int) string {
		if connection < copies {
			return replySnapshot
		}
		return replyContinue
	})
	b.mustStart()
	defer b.stop()
	var waited []time.Duration
	last := <-hungUp
	for range copies + 1 {
		now := <-hungUp
		waited = append(waited, now.Sub(last).Round(time.Millisecond))
		last = now
	}
	if waited[copies-1] < 2*b.opts.maxBackoff || waited[copies] > 2*b.opts.maxBackoff+150*time.Millisecond {
		t.Errorf("with at most %v it waited %v", b.opts.maxBackoff, waited)
	}
}

// If the old data cannot be kept, nothing that looks like it stays behind.
func TestIncompleteCopyOfReplaced(t *testing.T) {
	a, b := newMember(t, "a").mustStart(), newMember(t, "b")
	a.put("k", "a")
	faults := withFaults(b)
	b.mustStart()
	b.put("k", "b")
	must(t, b.db.Flush(bg))
	full := faults.Add(vfs.FaultRule{Op: vfs.OpWrite, Path: "MANIFEST.tmp", Err: syscall.ENOSPC})
	must(t, b.node.Follow(a.addr()))
	eventually(t, "it says why", func() bool { return strings.Contains(b.node.Status().Primary.Error, "keep a copy") })
	eventually(t, "nothing is left", func() bool { return len(b.files(replacedPrefix)) == 0 })
	full.Disable()
	waitFor(t, a, b)
	if n := len(kept(b)); n != 1 {
		t.Errorf("%d copies were kept", n)
	}
}

// What a former primary wrote and nobody received was never part of the group's data,
// so it is not shown once the node is a replica.
func TestFormerPrimaryIsNotRead(t *testing.T) {
	for _, how := range []string{"flag", "command"} {
		t.Run(how, func(t *testing.T) {
			a, b := group(t)
			a.put("k", "1")
			waitFor(t, a, b)
			b.stop()
			a.put("k", "never replicated")
			b.opts.Primary = ""
			b.mustStart()
			b.put("k", "2")
			b.stop() // away for the moment
			if how == "flag" {
				a.stop()
				a.opts.Primary = b.addr()
				a.mustStart()
			} else {
				must(t, a.node.Follow(b.addr()))
			}
			for range 2 {
				if e, err := a.db.Get("k"); !errors.Is(err, engine.ErrLoading) || a.node.Status().Primary.Loaded {
					t.Errorf("it has %q, %v; %+v", e.Value, err, a.node.Status().Primary)
				}
				a.stop()
				a.mustStart()
			}
			b.mustStart()
			waitFor(t, b, a)
			a.wantGet("k", "2")

			// With nothing of its own, it can be read as soon as it is connected.
			must(t, b.node.Follow(a.addr()))
			must(t, a.node.Promote())
			waitFor(t, a, b)
			b.wantGet("k", "2")
			if s := b.node.Status().Primary; s.Copies != 0 || !s.Loaded {
				t.Errorf("%+v", s)
			}
		})
	}
}

// The data directory of a replica was copied, with its identity.
func TestTwinReplicas(t *testing.T) {
	for _, address := range []string{"same", "other"} {
		t.Run(address, func(t *testing.T) { testTwinReplicas(t, address == "same") })
	}
}

func testTwinReplicas(t *testing.T, sameAddress bool) {
	a, b := group(t)
	a.put("k", "1")
	waitFor(t, a, b)
	b.stop()
	twin := newMember(t, "twin")
	twin.disk, b.disk = b.disk.CrashStrict(), b.disk.CrashStrict()
	twin.opts.Primary = a.addr()
	if sameAddress {
		twin.opts.Advertise = b.addr()
	}
	b.mustStart()
	waitFor(t, a, b)
	twin.mustStart()
	eventually(t, "it is refused", func() bool { return strings.Contains(twin.node.Status().Primary.Error, "same identity") })
	before := a.logged("a replica has connected")
	time.Sleep(300 * time.Millisecond)
	if n := a.logged("a replica has connected") - before; n > 0 || b.node.Status().Primary.State != StateFollowing {
		t.Errorf("they take turns: %d new connections", n)
	}

	// It is taken for the same one once the other is gone.
	b.stop()
	waitFor(t, a, twin)
}

// The lag does not start again at zero with the server.
func TestLagSurvivesRestart(t *testing.T) {
	a, b := group(t)
	a.put("k", "1")
	waitFor(t, a, b)
	eventually(t, "it knows that it has everything", func() bool { return b.node.Status().Primary.LagSeconds == 0 })
	a.stop()
	time.Sleep(500 * time.Millisecond)
	for _, change := range []func(){func() { b.stop(); b.mustStart() }, func() { must(t, b.node.Follow("127.0.0.1:1")) }} {
		change()
		if lag := b.node.Status().Primary.LagSeconds; lag < 0.4 {
			t.Errorf("the lag is %.2f s", lag)
		}
	}
}

// Another primary is named just when a copy is being installed.
func TestFollowDuringInstall(t *testing.T) {
	a, b := newMember(t, "a").mustStart(), newMember(t, "b")
	a.put("k", "a")
	followed := make(chan error, 1)
	b.wrap = whenRenamed("MANIFEST", func() {
		if b.node == nil || !b.node.current().installing() {
			return
		}
		go func() { followed <- b.node.Follow("127.0.0.1:1") }()
		time.Sleep(100 * time.Millisecond)
	})
	b.mustStart()
	b.put("k", "b")
	must(t, b.node.Follow(a.addr()))
	select {
	case err := <-followed:
		must(t, err)
	case <-time.After(20 * time.Second):
		t.Fatal("nothing was installed")
	}
	if !b.node.Status().Primary.Loaded {
		t.Error("it is not loaded")
	}
	b.wantGet("k", "a")
}

func (s *state) installing() bool { return s != nil && s.Installing }

// A planned stop loses nothing, however rarely the log is synced.
func TestDrainSyncs(t *testing.T) {
	a, b := newMember(t, "a"), newMember(t, "b")
	a.engine.Sync, a.engine.SyncInterval = engine.SyncInterval, time.Hour
	b.opts.Primary = a.addr()
	a.mustStart()
	b.mustStart()
	eventually(t, "it follows", func() bool { return b.node.Status().Primary.State == StateFollowing })
	a.put("k", "1")
	a.node.Drain()
	b.wantGet("k", "1")
	if a.logged("all replicas have everything") != 1 {
		t.Error("the log does not say so")
	}
}

// After a planned stop one has to know which replica can be promoted, also if some
// were not connected just then.
func TestDrainTellsWhoLacksSomething(t *testing.T) {
	a, b := group(t)
	c := newMember(t, "c")
	c.opts.Primary = a.addr()
	c.mustStart()
	a.put("k", "1")
	waitFor(t, a, b)
	waitFor(t, a, c)
	c.stop()
	eventually(t, "c is gone", func() bool {
		return slices.ContainsFunc(a.node.Status().Replicas, func(r ReplicaStatus) bool { return r.Name == "c" && r.State == StateOffline })
	})
	a.put("k", "2")
	a.node.Drain()
	if log := a.logs.String(); !strings.Contains(log, "complete=[b] incomplete=[c]") {
		t.Errorf("the log does not say who is complete")
	}
}

// A primary whose disk is full can still be read after a restart. It does not take
// writes, because it could not tell them from those before.
func TestPrimaryStartsWithFullDisk(t *testing.T) {
	a, b := group(t)
	a.put("k", "1")
	waitFor(t, a, b)
	a.stop()
	full := withFaults(a).Add(vfs.FaultRule{Op: vfs.OpWrite, Path: stateTemp, Err: syscall.ENOSPC})
	a.mustStart()
	a.wantGet("k", "1")
	if err := a.db.Put("k", nil, 0); !errors.Is(err, engine.ErrReadOnly) || a.db.Health() == nil {
		t.Errorf("a write: %v, health: %v", err, a.db.Health())
	}
	full.Disable()
	a.stop()
	a.mustStart()
	a.put("k", "2")
	waitFor(t, a, b)

	// A replica has nothing to save when nothing has changed.
	b.stop()
	withFaults(b).Add(vfs.FaultRule{Op: vfs.OpWrite, Path: stateTemp, Err: syscall.ENOSPC})
	b.mustStart()
	b.wantGet("k", "2")
}
