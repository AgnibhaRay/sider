package engine

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

// The torture tests run a fixed set of seeds. SIDER_TORTURE_SECONDS makes each
// of them go on with further seeds for about that long; SIDER_TORTURE_SEED
// starts at a given seed, to repeat a failure.
func forSeeds(t *testing.T, short int, run func(t *testing.T, seed int64)) {
	t.Helper()
	number := func(name string) int64 {
		s := os.Getenv(name)
		if s == "" {
			return 0
		}
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return n
	}
	first := max(1, number("SIDER_TORTURE_SEED"))
	seconds := number("SIDER_TORTURE_SECONDS")
	deadline := time.Now().Add(time.Duration(seconds) * time.Second)
	seed := first
	for ; seed < first+int64(short) || time.Now().Before(deadline); seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			hung := time.AfterFunc(5*time.Minute, func() {
				stacks := make([]byte, 1<<20)
				panic(fmt.Sprintf("%s hangs\n%s", t.Name(), stacks[:runtime.Stack(stacks, true)]))
			})
			defer hung.Stop()
			run(t, seed)
		})
		if t.Failed() {
			return
		}
	}
	if seconds > 0 {
		t.Logf("seeds %d to %d", first, seed-1)
	}
}

// A model is what a database should contain, including entries whose expiry has
// passed.
type model map[string]modelEntry

type modelEntry struct {
	value   string
	expires int64
}

func (m model) live(now int64) model {
	live := model{}
	for k, e := range m {
		if !expired(e.expires, now) {
			live[k] = e
		}
	}
	return live
}

func (m model) diff(want model) string {
	for k, w := range want {
		if g, ok := m[k]; !ok || g != w {
			return fmt.Sprintf("key %q: got %.40q expiring %d (present %v), want %.40q expiring %d", k, g.value, g.expires, ok, w.value, w.expires)
		}
	}
	for k, g := range m {
		if _, ok := want[k]; !ok {
			return fmt.Sprintf("unexpected key %q = %.40q", k, g.value)
		}
	}
	return ""
}

func entryOf(e Entry) modelEntry {
	m := modelEntry{value: string(e.Value)}
	if !e.ExpiresAt.IsZero() {
		m.expires = e.ExpiresAt.UnixNano()
	}
	return m
}

const modelKeys = 24

func modelKey(i int) string { return fmt.Sprintf("%c/%02d", 'a'+i%3, i) }

// readModel reads the whole database every way there is, and fails if they
// disagree with each other.
func readModel(db *DB) (model, error) {
	entries, next, err := db.Scan(ScanOptions{})
	if err != nil {
		return nil, err
	}
	if next != "" {
		return nil, fmt.Errorf("unlimited Scan returned cursor %q", next)
	}
	m := model{}
	for i, e := range entries {
		if i > 0 && e.Key <= entries[i-1].Key {
			return nil, fmt.Errorf("Scan returned %q after %q", e.Key, entries[i-1].Key)
		}
		m[e.Key] = entryOf(e)
	}
	keys := slices.Collect(maps.Keys(m))
	for i := range modelKeys {
		keys = append(keys, modelKey(i))
	}
	for _, k := range keys {
		e, err := db.Get(k)
		want, ok := m[k]
		if errors.Is(err, ErrNotFound) && !ok {
			continue
		}
		if err != nil { // including ErrNotFound for a key that Scan has
			return nil, fmt.Errorf("Get(%q), present in Scan %v: %w", k, ok, err)
		}
		if !ok || entryOf(e) != want {
			return nil, fmt.Errorf("Get(%q) = %.40q but Scan has %.40q (present %v)", k, e.Value, want.value, ok)
		}
	}
	if n, err := db.Count(""); err != nil || n != len(m) {
		return nil, fmt.Errorf("Count = %d but Scan found %d: %w", n, len(m), err)
	}
	return m, nil
}

// A mutation is a random write with its expected outcome.
type mutation struct {
	name    string
	next    model // state after it
	want    any
	wantErr error
	run     func(db *DB) (any, error)

	op Op // the same for Run, unless its Kind is 0
}

// apply is what the engine should do for o: change m, which holds no expired
// entries, and fill in the results.
func (m model) apply(o *Op, now int64) {
	old, exists := m[o.Key]
	set := func(key string, e modelEntry) {
		if m[key] = e; expired(e.expires, now) {
			delete(m, key)
		}
	}
	switch o.Kind {
	case OpGet:
		if !exists {
			o.Err = ErrNotFound
			return
		}
		o.Entry = Entry{Key: o.Key, Value: []byte(old.value), ExpiresAt: expiryTime(old.expires)}
	case OpSet:
		if o.ReturnOld && exists {
			o.Entry = Entry{Key: o.Key, Value: []byte(old.value), ExpiresAt: expiryTime(old.expires)}
		}
		c := o.Set
		o.OK = !(c.NX && exists || c.XX && !exists || c.IfEqual != nil && !(exists && old.value == string(*c.IfEqual)))
		if e := (modelEntry{value: string(o.Value)}); o.OK {
			if c.TTL != 0 {
				e.expires = now + int64(c.TTL)
			} else if c.KeepTTL {
				e.expires = old.expires
			}
			set(o.Key, e)
		}
	case OpPutAll:
		for _, p := range o.Pairs {
			set(p.Key, modelEntry{value: string(p.Value)})
		}
	case OpDelete:
		before := len(m)
		for _, k := range o.Keys {
			delete(m, k)
		}
		o.N = int64(before - len(m))
	case OpDeleteIfEqual:
		if o.OK = exists && old.value == string(o.Value); o.OK {
			delete(m, o.Key)
		}
	case OpExpire:
		if o.OK = exists; exists {
			set(o.Key, modelEntry{old.value, o.At.UnixNano()})
		}
	case OpPersist:
		if o.OK = old.expires != 0; exists {
			m[o.Key] = modelEntry{value: old.value}
		}
	case OpIncr:
		n, err := int64(0), error(nil)
		if exists {
			n, err = strconv.ParseInt(old.value, 10, 64)
		}
		if err != nil {
			o.Err = ErrNotInteger
		} else if sum := n + o.Delta; o.Delta != 0 && (o.Delta > 0) != (sum > n) {
			o.Err = ErrOverflow
		} else {
			o.N = sum
			m[o.Key] = modelEntry{strconv.FormatInt(sum, 10), old.expires}
		}
	}
}

func randomValue(rng *rand.Rand) string {
	switch rng.Intn(8) {
	case 0:
		return ""
	case 1:
		b := make([]byte, rng.Intn(3000))
		rng.Read(b)
		return string(b)
	case 2:
		return strconv.FormatInt(math.MaxInt64-int64(rng.Intn(5)), 10)
	case 3:
		return "text"
	}
	return strconv.Itoa(rng.Intn(100))
}

func randomMutation(rng *rand.Rand, cur model, now int64) mutation {
	m := mutation{next: cur.live(now)}
	key, value := modelKey(rng.Intn(modelKeys)), randomValue(rng)
	old, exists := m.next[key]
	put := func(ttl time.Duration, keep bool) {
		e := modelEntry{value: value}
		if ttl > 0 {
			e.expires = now + int64(ttl)
		} else if keep {
			e.expires = old.expires
		}
		if m.next[key] = e; ttl < 0 {
			delete(m.next, key)
		}
	}
	var ttl time.Duration
	switch rng.Intn(8) {
	case 0, 1, 2:
		ttl = time.Duration(1 + rng.Int63n(int64(100*time.Second)))
	case 3:
		ttl = -time.Second
	}
	switch op := rng.Intn(100); {
	case op < 8:
		pairs := []KeyValue{{key, []byte(value)}}
		for range rng.Intn(5) {
			pairs = append(pairs, KeyValue{modelKey(rng.Intn(modelKeys)), []byte(randomValue(rng))})
		}
		for _, p := range pairs {
			m.next[p.Key] = modelEntry{value: string(p.Value)}
		}
		m.name = fmt.Sprintf("PutAll(%d pairs)", len(pairs))
		m.run = func(db *DB) (any, error) { return nil, db.PutAll(pairs) }
		m.op = Op{Kind: OpPutAll, Pairs: pairs}
	case op < 35:
		m.name = fmt.Sprintf("Put(%q, %d bytes, %v)", key, len(value), ttl)
		put(ttl, false)
		m.run = func(db *DB) (any, error) { return nil, db.Put(key, []byte(value), ttl) }
		m.op = Op{Kind: OpSet, Key: key, Value: []byte(value), Set: SetOptions{TTL: ttl}}
	case op < 55:
		opts := SetOptions{TTL: ttl, KeepTTL: rng.Intn(2) == 0}
		ok := true
		switch rng.Intn(4) {
		case 0:
			opts.NX, ok = true, !exists
		case 1:
			opts.XX, ok = true, exists
		case 2:
			expect := []byte(old.value)
			if rng.Intn(3) == 0 {
				expect = []byte("other")
			}
			opts.IfEqual, ok = &expect, exists && old.value == string(expect)
		}
		m.name = fmt.Sprintf("Set(%q, %d bytes, %+v)", key, len(value), opts)
		if ok {
			put(ttl, opts.KeepTTL)
		}
		m.want = ok
		m.run = func(db *DB) (any, error) { return db.Set(key, []byte(value), opts) }
		m.op = Op{Kind: OpSet, Key: key, Value: []byte(value), Set: opts, ReturnOld: rng.Intn(2) == 0}
	case op < 67:
		keys := []string{key}
		for range rng.Intn(4) {
			keys = append(keys, modelKey(rng.Intn(modelKeys)))
		}
		before := len(m.next)
		for _, k := range keys {
			delete(m.next, k)
		}
		m.name, m.want = fmt.Sprintf("Delete(%q)", keys), before-len(m.next)
		m.run = func(db *DB) (any, error) { return db.Delete(keys...) }
		m.op = Op{Kind: OpDelete, Keys: keys}
	case op < 72:
		expect := []byte(old.value)
		if rng.Intn(3) == 0 {
			expect = []byte("other")
		}
		ok := exists && old.value == string(expect)
		if ok {
			delete(m.next, key)
		}
		m.name, m.want = fmt.Sprintf("DeleteIfEqual(%q)", key), ok
		m.run = func(db *DB) (any, error) { return db.DeleteIfEqual(key, expect) }
		m.op = Op{Kind: OpDeleteIfEqual, Key: key, Value: expect}
	case op < 86:
		delta := int64(rng.Intn(21) - 10)
		if rng.Intn(10) == 0 {
			delta = math.MinInt64 + int64(rng.Intn(3))
		}
		var n int64
		var err error
		if exists {
			n, err = strconv.ParseInt(old.value, 10, 64)
		}
		sum := n + delta
		if err != nil {
			m.want, m.wantErr = int64(0), ErrNotInteger
		} else if (delta > 0) != (sum > n) && delta != 0 {
			m.want, m.wantErr = int64(0), ErrOverflow
		} else {
			m.next[key] = modelEntry{strconv.FormatInt(sum, 10), old.expires}
			m.want = sum
		}
		m.name = fmt.Sprintf("IncrBy(%q, %d)", key, delta)
		m.run = func(db *DB) (any, error) { return db.IncrBy(key, delta) }
		m.op = Op{Kind: OpIncr, Key: key, Delta: delta}
	case op < 93:
		at := now + rng.Int63n(int64(100*time.Second)) - int64(10*time.Second)
		if exists {
			old.expires = at
			if m.next[key] = old; at <= now {
				delete(m.next, key)
			}
		}
		m.name, m.want = fmt.Sprintf("Expire(%q, %+d)", key, at-now), exists
		m.run = func(db *DB) (any, error) { return db.Expire(key, time.Unix(0, at)) }
		m.op = Op{Kind: OpExpire, Key: key, At: time.Unix(0, at)}
	case op < 96:
		m.name, m.want = fmt.Sprintf("Persist(%q)", key), exists && old.expires != 0
		if exists {
			m.next[key] = modelEntry{value: old.value}
		}
		m.run = func(db *DB) (any, error) { return db.Persist(key) }
		m.op = Op{Kind: OpPersist, Key: key}
	default:
		prefix := []string{"", "a/", "b/1", key, "zz"}[rng.Intn(5)]
		before := len(m.next)
		maps.DeleteFunc(m.next, func(k string, _ modelEntry) bool { return strings.HasPrefix(k, prefix) })
		m.name, m.want = fmt.Sprintf("ClearPrefix(%q)", prefix), before-len(m.next)
		m.run = func(db *DB) (any, error) { return db.ClearPrefix(prefix) }
	}
	return m
}

// torture drives a database on a simulated disk through random work, faults,
// process deaths and power failures, tracking every state it may be in.
type torture struct {
	t     *testing.T
	rng   *rand.Rand
	clock *testClock
	opts  Options
	disk  *vfs.CrashFS
	ffs   *vfs.FaultFS
	fault *vfs.Fault
	db    *DB

	// states holds the outcome of every write since the last restart, including
	// those that failed: they may still turn up after a crash, but only until a
	// later one succeeds.
	states  []model
	acked   int // the state readers must see
	durable int // the oldest state a power failure may leave

	checkpoints map[string]model // nil for one that failed
	copies      int
	log         []string
}

func newTorture(t *testing.T, seed int64, mode SyncMode) *torture {
	rng := rand.New(rand.NewSource(seed))
	h := &torture{
		t: t, rng: rng, clock: newTestClock(), disk: vfs.NewCrashFS(),
		states: []model{{}}, checkpoints: map[string]model{},
	}
	h.opts = Options{
		Dir: "db/data", WALPath: "wal/log/sider.wal", Sync: mode, SyncInterval: time.Millisecond,
		MemtableBytes: 500 + rng.Int63n(4000), Now: h.clock.Now, Logger: quiet,
	}
	if rng.Intn(3) == 0 {
		h.opts.MemtableEntries = 1 + rng.Intn(8)
	}
	switch rng.Intn(3) {
	case 0:
		h.opts.CacheBytes = -1
	case 1:
		h.opts.CacheBytes = 1 + rng.Int63n(20000) // full all the time
	}
	h.mount()
	return h
}

func (h *torture) mount() {
	h.ffs = vfs.NewFaultFS(h.disk)
	h.fault = nil
	h.opts.FS = h.ffs
}

func (h *torture) logf(format string, args ...any) {
	h.log = append(h.log, fmt.Sprintf(format, args...))
}

func (h *torture) fatalf(format string, args ...any) {
	h.t.Helper()
	log := h.log[max(0, len(h.log)-40):]
	h.t.Fatalf("%s\nhistory:\n  %s", fmt.Sprintf(format, args...), strings.Join(log, "\n  "))
}

func (h *torture) now() int64 { return h.clock.Now().UnixNano() }

func (h *torture) faultActive() bool { return h.fault != nil && h.fault.Fired() > 0 }

// excused reports whether err can be explained by what was done to the disk.
func (h *torture) excused(err error) bool {
	if h.disk.Crashed() {
		return true
	}
	if !h.faultActive() {
		return false
	}
	return errors.Is(err, vfs.ErrInjected) || errors.Is(err, syscall.ENOSPC)
}

func (h *torture) write() {
	m := randomMutation(h.rng, h.states[h.acked], h.now())
	h.logf("%s", m.name)
	h.states = append(h.states, m.next)
	got, err := m.run(h.db)
	switch {
	case m.wantErr != nil && errors.Is(err, m.wantErr) || m.wantErr == nil && err == nil:
		if got != m.want {
			h.fatalf("%s = %v, want %v", m.name, got, m.want)
		}
		if m.next.diff(h.states[h.acked].live(h.now())) == "" {
			// Nothing may have been written, so an earlier failed write can
			// still be the last thing in the WAL.
			h.states = h.states[:len(h.states)-1]
			return
		}
		h.acked = len(h.states) - 1
		if h.opts.Sync == SyncAlways {
			h.durable = h.acked
		}
	case h.excused(err):
		h.logf("  failed: %v", err)
	default:
		h.fatalf("%s: %v, want error %v", m.name, err, m.wantErr)
	}
}

// batch does several writes and reads with one call.
func (h *torture) batch() {
	now := h.now()
	acked := h.states[h.acked].live(now)
	var ops []Op
	for state := maps.Clone(acked); len(ops) == 0 || h.rng.Intn(8) > 0; {
		op := Op{Kind: OpGet, Key: modelKey(h.rng.Intn(modelKeys))}
		if h.rng.Intn(4) > 0 {
			op = randomMutation(h.rng, state, now).op
		}
		if op.Kind == 0 {
			continue // ClearPrefix cannot be in a batch
		}
		ops = append(ops, op)
		state.apply(&op, now)
	}
	h.logf("batch: %+v", ops)
	for done := 0; done < len(ops); {
		n := h.db.Run(ops[done:])
		if n < 1 || n > len(ops)-done {
			h.fatalf("Run did %d of %d", n, len(ops)-done)
		}
		done += n
	}

	// A disk that cannot be read makes single operations fail. One that cannot be
	// written makes all writes fail, which may then still turn up after a crash.
	var failure error
	writes, failed := 0, 0
	for _, o := range ops {
		bad := o.Err != nil && h.excused(o.Err)
		if o.Kind != OpGet {
			writes++
			if bad {
				failed++
			}
		}
		if bad {
			failure = o.Err
		}
	}
	h.logf("  %d of %d writes failed: %v", failed, writes, failure)
	nothing := writes > 0 && failed == writes
	state := maps.Clone(acked)
	changed := false
	for i, got := range ops {
		want := Op{
			Kind: got.Kind, Key: got.Key, Keys: got.Keys, Pairs: got.Pairs, Value: got.Value,
			Set: got.Set, ReturnOld: got.ReturnOld, At: got.At, Delta: got.Delta,
		}
		bad := got.Err != nil && h.excused(got.Err)
		if bad && (!nothing || !errors.Is(got.Err, ErrStorage)) {
			continue // the second is one that could not read what it needed
		}
		next := maps.Clone(state)
		next.apply(&want, now)
		if got.Kind == OpGet && nothing {
			want.Entry, want.Err = Entry{}, nil
			acked.apply(&want, now)
		}
		if !bad && (got.OK != want.OK || got.N != want.N || !errors.Is(got.Err, want.Err) ||
			got.Entry.Key != want.Entry.Key || entryOf(got.Entry) != entryOf(want.Entry)) {
			h.fatalf("operation %d of the batch: got %+v, want %+v", i, got, want)
		}
		if next.diff(state) != "" {
			h.states = append(h.states, next)
			changed = true
		}
		state = next
	}
	if changed && !nothing {
		h.acked = len(h.states) - 1
		if h.opts.Sync == SyncAlways {
			h.durable = h.acked
		}
	}
}

// synced records the result of an operation that makes everything durable.
func (h *torture) synced(name string, err error) bool {
	h.logf("%s: %v", name, err)
	if err == nil {
		h.durable = h.acked
	} else if !h.excused(err) {
		h.fatalf("%s: %v", name, err)
	}
	return err == nil
}

func (h *torture) flush()   { h.synced("Flush", h.db.Flush(bg)) }
func (h *torture) compact() { h.synced("Compact", h.db.Compact(bg)) }

// mergeSome merges a random run of tables. Left to itself the engine merges
// tables this small all together, and never has to keep a tombstone.
func (h *torture) mergeSome() {
	h.db.compactSem <- struct{}{}
	defer func() { <-h.db.compactSem }()
	n := len(h.db.state.Load().tables.tables)
	if n < 2 {
		return
	}
	lo := h.rng.Intn(n - 1)
	hi := lo + 2 + h.rng.Intn(n-lo-1)
	err := h.db.mergeTables(bg, h.db.state.Load().tables.tables[lo:hi], lo == 0)
	h.logf("merge tables %d to %d of %d: %v", lo, hi, n, err)
	if err != nil && !h.excused(err) {
		h.fatalf("merge: %v", err)
	}
}

func (h *torture) checkpoint() {
	h.copies++
	dir := fmt.Sprintf("copies/%d", h.copies)
	if h.synced("Checkpoint", h.db.Checkpoint(bg, dir)) {
		h.checkpoints[dir] = h.states[h.acked]
	} else {
		h.checkpoints[dir] = nil
	}
}

// step does one random thing.
func (h *torture) step() {
	switch n := h.rng.Intn(100); {
	case n < 60:
		h.write()
	case n < 80:
		h.batch()
	case n < 88:
		h.clock.advance(time.Duration(h.rng.Intn(20)) * time.Second)
	case n < 92:
		h.flush()
	case n < 93:
		h.compact()
	case n < 96:
		h.mergeSome()
	case n < 97:
		h.checkpoint()
	case n < 98:
		h.reopen()
	default:
		h.check()
	}
}

// check compares what readers see with the acknowledged state.
func (h *torture) check() {
	h.t.Helper()
	got, err := readModel(h.db)
	if err != nil {
		if h.excused(err) && !errors.Is(err, ErrCorrupt) {
			return
		}
		h.fatalf("read: %v", err)
	}
	if diff := got.diff(h.states[h.acked].live(h.now())); diff != "" {
		h.fatalf("wrong contents: %s", diff)
	}
}

func (h *torture) reopen() {
	err := h.db.Close()
	h.logf("Close: %v", err)
	if err != nil && !h.excused(err) {
		h.fatalf("Close: %v", err)
	}
	if err == nil {
		h.durable = h.acked
	}
	if h.disk.Crashed() {
		return
	}
	h.open(h.acked)
}

// open opens the database, which may hold any state from the given one on.
func (h *torture) open(oldest int) {
	h.t.Helper()
	db, err := Open(h.opts)
	if err != nil {
		h.logf("Open: %v", err)
		if !h.excused(err) || errors.Is(err, ErrCorrupt) {
			h.fatalf("Open: %v", err)
		}
		if h.disk.Crashed() {
			return
		}
		h.fault.Disable()
		h.fault = nil
		if db, err = Open(h.opts); err != nil {
			h.logf("Open after the fault: %v", err)
			if !h.disk.Crashed() {
				h.fatalf("Open once the fault is gone: %v", err)
			}
			return
		}
	}
	h.db = db
	got, err := readModel(db)
	if err != nil {
		if h.excused(err) && !errors.Is(err, ErrCorrupt) {
			if h.disk.Crashed() {
				return
			}
			h.mustClose()
			h.mount()
			h.open(oldest)
			return
		}
		h.fatalf("read after Open: %v", err)
	}
	h.identify(got, oldest)
}

func (h *torture) mustClose() {
	if err := h.db.Close(); err != nil && !h.disk.Crashed() && !errors.Is(err, vfs.ErrInjected) && !errors.Is(err, syscall.ENOSPC) {
		h.fatalf("Close: %v", err)
	}
}

// identify finds the state a restart has led to and makes it the only one.
func (h *torture) identify(got model, oldest int) {
	h.t.Helper()
	for i := len(h.states) - 1; i >= oldest; i-- {
		if got.diff(h.states[i].live(h.now())) == "" {
			h.logf("opened with state %d of %d..%d", i, oldest, len(h.states)-1)
			h.states, h.acked, h.durable = []model{h.states[i]}, 0, 0
			return
		}
	}
	h.fatalf("the database holds none of the %d states possible after the crash; compared to the last acknowledged: %s",
		len(h.states)-oldest, got.diff(h.states[h.acked].live(h.now())))
}

// powerLoss replaces the disk with what a reboot finds, and works out from a
// copy which state that is.
func (h *torture) powerLoss(rng *rand.Rand) {
	h.t.Helper()
	h.logf("power failure after %d operations", h.disk.Ops())
	image := h.disk.CrashStrict
	if rng != nil {
		image = func() *vfs.CrashFS { return h.disk.Crash(rng) }
	}
	h.disk = image()
	if h.db != nil {
		h.db.Close()
	}
	reboot := h.disk
	h.disk = reboot.CrashStrict()
	h.mount()
	h.open(h.durable)
	for dir, want := range h.checkpoints {
		h.checkCheckpoint(dir, want)
	}
	h.checkpoints = map[string]model{}
	h.mustClose()
	h.disk = reboot.CrashStrict()
	h.mount()
	h.db = nil
}

// checkCheckpoint opens a copy of the database. want is nil if making it
// failed, and then all that matters is that it is not mistaken for a good one.
func (h *torture) checkCheckpoint(dir string, want model) {
	h.t.Helper()
	db, err := Open(Options{Dir: dir, FS: h.opts.FS, Now: h.clock.Now, Logger: quiet})
	if err == nil {
		defer db.Close()
	}
	if want == nil {
		return
	}
	if err != nil {
		h.fatalf("open checkpoint %s: %v", dir, err)
	}
	got, err := readModel(db)
	if err != nil {
		h.fatalf("read checkpoint %s: %v", dir, err)
	}
	if diff := got.diff(want.live(h.now())); diff != "" {
		h.fatalf("checkpoint %s: %s", dir, diff)
	}
}

// processDeath is a kill: nothing written is lost, whatever the sync mode.
func (h *torture) processDeath() {
	h.logf("process killed after %d operations", h.disk.Ops())
	next := h.disk.Restart()
	h.db.Close()
	h.db = nil
	h.disk = next
	h.mount()
}

// Every operation the workload performs is a crash point. At each, the disk is
// left in its strictest and in several random states. Recovery from each of
// those is interrupted too.
func TestTortureCrashEnumeration(t *testing.T) {
	workload := func(h *torture) {
		h.open(0)
		for i := 0; i < 55 && !h.disk.Crashed(); i++ {
			switch i {
			case 12, 25, 45:
				h.flush()
			case 20, 40:
				h.compact()
			case 30:
				h.reopen()
			case 35:
				h.checkpoint()
			case 5, 15, 22, 28, 38, 48:
				h.clock.advance(15 * time.Second)
			default:
				h.write()
			}
		}
		if !h.disk.Crashed() {
			h.reopen()
		}
	}
	forSeeds(t, 2, func(t *testing.T, seed int64) {
		for _, mode := range []SyncMode{SyncAlways, SyncNever} {
			full := newTorture(t, seed, mode)
			workload(full)
			total := full.disk.Ops() + 5 // it varies a little with the scheduling
			must(t, full.db.Close())
			for n := int64(1); n <= total; n++ {
				rng := rand.New(rand.NewSource(seed<<32 + n))
				h := newTorture(t, seed, mode)
				h.logf("mode %d, crash at operation %d", mode, n)
				h.disk.SetCrashPoint(n)
				workload(h)
				if !h.disk.Crashed() {
					h.powerLossDuringRecovery(rng, nil)
					continue
				}
				// Each variant starts over from the same crash.
				base := *h
				for variant := range 4 {
					h := base
					h.states = slices.Clone(base.states)
					h.checkpoints = maps.Clone(base.checkpoints)
					h.log = slices.Clone(base.log)
					h.db = nil
					if variant == 0 {
						h.powerLossDuringRecovery(rng, nil)
					} else {
						h.powerLossDuringRecovery(rng, rng)
					}
				}
				if base.db != nil {
					base.db.Close()
				}
				// If only the process died, the next one finds everything, and
				// what it goes on to acknowledge must be as durable as ever.
				h = &base
				h.logf("only the process was killed")
				h.disk = base.disk.Restart()
				h.mount()
				h.open(h.acked)
				for range 4 {
					h.write()
				}
				h.powerLoss(nil)
				h.open(0)
				h.keepsWorking()
			}
		}
	})
}

// powerLossDuringRecovery recovers from a crash, crashing again on the way,
// and then uses the database.
func (h *torture) powerLossDuringRecovery(rng, crash *rand.Rand) {
	h.t.Helper()
	h.rng = rng
	h.powerLoss(crash)
	for range 2 {
		h.disk.SetCrashPoint(1 + rng.Int63n(25))
		h.open(0)
		if h.db != nil && !h.disk.Crashed() {
			h.db.Flush(bg)
		}
		h.powerLoss(rng)
	}
	h.open(0)
	h.keepsWorking()
}

func (h *torture) keepsWorking() {
	h.t.Helper()
	for range 8 {
		h.write()
	}
	h.check()
	h.compact()
	h.write()
	h.reopen()
	h.check()
	h.mustClose()
}

// Long chains of random work ended by random crashes, sometimes with a fault
// before it, with every restart checked against what may have survived.
func TestTortureCrashChain(t *testing.T) {
	forSeeds(t, 60, func(t *testing.T, seed int64) {
		h := newTorture(t, seed, SyncMode(seed%3))
		for range 8 {
			h.db = nil
			h.disk.SetCrashPoint(h.disk.Ops() + 1 + h.rng.Int63n(400))
			for h.db == nil && !h.disk.Crashed() {
				h.open(h.acked)
			}
			for i := 0; i < 150 && !h.disk.Crashed(); i++ {
				if h.rng.Intn(25) == 0 {
					h.faults()
				}
				if !h.disk.Crashed() {
					h.step()
				}
			}
			if h.rng.Intn(3) == 0 && h.db != nil {
				h.processDeath()
				h.disk.SetCrashPoint(1 + h.rng.Int63n(20))
				h.open(h.acked)
				if h.db == nil {
					h.powerLoss(h.rng)
					continue
				}
			}
			if h.rng.Intn(4) == 0 {
				h.powerLoss(nil)
			} else {
				h.powerLoss(h.rng)
			}
		}
		h.open(0)
		h.keepsWorking()
	})
}

// Some operations of a batch cannot read what they need, and then the power goes
// while the others are written.
func TestTortureBatchUnreadable(t *testing.T) {
	forSeeds(t, 200, func(t *testing.T, seed int64) {
		h := newTorture(t, seed, SyncMode(seed%3))
		h.open(0)
		for range 25 {
			h.write()
		}
		h.flush()
		h.fault = h.ffs.Add(vfs.FaultRule{Op: vfs.OpRead, Path: "*.sst"})
		h.disk.SetCrashPoint(h.disk.Ops() + 1 + h.rng.Int63n(4))
		for i := 0; i < 5 && !h.disk.Crashed(); i++ {
			h.batch()
		}
		h.powerLoss(h.rng)
	})
}

func randomFault(rng *rand.Rand) vfs.FaultRule {
	ops := []vfs.FaultOp{
		vfs.OpOpen, vfs.OpRead, vfs.OpWrite, vfs.OpWrite, vfs.OpSync, vfs.OpSync, vfs.OpSyncDir,
		vfs.OpTruncate, vfs.OpRename, vfs.OpRemove, vfs.OpLink,
	}
	r := vfs.FaultRule{Op: ops[rng.Intn(len(ops))], After: rng.Intn(3) == 0, Nth: rng.Intn(4)}
	if r.Op != vfs.OpSyncDir {
		r.Path = []string{"", "sider.wal.*", "*.sst", "MANIFEST*"}[rng.Intn(4)]
	}
	if r.Op == vfs.OpWrite && !r.After {
		r.ShortWrite = rng.Intn(200)
	}
	return r
}

// faults does some work with a fault in place, then removes it and checks that
// the database is as good as the contract promises.
func (h *torture) faults() {
	rule := randomFault(h.rng)
	h.logf("fault %+v", rule)
	h.fault = h.ffs.Add(rule)
	for i := 0; i < 1+h.rng.Intn(12) && !h.disk.Crashed(); i++ {
		h.step()
		if h.db == nil {
			return
		}
	}
	if h.disk.Crashed() || h.fault == nil { // reopening has removed it
		return
	}
	h.fault.Disable()
	h.logf("fault removed, fired %d times", h.fault.Fired())
	// The interval syncer may have run into it, but not have said so yet.
	h.db.wal.mu.Lock()
	lost := h.db.wal.lost
	h.db.wal.mu.Unlock()
	if lost != nil {
		eventually(h.t, "a failed sync stopped writes", func() bool { return h.db.failure() != nil })
	}
	h.check()
	health := h.db.Health()
	if h.disk.Crashed() {
		return
	}
	if errors.Is(health, ErrReadOnly) {
		if rule.Op == vfs.OpRead || rule.Op == vfs.OpLink || rule.Op == vfs.OpOpen && !rule.After {
			h.fatalf("a failing %s made the database read-only: %v", rule.Op, health)
		}
		if err := h.db.Put("x", nil, 0); !errors.Is(err, ErrReadOnly) {
			h.fatalf("Put on a read-only database: %v", err)
		}
		h.check()
		if h.rng.Intn(2) == 0 {
			h.reopen()
		} else {
			h.processDeath()
			h.open(h.acked)
		}
		if h.db == nil || h.disk.Crashed() {
			return
		}
	}
	// It must come back by itself, if after one more backoff.
	deadline := time.Now().Add(20 * time.Second)
	for {
		err := h.db.Flush(bg)
		h.logf("Flush after the fault: %v", err)
		if err == nil {
			h.durable = h.acked
			break
		}
		if h.disk.Crashed() {
			return
		}
		if time.Now().After(deadline) {
			h.fatalf("still failing after the fault is gone: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	h.fault = nil
	h.check()
	h.write()
}

// The same without crashes, so that what a fault leaves behind lives longer.
func TestTortureFaults(t *testing.T) {
	forSeeds(t, 60, func(t *testing.T, seed int64) {
		h := newTorture(t, seed, SyncMode(seed%3))
		h.open(0)
		for range 12 {
			for range h.rng.Intn(20) {
				h.step()
			}
			h.faults()
		}
		h.reopen()
		h.powerLoss(h.rng)
		h.open(0)
		h.keepsWorking()
	})
}

// Thousands of random operations against the model, with every return value and
// every way of reading compared.
func TestTortureModel(t *testing.T) {
	forSeeds(t, 6, func(t *testing.T, seed int64) {
		h := newTorture(t, seed, SyncMode(seed%3))
		h.open(0)
		tables := 0
		for range 3000 {
			h.step()
			h.checkScan()
			tables = max(tables, h.db.Stats().Tables)
		}
		if s := h.db.Stats(); tables == 0 || s.LastSequence == 0 {
			t.Errorf("tables were never used: %+v", s)
		}
		for dir, want := range h.checkpoints {
			h.checkCheckpoint(dir, want)
		}
		h.check()
		h.mustClose()
	})
}

func (h *torture) checkScan() {
	live := h.states[h.acked].live(h.now())
	opts := ScanOptions{
		Prefix: []string{"", "", "a", "b/", "c/1", "zz"}[h.rng.Intn(6)],
		Limit:  h.rng.Intn(6), KeysOnly: h.rng.Intn(4) == 0,
	}
	if h.rng.Intn(2) == 0 {
		opts.After = modelKey(h.rng.Intn(modelKeys + 1))
	}
	var want []string
	for _, k := range slices.Sorted(maps.Keys(live)) {
		if strings.HasPrefix(k, opts.Prefix) && k > opts.After {
			want = append(want, k)
		}
	}
	if opts.After == "" {
		if n, err := h.db.Count(opts.Prefix); err != nil || n != len(want) {
			h.fatalf("Count(%q) = %d, %v; want %d", opts.Prefix, n, err, len(want))
		}
	}
	for {
		page, next, err := h.db.Scan(opts)
		if err != nil {
			h.fatalf("Scan(%+v): %v", opts, err)
		}
		n := len(want)
		if opts.Limit > 0 {
			n = min(n, opts.Limit)
		}
		if len(page) != n {
			h.fatalf("Scan(%+v) returned %d entries, want %d", opts, len(page), n)
		}
		for i, e := range page {
			expect := live[want[i]]
			if opts.KeysOnly {
				expect.value = ""
			}
			if e.Key != want[i] || entryOf(e) != expect {
				h.fatalf("Scan(%+v) entry %d is %q = %.40q, want %q = %.40q", opts, i, e.Key, e.Value, want[i], expect.value)
			}
		}
		want = want[n:]
		if (next == "") != (len(want) == 0) {
			h.fatalf("Scan(%+v) cursor %q with %d keys left", opts, next, len(want))
		}
		if next == "" {
			return
		}
		opts.After = next
	}
}

// A ClearPrefix too large for one record may be cut short by a crash, but each
// key is there or not, and once acknowledged none is.
func TestTortureClearSpansRecords(t *testing.T) {
	const keys = 24
	name := func(i int) string { return fmt.Sprintf("p%02d%s", i, strings.Repeat("k", 60<<10)) }
	setup := func() (*vfs.CrashFS, Options) {
		c := vfs.NewCrashFS()
		opts := Options{Dir: "db", FS: c, Logger: quiet}
		db := mustOpen(t, opts)
		for i := range keys {
			mustPut(t, db, name(i), "v")
		}
		mustPut(t, db, "q", "stays")
		must(t, db.Close())
		return c, opts
	}
	partial := false
	for n := int64(1); ; n++ {
		c, opts := setup()
		c.SetCrashPoint(c.Ops() + n)
		cleared := -1
		if db, err := Open(opts); err == nil {
			if n, err := db.ClearPrefix("p"); err == nil {
				cleared = n
			}
			db.Close()
		}
		if cleared >= 0 && cleared != keys {
			t.Fatalf("cleared %d keys, want %d", cleared, keys)
		}
		for seed := range int64(3) {
			opts.FS = c.Crash(rand.New(rand.NewSource(n*100 + seed)))
			db := mustOpen(t, opts)
			got := dump(t, db)
			if got["q"] != "stays" {
				t.Fatalf("crash at %d seed %d: lost a key without the prefix", n, seed)
			}
			left := len(got) - 1
			for i := keys - left; i < keys; i++ {
				if got[name(i)] != "v" {
					t.Fatalf("crash at %d seed %d: %d keys left but not the last ones", n, seed, left)
				}
			}
			if cleared >= 0 && left != 0 {
				t.Fatalf("crash at %d seed %d: %d keys came back", n, seed, left)
			}
			partial = partial || left > 0 && left < keys
			must(t, db.Close())
		}
		if cleared >= 0 {
			break
		}
	}
	if !partial {
		t.Error("the clear was never seen half done, so this tested nothing")
	}
}

// Overlapping writers of every kind, with readers, compactions, checkpoints,
// scans and finally Close running against them.
func TestTortureConcurrent(t *testing.T) {
	forSeeds(t, 4, func(t *testing.T, seed int64) {
		opts := Options{Dir: t.TempDir(), MemtableBytes: 6 << 10, Sync: SyncMode(seed % 3), Logger: quiet}
		db := mustOpen(t, opts)
		var g group
		stop := make(chan struct{})
		stopped := func() bool {
			select {
			case <-stop:
				return true
			default:
				return false
			}
		}
		// ok reports whether to go on.
		ok := func(what string, err error) bool {
			if err != nil && !errors.Is(err, ErrClosed) {
				t.Errorf("%s: %v", what, err)
			}
			return err == nil
		}
		num := func(e Entry) int64 {
			n, err := strconv.ParseInt(strings.TrimRight(string(e.Value), " "), 10, 64)
			if err != nil {
				t.Errorf("%q = %q", e.Key, e.Value)
			}
			return n
		}
		padding := strings.Repeat(" ", 100)

		// Versions of a key only go up, and an acknowledged one is visible.
		const versioned = 4
		var acked [versioned]atomic.Int64
		versionKey := func(k int) string { return fmt.Sprint("version/", k) }
		for k := range versioned {
			g.run(func() {
				for i := int64(1); !stopped(); i++ {
					if !ok("Put", db.Put(versionKey(k), []byte(strconv.FormatInt(i, 10)+padding), 0)) {
						return
					}
					acked[k].Store(i)
				}
			})
		}
		reader := func(read func(k int) (int64, error)) {
			g.run(func() {
				var last [versioned]int64
				for i := 0; !stopped(); i++ {
					k := i % versioned
					least := max(last[k], acked[k].Load())
					n, err := read(k)
					if errors.Is(err, ErrNotFound) && least == 0 {
						continue
					}
					if !ok("read", err) {
						return
					}
					if n < least {
						t.Errorf("%s went from %d back to %d", versionKey(k), least, n)
						return
					}
					last[k] = n
				}
			})
		}
		for range 2 {
			reader(func(k int) (int64, error) {
				e, err := db.Get(versionKey(k))
				if err != nil {
					return 0, err
				}
				return num(e), nil
			})
		}
		reader(func(k int) (int64, error) {
			page, _, err := db.Scan(ScanOptions{Prefix: versionKey(k), Limit: 1})
			if err != nil || len(page) == 0 {
				return 0, errors.Join(err, ErrNotFound)
			}
			return num(page[0]), nil
		})

		// z is written before a, so a snapshot never has a newer a than z, and
		// they are at most one apart.
		g.run(func() {
			for i := 1; !stopped(); i++ {
				value := []byte(strconv.Itoa(i) + padding)
				if !ok("Put", db.Put("pair/z", value, 0)) || !ok("Put", db.Put("pair/a", value, 0)) {
					return
				}
			}
		})
		checkPair := func(db *DB) bool {
			page, _, err := db.Scan(ScanOptions{Prefix: "pair/"})
			if !ok("Scan", err) {
				return false
			}
			var a, z int64
			for _, e := range page {
				if e.Key == "pair/a" {
					a = num(e)
				} else {
					z = num(e)
				}
			}
			if z != a && z != a+1 {
				t.Errorf("not a point in time: z is %d and a is %d", z, a)
				return false
			}
			return true
		}
		g.run(func() {
			for !stopped() && checkPair(db) {
			}
		})

		// Both keys are deleted at once, so the second is never seen alone.
		g.run(func() {
			for !stopped() {
				if !ok("Put", db.Put("both/1", nil, 0)) || !ok("Put", db.Put("both/2", nil, 0)) {
					return
				}
				if n, err := db.Delete("both/1", "both/2"); !ok("Delete", err) || n != 2 {
					if err == nil {
						t.Errorf("Delete = %d", n)
					}
					return
				}
			}
		})
		g.run(func() {
			for !stopped() {
				page, _, err := db.Scan(ScanOptions{Prefix: "both/"})
				if !ok("Scan", err) {
					return
				}
				if len(page) == 1 && page[0].Key == "both/2" {
					t.Error("saw half of a Delete")
					return
				}
			}
		})

		// Increments are neither lost nor repeated, across keys and writers.
		var total [2]atomic.Int64
		for w := range 6 {
			g.run(func() {
				var last [2]int64
				for i := 0; !stopped(); i++ {
					k := (w + i) % 2
					n, err := db.IncrBy(fmt.Sprint("counter/", k), 1)
					if !ok("IncrBy", err) {
						return
					}
					total[k].Add(1)
					if n <= last[k] {
						t.Errorf("counter went from %d to %d", last[k], n)
						return
					}
					last[k] = n
				}
			})
		}

		// A lock made of SET NX and DELIFEQ has one holder at a time.
		var holders, rounds atomic.Int64
		for w := range 4 {
			g.run(func() {
				me := []byte(fmt.Sprint("holder ", w))
				for !stopped() {
					won, err := db.Set("lock", me, SetOptions{NX: true, TTL: time.Hour})
					if !ok("Set", err) {
						return
					}
					if !won {
						continue
					}
					if n := holders.Add(1); n != 1 {
						t.Errorf("%d holders of the lock", n)
					}
					rounds.Add(1)
					holders.Add(-1)
					released, err := db.DeleteIfEqual("lock", me)
					if !ok("DeleteIfEqual", err) {
						return
					}
					if !released {
						t.Error("the lock was lost while held")
						return
					}
				}
			})
		}

		g.run(func() {
			for !stopped() {
				if !ok("Compact", db.Compact(bg)) {
					return
				}
			}
		})
		copies := t.TempDir()
		g.run(func() {
			for i := 0; i < 5 && !stopped(); i++ {
				var least [versioned]int64
				for k := range least {
					least[k] = acked[k].Load()
				}
				dir := filepath.Join(copies, fmt.Sprint(i))
				if !ok("Checkpoint", db.Checkpoint(bg, dir)) {
					return
				}
				c, err := Open(Options{Dir: dir, Logger: quiet})
				if err != nil {
					t.Errorf("open checkpoint: %v", err)
					return
				}
				checkPair(c)
				for k, n := range least {
					e, err := c.Get(versionKey(k))
					if n > 0 && (err != nil || num(e) < n) {
						t.Errorf("checkpoint has %.10q, %v for %s, acknowledged at %d", e.Value, err, versionKey(k), n)
					}
				}
				c.Close()
			}
		})

		time.Sleep(200*time.Millisecond + time.Duration(seed%7)*10*time.Millisecond)
		eventually(t, "every kind of write got through", func() bool {
			return rounds.Load() > 0 && total[0].Load() > 0 && total[1].Load() > 0
		})
		// Close cuts everything off mid-flight.
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
		close(stop)
		g.Wait()
		db = mustOpen(t, opts)
		for k := range total {
			e, err := db.Get(fmt.Sprint("counter/", k))
			if err != nil || num(e) != total[k].Load() {
				t.Errorf("counter %d is %q, %v after %d increments", k, e.Value, err, total[k].Load())
			}
		}
		for k := range acked {
			e, err := db.Get(versionKey(k))
			if n := acked[k].Load(); n > 0 && (err != nil || num(e) != n) {
				t.Errorf("%s is %.10q, %v; %d was the last acknowledged", versionKey(k), e.Value, err, n)
			}
		}
		checkPair(db)
	})
}

// Many contenders for each key at once: exactly one SET NX may win.
func TestTortureNXSingleWinner(t *testing.T) {
	db := mustOpen(t, Options{Dir: "db", FS: vfs.NewCrashFS(), MemtableBytes: 2 << 10})
	for round := range 300 {
		key := fmt.Sprint("job/", round%50)
		var winners atomic.Int32
		var g group
		start := make(chan struct{})
		for w := range 8 {
			g.run(func() {
				<-start
				won, err := db.Set(key, []byte(strconv.Itoa(w)), SetOptions{NX: true})
				if err != nil {
					t.Error(err)
				}
				if won {
					winners.Add(1)
				}
			})
		}
		close(start)
		g.Wait()
		if n := winners.Load(); n != 1 {
			t.Fatalf("round %d: %d winners", round, n)
		}
		if n, err := db.Delete(key); n != 1 || err != nil {
			t.Fatalf("round %d: Delete = %d, %v", round, n, err)
		}
	}
}

// killOp is operation i of the kill test, applied to the database if db is not
// nil, and to the expected contents otherwise.
func killOp(db *DB, m map[string]string, i int) error {
	key := func(i int) string { return fmt.Sprintf("r%08d", i) }
	value := strings.Repeat(strconv.Itoa(i)+".", 20)
	switch {
	case i%10 == 3:
		if db != nil {
			n, err := db.IncrBy("counter", 1)
			if err == nil && n != int64(i/10+1) {
				err = fmt.Errorf("counter is %d at operation %d", n, i)
			}
			return err
		}
		m["counter"] = strconv.Itoa(i/10 + 1)
	case i%10 == 7:
		if db != nil {
			_, err := db.Delete(key(i-1), key(i-30), "latest")
			return err
		}
		delete(m, key(i-1))
		delete(m, key(i-30))
		delete(m, "latest")
	case i%200 == 150:
		if db != nil {
			_, err := db.ClearPrefix("r")
			return err
		}
		maps.DeleteFunc(m, func(k, _ string) bool { return strings.HasPrefix(k, "r") })
	case i%10 == 5:
		if db != nil {
			return db.Put("latest", []byte(value), 0)
		}
		m["latest"] = value
	default:
		if db != nil {
			return db.Put(key(i), []byte(value), 0)
		}
		m[key(i)] = value
	}
	return nil
}

// killChild performs operations from a given one on until it is killed,
// writing the number of each to stdout once it is acknowledged.
func killChild(spec string) error {
	var mode SyncMode
	var first int
	var dir string
	if _, err := fmt.Sscanf(spec, "%d %d %q", &mode, &first, &dir); err != nil {
		return err
	}
	db, err := Open(Options{Dir: dir, Sync: mode, SyncInterval: time.Millisecond, MemtableBytes: 8 << 10, Logger: quiet})
	if err != nil {
		return err
	}
	for i := first; ; i++ {
		if err := killOp(db, nil, i); err != nil {
			return fmt.Errorf("operation %d: %w", i, err)
		}
		var ack [8]byte
		binary.LittleEndian.PutUint64(ack[:], uint64(i))
		if _, err := os.Stdout.Write(ack[:]); err != nil {
			return err
		}
	}
}

// A real process on the real filesystem, killed with SIGKILL again and again.
// In every sync mode no acknowledged write may be lost.
func TestTortureKill(t *testing.T) {
	const env = "SIDER_TORTURE_KILL"
	if spec := os.Getenv(env); spec != "" {
		fmt.Fprintln(os.Stderr, killChild(spec))
		os.Exit(3)
	}
	dir := t.TempDir()
	want := map[string]string{} // after the first done operations
	done := 0
	forSeeds(t, 24, func(t *testing.T, seed int64) {
		rng := rand.New(rand.NewSource(seed))
		cmd := exec.Command(os.Args[0], "-test.run=^TestTortureKill$")
		cmd.Env = append(os.Environ(), fmt.Sprintf("%s=%d %d %q", env, seed%3, done, dir))
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.StdoutPipe()
		must(t, err)
		must(t, cmd.Start())
		delay := time.Duration(rng.Int63n(int64(60 * time.Millisecond)))
		acks := bufio.NewReader(out)
		if seed%4 != 0 {
			acks.Peek(1) // so that it is working, not starting, when it dies
		}
		kill := time.AfterFunc(delay, func() { cmd.Process.Kill() })
		defer kill.Stop()
		acked := done
		for {
			var ack [8]byte
			if _, err := io.ReadFull(acks, ack[:]); err != nil {
				break
			}
			if n := int(binary.LittleEndian.Uint64(ack[:])); n != acked {
				t.Fatalf("acknowledgement of %d after %d", n, acked-1)
			}
			acked++
		}
		if err := cmd.Wait(); err == nil || stderr.Len() > 0 {
			t.Fatalf("the child ended by itself: %v: %s", err, &stderr)
		}

		opts := Options{Dir: dir, MemtableBytes: 8 << 10}
		db := mustOpen(t, opts)
		got := dump(t, db)
		for ; done < acked; done++ {
			killOp(nil, want, done)
		}
		if diff := diffMaps(got, want); diff != "" {
			// The operation that was running may have happened.
			killOp(nil, want, done)
			done++
			if diffMaps(got, want) != "" {
				t.Fatalf("round %d, killed after %d operations: %s", seed, acked, diff)
			}
		}
		must(t, db.Close())
	})
	if done < 100 {
		t.Errorf("only %d operations were ever done", done)
	}
}

func readFile(t testing.TB, fsys vfs.FS, name string) []byte {
	t.Helper()
	f, err := fsys.OpenFile(name, os.O_RDONLY, 0)
	must(t, err)
	defer f.Close()
	raw, err := io.ReadAll(f)
	must(t, err)
	return raw
}

func writeFile(t testing.TB, fsys vfs.FS, name string, raw []byte) {
	t.Helper()
	f, err := fsys.OpenFile(name, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	must(t, err)
	_, err = f.Write(raw)
	must(t, errors.Join(err, f.Sync(), f.Close(), fsys.SyncDir(filepath.Dir(name))))
}

// Flip bits in every kind of file. The answer must be right or ErrCorrupt,
// except that damage in the newest WAL segment may cost its tail, which must
// then be reported and kept.
func TestTortureBitFlips(t *testing.T) {
	// A database with several tables, several WAL segments that are still
	// needed, and data in the newest one.
	disk := vfs.NewCrashFS()
	ffs := vfs.NewFaultFS(disk)
	opts := Options{Dir: "db", FS: ffs, Logger: quiet, MemtableBytes: 3 << 10, Sync: SyncNever}
	db := mustOpen(t, opts)
	want := map[string]string{}
	var history []map[string]string // since the newest segment began
	put := func(i int) {
		k, v := fmt.Sprintf("key%03d", i*7%100), strings.Repeat(fmt.Sprint(i, " "), 10)
		mustPut(t, db, k, v)
		want[k] = v
	}
	for i := range 150 {
		put(i)
		if i%50 == 49 {
			must(t, db.Flush(bg))
		}
	}
	ffs.Add(vfs.FaultRule{Op: vfs.OpOpen, Path: "*.sst"})
	for i := 150; db.Stats().ImmutableMemtables < 3; i++ {
		put(i)
	}
	history = append(history, maps.Clone(want))
	for i := range 6 {
		put(1000 + i)
		history = append(history, maps.Clone(want))
	}
	db.Close()
	entries, err := disk.ReadDir("db")
	must(t, err)
	kinds := map[string][]string{}
	for _, e := range entries {
		name := e.Name()
		switch {
		case strings.HasSuffix(name, ".sst"):
			kinds["table"] = append(kinds["table"], name)
		case strings.HasPrefix(name, defaultWAL):
			kinds["old segment"] = append(kinds["old segment"], name)
		case name == manifestName:
			kinds["manifest"] = append(kinds["manifest"], name)
		}
	}
	segments := kinds["old segment"]
	kinds["newest segment"] = segments[len(segments)-1:]
	kinds["old segment"] = segments[:len(segments)-1]
	if len(kinds["table"]) == 0 || len(kinds["old segment"]) == 0 || len(kinds["manifest"]) != 1 {
		t.Fatalf("files: %v", kinds)
	}
	opts.MemtableBytes = 0

	forSeeds(t, 300, func(t *testing.T, seed int64) {
		rng := rand.New(rand.NewSource(seed))
		kind := []string{"table", "table", "old segment", "manifest", "newest segment"}[seed%5]
		name := filepath.Join("db", kinds[kind][rng.Intn(len(kinds[kind]))])
		c := disk.CrashStrict()
		raw := readFile(t, c, name)
		at, bit := rng.Intn(len(raw)), byte(1)<<rng.Intn(8)
		raw[at] ^= bit
		what := fmt.Sprintf("%s: bit %#x of byte %d of %d", name, bit, at, len(raw))
		writeFile(t, c, name, raw)
		opts := opts
		opts.FS = c
		db, err := Open(opts)
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("%s: Open: %v", what, err)
			}
			if kind == "newest segment" && at >= int(walHeaderSize) {
				t.Fatalf("%s: a damaged tail kept the database from opening: %v", what, err)
			}
			return
		}
		defer db.Close()
		if kind != "table" && kind != "newest segment" {
			t.Fatalf("%s: went unnoticed", what)
		}
		if kind == "newest segment" {
			got := dump(t, db)
			if !slices.ContainsFunc(history[:len(history)-1], func(m map[string]string) bool { return diffMaps(got, m) == "" }) {
				t.Fatalf("%s: what was recovered is not a prefix of what was written", what)
			}
			s := db.Stats()
			saved := int64(0)
			files, err := c.ReadDir("db")
			must(t, err)
			for _, f := range files {
				if strings.Contains(f.Name(), ".corrupt-") {
					tail := readFile(t, c, filepath.Join("db", f.Name()))
					// Zeros at the end could be reserved space, and are not saved.
					if !bytes.HasSuffix(bytes.TrimRight(raw, "\x00"), tail) {
						t.Fatalf("%s: the saved tail is not the one cut off", what)
					}
					saved = int64(len(tail))
				}
			}
			if s.RecoveryDropped == 0 || saved != s.RecoveryDropped {
				t.Fatalf("%s: dropped %d bytes, saved %d", what, s.RecoveryDropped, saved)
			}
			return
		}
		sawCorruption := false
		for k, v := range want {
			e, err := db.Get(k)
			if errors.Is(err, ErrCorrupt) {
				sawCorruption = true
			} else if err != nil || string(e.Value) != v {
				t.Fatalf("%s: Get(%q) = %.30q, %v; want %.30q", what, k, e.Value, err, v)
			}
		}
		if _, _, err := db.Scan(ScanOptions{}); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s: Scan over the damaged block: %v", what, err)
		}
		if err := db.Compact(bg); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s: Compact over the damaged block: %v (Get saw corruption: %v)", what, err, sawCorruption)
		}
		// It must not have been laundered into a table that looks fine.
		if _, _, err := db.Scan(ScanOptions{}); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s: Scan after the failed Compact: %v", what, err)
		}
	})
}

// legacyData generates a random v2.1 directory, damaged the ways v2.1 leaves
// one when killed, and what it should convert to.
func legacyData(rng *rand.Rand, clock *testClock) (files map[string]string, want model) {
	files, all := map[string]string{}, model{}
	now := clock.Now().UnixNano()
	record := func(m model) string {
		key, value := modelKey(rng.Intn(modelKeys)), randomValue(rng)
		switch rng.Intn(6) {
		case 0:
			delete(m, key)
			return legacyRec(legacyDelete, key, "")
		case 1:
			at := clock.Now().Add(time.Duration(rng.Intn(60)-20) * time.Second)
			if m[key] = (modelEntry{value, at.UnixNano()}); at.UnixNano() <= now {
				delete(m, key)
			}
			return legacyRec(legacyPutTTL, key, legacyTTL(value, at))
		}
		m[key] = modelEntry{value: value}
		return legacyRec(legacyPut, key, value)
	}
	nanos := int64(999_999_990) // the digits grow, so names do not sort by age
	for range rng.Intn(5) {
		var records []string
		for range 1 + rng.Intn(20) {
			records = append(records, record(all))
		}
		nanos += 1 + int64(rng.Intn(8))
		suffix := []string{"", "_compacted"}[rng.Intn(2)]
		files[fmt.Sprintf("data/sstable_%d%s.db", nanos, suffix)] = legacyTable(records...)
	}
	var log []string
	for range rng.Intn(30) {
		log = append(log, record(all))
	}
	wal := strings.Join(log, "")
	if len(log) > 0 && rng.Intn(2) == 0 {
		// Killed while writing out the memtable, before clearing the WAL.
		table := legacyTable(log...)
		files[fmt.Sprintf("data/sstable_%d.db", nanos+100)] = table[:rng.Intn(len(table))]
	} else if rng.Intn(2) == 0 {
		torn := legacyRec(legacyPut, "torn", "never acknowledged")
		wal += torn[:1+rng.Intn(len(torn)-1)]
	}
	if wal != "" || rng.Intn(2) == 0 || len(files) == 0 {
		files["sider.wal"] = wal
	}
	return files, all
}

// Crash at every operation of a conversion, and again while it is resumed.
func TestTortureLegacyCrashEnumeration(t *testing.T) {
	forSeeds(t, 8, func(t *testing.T, seed int64) {
		clock := newTestClock()
		files, want := legacyData(rand.New(rand.NewSource(seed)), clock)
		setup := func(rng *rand.Rand) *torture {
			h := newTorture(t, seed, SyncAlways)
			h.rng, h.clock, h.states = rng, clock, []model{want}
			h.opts.WALPath, h.opts.Now = "db/sider.wal", clock.Now
			must(t, h.disk.MkdirAll("db/data", 0o755))
			for name, content := range files {
				writeFile(t, h.disk, "db/"+name, []byte(content))
			}
			must(t, errors.Join(h.disk.SyncDir("/"), h.disk.SyncDir("db")))
			return h
		}
		checkBackup := func(h *torture) {
			t.Helper()
			for name, content := range files {
				if got := readFile(t, h.disk, filepath.Join("db/data", legacyBackupDir, filepath.Base(name))); string(got) != content {
					h.fatalf("backup of %s differs", name)
				}
			}
		}
		h := setup(nil)
		start := h.disk.Ops()
		h.open(0)
		total := h.disk.Ops() - start
		checkBackup(h)
		h.mustClose()
		for n := int64(1); n <= total; n++ {
			for variant := range int64(4) {
				rng := rand.New(rand.NewSource(seed<<32 + n<<8 + variant))
				h := setup(rng)
				h.logf("conversion cut short at operation %d of %d, variant %d", n, total, variant)
				h.disk.SetCrashPoint(h.disk.Ops() + n)
				h.open(0)
				if !h.disk.Crashed() {
					h.fatalf("the crash point was not reached")
				}
				switch variant {
				case 0:
					h.powerLoss(nil)
				case 1:
					h.disk = h.disk.Restart()
					h.mount()
				default:
					h.powerLoss(rng)
				}
				h.disk.SetCrashPoint(1 + rng.Int63n(total))
				h.db = nil
				h.open(0)
				h.powerLoss(rng)
				h.open(0)
				checkBackup(h)
				h.keepsWorking()
			}
		}
	})
}

// A failed append is rolled back by a truncation that is not synced. If the
// segment then stops being the newest, the truncation has to be durable first:
// after a power failure the leftovers would be damage in an old segment, or a
// complete record whose sequence number has been given to another write.
func TestTortureRollbackThenRotate(t *testing.T) {
	for _, short := range []int{3, 40, 1 << 20} {
		for n := int64(1); ; n++ {
			c := vfs.NewCrashFS()
			ffs := vfs.NewFaultFS(c)
			opts := Options{Dir: "db", FS: ffs, Logger: quiet}
			db := mustOpen(t, opts)
			mustPut(t, db, "k", "v")
			fault := ffs.Add(vfs.FaultRule{Op: vfs.OpWrite, Path: "sider.wal.*", ShortWrite: short})
			wantErr(t, db.Put("failed", []byte("x"), 0), ErrStorage)
			fault.Disable()
			c.SetCrashPoint(c.Ops() + n)
			flushed := db.Flush(bg) == nil && db.Put("k", []byte("w"), 0) == nil
			db.Close()
			for seed := range int64(20) {
				opts.FS = c.Crash(rand.New(rand.NewSource(seed)))
				db, err := Open(opts)
				if err != nil {
					t.Fatalf("%d bytes written, crash at %d, seed %d: %v", short, n, seed, err)
				}
				got := dump(t, db)
				if v := got["k"]; v != "w" && (v != "v" || flushed) {
					t.Fatalf("%d bytes written, crash at %d, seed %d: k is %q", short, n, seed, v)
				}
				must(t, db.Close())
			}
			if flushed {
				break
			}
		}
	}
}

// Tables written by flushes whose manifest could not be replaced must not pile
// up: not while the fault lasts if they were certainly never referred to, and
// not once it is gone in any case.
func TestTortureFailedManifestLeavesNoTables(t *testing.T) {
	for _, rule := range []vfs.FaultRule{
		{Op: vfs.OpRename},
		{Op: vfs.OpRename, After: true},
	} {
		t.Run(fmt.Sprintf("after=%v", rule.After), func(t *testing.T) {
			db, ffs := faulty(t, Options{})
			mustPut(t, db, "k", "v")
			fault := ffs.Add(rule)
			for range 5 {
				wantErr(t, db.Flush(bg), ErrStorage)
			}
			if n := len(glob(t, db.opts.Dir, "*.sst")); !rule.After && n > 1 { // one may be in progress
				t.Errorf("%d tables although none is in use", n)
			}
			fault.Disable()
			// The flusher retries by itself. It may have met the fault just before
			// it went away, and Flush then reports that attempt, but only once.
			if db.Flush(bg) != nil {
				must(t, db.Flush(bg))
			}
			eventually(t, "only the table in use is left", func() bool {
				return len(glob(t, db.opts.Dir, "*.sst")) == 1
			})

			// What failed flushes leave has to open, whichever manifest it finds.
			fault.Enable()
			mustPut(t, db, "k", "w")
			for range 5 {
				wantErr(t, db.Flush(bg), ErrStorage)
			}
			must(t, db.Close())
			fault.Disable()
			wantDump(t, mustOpen(t, db.opts), map[string]string{"k": "w"})
		})
	}
}

// v2.1 could store an empty key, which sorts first and looks like the end of a
// scan when used as a cursor.
func TestTortureScanPastEmptyKey(t *testing.T) {
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"sider.wal": legacyRec(0, "", "empty") + legacyRec(0, "a", "1") + legacyRec(0, "b", "2")})
	db := mustOpen(t, Options{Dir: dir})
	for limit := 1; limit <= 4; limit++ {
		var keys []string
		after := ""
		for {
			page, next, err := db.Scan(ScanOptions{After: after, Limit: limit})
			must(t, err)
			for _, e := range page {
				keys = append(keys, e.Key)
			}
			if after = next; next == "" {
				break
			}
		}
		if !slices.Equal(keys, []string{"", "a", "b"}) {
			t.Errorf("limit %d: %q", limit, keys)
		}
	}
	// It can still be removed.
	if n, err := db.Delete(""); n != 1 || err != nil {
		t.Errorf("Delete = %d, %v", n, err)
	}
}

// The compactor by itself merging only the newer tables must keep the
// tombstones that hide what is in the older ones.
func TestTortureAutomaticPartialCompaction(t *testing.T) {
	db := mustOpen(t, Options{Dir: "db", FS: vfs.NewCrashFS(), Sync: SyncNever})
	big := strings.Repeat("x", 8*smallTable)
	putFlush(t, db, "a", "1", "deleted", "1", "big", big)
	for i := range compactRun {
		putFlush(t, db, "deleted", fmt.Sprint(i), "deleted", "-")
	}
	eventually(t, "the new tables are merged", func() bool { return db.Stats().Tables == 2 })
	wantDump(t, db, map[string]string{"a": "1", "big": big})
	must(t, db.Compact(bg))
	wantDump(t, reopen(t, db), map[string]string{"a": "1", "big": big})
}

// A conversion that hits a disk error at any point either finishes or can be
// run again, also after a power failure.
func TestTortureLegacyFaults(t *testing.T) {
	forSeeds(t, 3, func(t *testing.T, seed int64) {
		clock := newTestClock()
		files, want := legacyData(rand.New(rand.NewSource(seed)), clock)
		for _, op := range []vfs.FaultOp{vfs.OpOpen, vfs.OpRead, vfs.OpWrite, vfs.OpSync, vfs.OpSyncDir, vfs.OpRename, vfs.OpRemove} {
			for _, after := range []bool{false, true} {
				for nth := 1; ; nth++ {
					h := newTorture(t, seed, SyncAlways)
					h.rng = rand.New(rand.NewSource(seed<<16 + int64(nth)))
					h.clock, h.states = clock, []model{want}
					h.opts.WALPath, h.opts.Now = "db/sider.wal", clock.Now
					must(t, h.disk.MkdirAll("db/data", 0o755))
					for name, content := range files {
						writeFile(t, h.disk, "db/"+name, []byte(content))
					}
					must(t, errors.Join(h.disk.SyncDir("/"), h.disk.SyncDir("db")))
					h.fault = h.ffs.Add(vfs.FaultRule{Op: op, Nth: nth, After: after, ShortWrite: 5, Err: vfs.ErrInjected})
					h.logf("%s number %d fails, after=%v", op, nth, after)
					h.open(0)
					fired := h.fault == nil || h.fault.Fired() > 0
					if h.fault != nil {
						h.fault.Disable()
					}
					if h.rng.Intn(2) == 0 {
						h.powerLoss(h.rng)
						h.open(0)
					}
					h.keepsWorking()
					for name, content := range files {
						if got := readFile(t, h.disk, filepath.Join("db/data", legacyBackupDir, filepath.Base(name))); string(got) != content {
							h.fatalf("backup of %s differs", name)
						}
					}
					if !fired {
						break
					}
				}
			}
		}
	})
}
