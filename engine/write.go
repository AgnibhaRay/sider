package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"strconv"
	"sync"
	"time"
)

const (
	// A leader takes at most this much from the queue per WAL sync.
	maxGroupBytes    = 4 << 20
	maxGroupRequests = 4096
	maxPooledBatch   = 1024 // requests kept for reuse

	// ClearPrefix writes one record per this many keys or key bytes.
	clearChunkKeys  = 4096
	clearChunkBytes = 1 << 20

	// maxImmutables is how many memtables may wait for a flush before writes
	// have to.
	maxImmutables = 4
)

type requestKind uint8

const (
	reqPut requestKind = iota // unconditional
	reqPutAll
	reqSet
	reqDelete
	reqDeleteIfEqual
	reqExpire
	reqPersist
	reqIncr
	reqGet   // only in a batch: a read that has to see the writes before it
	reqBatch // of the kinds above
	// The kinds from here on are run on their own, not as part of a group.
	reqClear
	reqApply
	reqInstall
	reqMode
	reqRotate
	reqProbe
)

// request is one queued write, or several of one caller. The leader fills in the
// results.
type request struct {
	batch []request // for reqBatch
	kind  requestKind
	key   string // or the prefix, for reqClear
	keys  []string
	pairs []KeyValue
	value []byte
	set   SetOptions
	at    int64
	delta int64
	old   bool // for reqSet: return the previous entry like reqGet
	adopt *adoption
	mode  Mode

	ok  bool
	n   int64
	got *op // what reqGet found, with a copy of the value
	err error

	wake chan wakeup
}

type wakeup bool

const (
	wakeDone wakeup = false
	wakeLead wakeup = true
)

var requestPool = sync.Pool{New: func() any { return &request{wake: make(chan wakeup, 1)} }}

func newRequest(kind requestKind, key string) *request {
	r := requestPool.Get().(*request)
	r.kind, r.key = kind, key
	return r
}

// release makes r available to newRequest again.
func (r *request) release() {
	batch := r.batch
	clear(batch)
	if cap(batch) > maxPooledBatch {
		batch = nil
	}
	*r = request{wake: r.wake, batch: batch[:0]}
	requestPool.Put(r)
}

// each calls fn for r, or for the requests it consists of.
func (r *request) each(fn func(*request)) {
	if r.kind != reqBatch {
		fn(r)
		return
	}
	for i := range r.batch {
		fn(&r.batch[i])
	}
}

// size is how much r adds to a group.
func (r *request) size() (requests, bytes int) {
	r.each(func(r *request) {
		requests++
		bytes += len(r.value)
		for _, p := range r.pairs {
			bytes += len(p.Value)
		}
	})
	return requests, bytes
}

// submit runs r and returns its results.
func (db *DB) submit(r *request) (ok bool, n int64, err error) {
	defer r.release()
	if err := db.check(r); err != nil {
		return false, 0, err
	}
	if err := db.run(r); err != nil {
		return false, 0, err
	}
	return r.ok, r.n, r.err
}

// run queues r and waits until its results are filled in.
func (db *DB) run(r *request) error {
	db.qmu.Lock()
	if db.closed {
		db.qmu.Unlock()
		return ErrClosed
	}
	db.active.Add(1)
	defer db.active.Done()
	db.queue = append(db.queue, r)
	lead := !db.leading
	db.leading = true
	db.qmu.Unlock()

	if lead || <-r.wake == wakeLead {
		db.lead()
	}
	if r.kind < reqRotate {
		r.each(func(r *request) {
			if r.err != nil && (errors.Is(r.err, ErrStorage) || errors.Is(r.err, ErrReadOnly)) {
				db.writeFailures.Add(1)
			}
		})
	}
	return nil
}

// lead commits a group from the front of the queue, which starts with the
// caller's own request, and passes leadership on.
func (db *DB) lead() {
	if db.opts.Sync == SyncAlways {
		// Writers woken by the previous group are about to queue again. Letting
		// them do so first makes one sync serve many more of them.
		runtime.Gosched()
	}
	db.qmu.Lock()
	n, requests, size := 0, 0, 0
	for n < len(db.queue) && requests < maxGroupRequests && size < maxGroupBytes {
		r := db.queue[n]
		if r.kind >= reqClear && n > 0 {
			break
		}
		n++
		more, bytes := r.size()
		requests += more
		size += bytes
		if r.kind >= reqClear {
			break
		}
	}
	group := append(db.group[:0], db.queue[:n]...)
	db.qmu.Unlock()

	db.commit(group)

	for _, r := range group[1:] {
		r.wake <- wakeDone
	}
	clear(group)
	db.group = group

	// Rotating now rather than on the next write keeps a full memtable from
	// sitting around, and the cost away from writers already answered.
	if db.failure() == nil && db.memFull() {
		db.rotate(false) // a failure is logged, and the next write tries again
	}

	db.qmu.Lock()
	rest := copy(db.queue, db.queue[n:])
	clear(db.queue[rest:])
	db.queue = db.queue[:rest]
	if rest > 0 {
		db.queue[0].wake <- wakeLead
	} else {
		db.leading = false
	}
	db.qmu.Unlock()
}

// commit evaluates and applies a group, setting the results of every request.
func (db *DB) commit(group []*request) {
	fail := func(err error) {
		for _, r := range group {
			r.each(func(r *request) { r.ok, r.n, r.err = false, 0, err })
		}
	}
	if err := db.failure(); err != nil {
		fail(err)
		return
	}
	switch r := group[0]; r.kind {
	case reqRotate:
		if db.state.Load().mem.keys.Load() > 0 {
			r.err = db.rotate(true)
		}
		r.n = int64(db.lastSeq)
		return
	case reqProbe:
		if db.memFull() {
			r.err = db.rotate(false)
		}
		if r.err == nil {
			if err := db.wal.probe(max(probeSize, db.refused)); err != nil {
				r.err = db.storageError(err)
			} else {
				db.refused = 0
				if db.writeErr.Swap(nil) != nil {
					db.log.Info("sider: writes work again")
				}
			}
		}
		return
	case reqClear:
		if db.mode != Primary {
			r.err = ErrReplica
			return
		}
		r.n, r.err = db.clearPrefix(r.key)
		db.resetScratch()
		return
	case reqApply:
		r.err = db.apply(r.value)
		db.resetScratch()
		return
	case reqInstall:
		r.err = db.replaceAll(r.adopt)
		return
	case reqMode:
		db.setMode(r.mode)
		r.n = int64(db.lastSeq)
		return
	}

	if db.memFull() {
		if err := db.rotate(true); err != nil {
			fail(err)
			return
		}
	}

	// Requests see the effects of earlier ones in the group through the
	// overlay. A group of plain puts never looks.
	db.overlaid = false
	for _, r := range group {
		r.each(func(r *request) { db.overlaid = db.overlaid || r.kind > reqPutAll })
	}
	now := db.now()
	db.buf, db.ops = db.buf[:0], db.ops[:0]
	for _, r := range group {
		if r.kind != reqBatch {
			db.encode(r, now)
			continue
		}
		read := 0
		for i := range r.batch {
			one := &r.batch[i]
			db.encode(one, now)
			if one.got != nil {
				read += len(one.got.value)
			}
			if read > maxGroupBytes {
				r.batch = r.batch[:i+1] // Run returns early
				break
			}
		}
	}
	if err := db.write(db.buf); err != nil {
		// Even requests that wrote nothing may have been answered from the
		// effects of ones that failed.
		for _, r := range group {
			r.each(func(r *request) {
				if r.err == nil || errors.Is(r.err, ErrNotInteger) || errors.Is(r.err, ErrOverflow) {
					r.ok, r.n, r.err = false, 0, err
				} // else it could not be evaluated, and was never part of the write
			})
		}
	}
	db.resetScratch()
}

// encode evaluates r and adds a record with its effects to db.buf.
func (db *DB) encode(r *request, now int64) {
	if r.err != nil {
		return // refused before it was queued
	}
	start := len(db.ops)
	if db.mode == Primary || r.kind == reqGet {
		r.err = db.evaluate(r, now)
	} else {
		r.err = ErrReplica
	}
	if r.err == nil && recordSize(db.ops[start:]) > maxRecordSize {
		r.err = fmt.Errorf("sider: write exceeds %d bytes", maxRecordSize)
	}
	if r.err != nil {
		r.ok, r.n = false, 0
		db.ops = db.ops[:start]
		return
	}
	added := db.ops[start:]
	if len(added) == 0 {
		return
	}
	db.buf = appendRecord(db.buf, db.lastSeq+1+uint64(start), added)
	if db.overlaid {
		for _, o := range added {
			db.overlay[o.key] = o
		}
	}
}

// resetScratch drops references to callers' data, and buffers that an unusually
// large write has left behind.
func (db *DB) resetScratch() {
	if cap(db.buf) > maxGroupBytes {
		db.buf = nil
	}
	if cap(db.ops) > 2*maxGroupRequests {
		db.ops = nil
	}
	clear(db.ops[:cap(db.ops)])
	if len(db.overlay) > maxGroupRequests {
		db.overlay = map[string]op{}
	}
	clear(db.overlay)
}

// write logs records, which encode db.ops, and then makes db.ops visible.
func (db *DB) write(records []byte) error {
	if len(db.ops) == 0 {
		return nil
	}
	before := db.wal.size.Load()
	err := db.wal.append(records)
	if err != nil {
		db.refused = max(db.refused, len(records))
	} else if db.opts.Sync == SyncNever {
		db.wal.publish(db.wal.size.Load())
	} else if db.opts.Sync == SyncAlways {
		if err = db.wal.sync(); err != nil {
			// The kernel may have dropped the unwritten pages while still
			// showing them to readers. Cutting them off, if possible, keeps a
			// restart from appending after records that are not on disk.
			db.wal.file.Truncate(before)
		}
	}
	if err != nil {
		return db.storageError(err)
	}
	st := db.state.Load()
	for i := range db.ops {
		db.lastSeq++
		st.mem.add(db.lastSeq, &db.ops[i])
	}
	st.visible.Store(db.lastSeq)
	db.writeBatches.Add(1)
	db.writes.Add(uint64(len(db.ops)))
	return nil
}

// storageError makes err an ErrStorage, stopping writes for good if it is
// fatal. Otherwise Health reports it until writes work again. It is logged only
// the first time, because on a full disk every write fails.
func (db *DB) storageError(err error) error {
	var fatal fatalError
	if errors.As(err, &fatal) {
		db.fail(err)
		return fmt.Errorf("%w: %w", ErrStorage, db.failure())
	}
	err = fmt.Errorf("%w: %w", ErrStorage, err)
	if db.writeErr.CompareAndSwap(nil, &err) {
		db.log.Error("sider: writes are failing", "err", err)
		kick(db.probeKick)
	}
	return err
}

func (db *DB) memFull() bool {
	mem := db.state.Load().mem
	return mem.bytes.Load() >= db.opts.MemtableBytes ||
		(db.opts.MemtableEntries > 0 && mem.keys.Load() >= int64(db.opts.MemtableEntries))
}

// rotate makes the active memtable immutable and starts a new one with its own
// WAL segment. If too many are waiting to be flushed it waits for one to
// finish, or with stall unset does nothing.
func (db *DB) rotate(stall bool) error {
	if stall {
		ctx, cancel := context.WithTimeout(context.Background(), db.stallTimeout)
		defer cancel()
		err := db.wait(ctx, func() (bool, error) {
			if len(db.state.Load().imm) < maxImmutables {
				return true, nil
			}
			return false, db.flushErr
		})
		if errors.Is(err, context.DeadlineExceeded) {
			err = fmt.Errorf("no memtable was flushed in %v", db.stallTimeout)
		}
		if errors.Is(err, ErrClosed) {
			return err
		}
		if err != nil {
			return fmt.Errorf("%w: %d memtables are waiting to be flushed: %w", ErrStorage, maxImmutables, err)
		}
	} else if len(db.state.Load().imm) >= maxImmutables {
		return nil
	}

	if err := db.newSegment(); err != nil {
		return err
	}
	db.mu.Lock()
	st := db.state.Load()
	st.mem.lastSeq = db.lastSeq
	st.mem.nextSegment = db.wal.num
	next := *st
	next.mem = newMemtable()
	next.imm = append(append(make([]*memtable, 0, len(st.imm)+1), st.imm...), st.mem)
	db.state.Store(&next)
	db.mu.Unlock()
	kick(db.flushKick)
	return nil
}

// newSegment goes on in another WAL segment.
func (db *DB) newSegment() error {
	size := db.wal.size.Load()
	if err := db.wal.rotate(); err != nil {
		return db.storageError(err)
	}
	db.mu.Lock()
	done := db.segment
	done.size = size
	db.oldSegments = append(db.oldSegments, done)
	db.segment = segment{num: db.wal.num, after: db.lastSeq}
	db.mu.Unlock()
	return nil
}

// current returns the live entry for key as of the end of the group so far.
func (db *DB) current(key string, now int64, wantValue bool) (o op, live bool, err error) {
	if o, ok := db.overlay[key]; ok {
		if !o.live(now) {
			return op{}, false, nil
		}
		return o, true, nil
	}
	r, _, found, err := db.lookup(key, wantValue)
	if err != nil || !found || !r.live(now) {
		return op{}, false, err
	}
	return op{key: key, value: r.value, expires: r.expires}, true, nil
}

// evaluate decides the outcome of r and appends the resulting mutations to
// db.ops.
func (db *DB) evaluate(r *request, now int64) error {
	emit := func(o op) { db.ops = append(db.ops, o) }
	switch r.kind {
	case reqPut:
		emit(newPut(r.key, r.value, r.set.TTL, now))
		return nil

	case reqPutAll:
		for _, p := range r.pairs {
			emit(op{key: p.Key, value: p.Value})
		}

	case reqSet:
		cur, live, err := db.current(r.key, now, r.set.IfEqual != nil || r.old)
		if err != nil {
			return err
		}
		if r.old && live {
			r.keep(cur)
		}
		if (r.set.NX && live) || (r.set.XX && !live) ||
			(r.set.IfEqual != nil && !(live && bytes.Equal(cur.value, *r.set.IfEqual))) {
			return nil
		}
		o := newPut(r.key, r.value, r.set.TTL, now)
		if r.set.KeepTTL && r.set.TTL == 0 && live {
			o.expires = cur.expires
		}
		emit(o)
		r.ok = true

	case reqDelete:
		var seen map[string]bool
		if len(r.keys) > 1 {
			seen = make(map[string]bool, len(r.keys))
		}
		for _, key := range r.keys {
			if seen[key] {
				continue
			}
			_, live, err := db.current(key, now, false)
			if err != nil {
				return err
			}
			if seen != nil {
				seen[key] = true
			}
			if live {
				emit(op{key: key, tombstone: true})
				r.n++
			}
		}

	case reqDeleteIfEqual:
		cur, live, err := db.current(r.key, now, true)
		if err != nil {
			return err
		}
		if live && bytes.Equal(cur.value, r.value) {
			emit(op{key: r.key, tombstone: true})
			r.ok = true
		}

	case reqExpire, reqPersist:
		cur, live, err := db.current(r.key, now, true)
		if err != nil || !live {
			return err
		}
		if r.kind == reqPersist && cur.expires == 0 {
			return nil
		}
		r.ok = true
		if r.kind == reqPersist {
			emit(op{key: r.key, value: cur.value})
		} else if r.at <= now {
			emit(op{key: r.key, tombstone: true})
		} else {
			emit(op{key: r.key, value: cur.value, expires: r.at})
		}

	case reqIncr:
		cur, live, err := db.current(r.key, now, true)
		if err != nil {
			return err
		}
		var n int64
		if live {
			// Only the canonical form: rewriting "007" as 8 would lose data.
			n, err = strconv.ParseInt(string(cur.value), 10, 64)
			if err != nil || strconv.FormatInt(n, 10) != string(cur.value) {
				return ErrNotInteger
			}
		}
		if (r.delta > 0 && n > math.MaxInt64-r.delta) || (r.delta < 0 && n < math.MinInt64-r.delta) {
			return ErrOverflow
		}
		r.n = n + r.delta
		emit(op{key: r.key, value: strconv.AppendInt(nil, r.n, 10), expires: cur.expires})

	case reqGet:
		cur, live, err := db.current(r.key, now, true)
		if err != nil {
			return err
		}
		if live {
			r.keep(cur)
		}
	}
	return nil
}

// keep returns o to the caller. The value is copied, because it may belong to the
// caller of another request.
func (r *request) keep(o op) {
	o.value = append(make([]byte, 0, len(o.value)), o.value...)
	r.got = &o
}

// newPut treats a negative ttl like a deadline that has already passed.
func newPut(key string, value []byte, ttl time.Duration, now int64) op {
	switch {
	case ttl < 0:
		return op{key: key, tombstone: true}
	case ttl > 0:
		return op{key: key, value: value, expires: expiryAfter(now, ttl)}
	}
	return op{key: key, value: value}
}

// clearPrefix runs as the write leader, so no other write can interleave.
func (db *DB) clearPrefix(prefix string) (deleted int64, err error) {
	snap, err := db.snapshot()
	if err != nil {
		return 0, err
	}
	defer snap.release()
	now := db.now()
	it, _ := snap.iter(prefix)
	prefixBytes := []byte(prefix)
	for {
		db.ops = db.ops[:0]
		for size := 0; it.valid() && len(db.ops) < clearChunkKeys && size < clearChunkBytes; it.next() {
			r := it.entry()
			if !bytes.HasPrefix(r.key, prefixBytes) {
				break
			}
			if r.live(now) {
				db.ops = append(db.ops, op{key: string(r.key), tombstone: true})
				size += len(r.key)
			}
		}
		if err := it.err(); err != nil {
			return deleted, err
		}
		if len(db.ops) == 0 {
			return deleted, nil
		}
		if db.memFull() {
			if err := db.rotate(true); err != nil {
				return deleted, err
			}
		}
		db.buf = appendRecord(db.buf[:0], db.lastSeq+1, db.ops)
		if err := db.write(db.buf); err != nil {
			return deleted, err
		}
		deleted += int64(len(db.ops))
	}
}
