package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

const (
	lockName     = "LOCK"
	defaultWAL   = "sider.wal"
	stallTimeout = 30 * time.Second
)

// DB is an open database. All methods are safe for concurrent use.
type DB struct {
	opts Options
	fs   vfs.FS
	log  *slog.Logger
	lock io.Closer

	cache *blockCache

	// What reads use, without locks.
	state atomic.Pointer[readState]

	// The queue of writes. leading is set while some goroutine is the leader.
	qmu     sync.Mutex
	queue   []*request
	leading bool
	closed  bool
	active  sync.WaitGroup // calls Close has to wait for

	// Owned by the write leader.
	group    []*request
	ops      []op
	buf      []byte
	overlay  map[string]op // the group's effects so far, if overlaid
	overlaid bool
	lastSeq  uint64
	refused  int // bytes of the largest append that failed, until a probe succeeds
	mode     Mode
	wal      *wal

	manifestMu sync.Mutex // serializes manifest changes; taken before mu
	compactSem chan struct{}
	removeMu   sync.Mutex // serializes the removal of segments; taken before mu

	// mu is held only briefly, never during I/O. It also serializes changes of
	// state.
	mu              sync.Mutex
	changed         chan struct{} // closed and replaced whenever wait should look again
	manifest        manifest      // as last committed
	nextFile        uint64
	segment         segment   // the active one; its size is in wal
	oldSegments     []segment // on disk besides the active one, ascending
	keepLog         int64     // bytes of oldSegments to keep though they are not needed
	holdLimit       int64     // the same for those that a LogReader needs; 0 for all of them
	readers         map[*LogReader]struct{}
	installs        uint64   // calls of Install that replaced everything
	garbage         []uint64 // tables whose files can be deleted
	disowned        []uint64 // tables that become garbage with the next manifest
	flushErr        error    // of the latest attempt
	flushFailures   uint64
	compactErr      error // of the latest attempt
	compactFailures uint64

	failed       atomic.Pointer[error] // set once writes have been stopped for good
	writeErr     atomic.Pointer[error] // set by a failed write until a probe succeeds
	probeKick    chan struct{}
	flushKick    chan struct{}
	compactKick  chan struct{}
	closing      chan struct{}
	closeOnce    sync.Once
	closeErr     error
	background   sync.WaitGroup
	stallTimeout time.Duration

	writeBatches, writes, writeFailures atomic.Uint64
	flushes, compactions                atomic.Uint64
	bloomChecks, bloomSkips             atomic.Uint64
	recoveredRecords                    uint64
	recoveryDropped                     int64
}

func (o *Options) setDefaults() error {
	if o.Dir == "" {
		return errors.New("sider: Options.Dir is required")
	}
	if o.WALPath == "" {
		o.WALPath = filepath.Join(o.Dir, defaultWAL)
	}
	if o.Sync < SyncAlways || o.Sync > SyncNever {
		return fmt.Errorf("sider: unknown sync mode %d", o.Sync)
	}
	if o.Mode < Primary || o.Mode > LoadingReplica {
		return fmt.Errorf("sider: unknown mode %d", o.Mode)
	}
	if o.SyncInterval <= 0 {
		o.SyncInterval = 100 * time.Millisecond
	}
	if o.MemtableBytes <= 0 {
		o.MemtableBytes = 8 << 20
	}
	if o.CacheBytes == 0 {
		o.CacheBytes = 32 << 20
	}
	if o.MaxKeySize <= 0 {
		o.MaxKeySize = 64 << 10
	}
	if o.MaxValueSize <= 0 {
		o.MaxValueSize = 16 << 20
	}
	if int64(o.MaxKeySize)+int64(o.MaxValueSize) > maxRecordSize/2 {
		return fmt.Errorf("sider: MaxKeySize and MaxValueSize may not exceed %d bytes together", maxRecordSize/2)
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.FS == nil {
		o.FS = vfs.OS()
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return nil
}

// Open opens or creates a database, recovering the WAL and converting data
// written by Sider v2.1 and earlier.
func Open(opts Options) (*DB, error) {
	if err := opts.setDefaults(); err != nil {
		return nil, err
	}
	db := &DB{
		opts:         opts,
		fs:           opts.FS,
		log:          opts.Logger,
		cache:        newBlockCache(opts.CacheBytes),
		overlay:      map[string]op{},
		compactSem:   make(chan struct{}, 1),
		changed:      make(chan struct{}),
		flushKick:    make(chan struct{}, 1),
		compactKick:  make(chan struct{}, 1),
		probeKick:    make(chan struct{}, 1),
		closing:      make(chan struct{}),
		stallTimeout: stallTimeout,
		mode:         opts.Mode,
		keepLog:      opts.KeepLogBytes,
		readers:      make(map[*LogReader]struct{}),
	}
	for _, dir := range []string{opts.Dir, filepath.Dir(opts.WALPath)} {
		if err := mkdirAll(db.fs, dir); err != nil {
			return nil, fmt.Errorf("sider: create directory: %w", err)
		}
	}
	var err error
	db.lock, err = db.fs.Lock(filepath.Join(opts.Dir, lockName))
	if errors.Is(err, vfs.ErrLocked) {
		return nil, fmt.Errorf("%w: %s", ErrLocked, opts.Dir)
	}
	if err != nil {
		return nil, fmt.Errorf("sider: lock data directory: %w", err)
	}
	if err := db.recover(); err != nil {
		if db.wal != nil && db.wal.file != nil {
			db.wal.file.Close()
		}
		if st := db.state.Load(); st != nil {
			db.unref(st.tables)
		}
		db.lock.Close()
		return nil, err
	}

	db.background.Add(3)
	go db.probeLoop()
	go db.flushLoop()
	go db.compactLoop()
	if opts.Sync == SyncInterval {
		db.background.Add(1)
		go db.syncLoop()
	}
	kick(db.compactKick)
	return db, nil
}

// mkdirAll is MkdirAll that makes every name it creates durable.
func mkdirAll(fsys vfs.FS, dir string) error {
	if info, err := fsys.Stat(dir); err == nil {
		if !info.IsDir() {
			return fmt.Errorf("%s is not a directory", dir)
		}
		return nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	parent := filepath.Dir(dir)
	if parent != dir {
		if err := mkdirAll(fsys, parent); err != nil {
			return err
		}
	}
	if err := fsys.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	return fsys.SyncDir(parent)
}

func (db *DB) now() int64 { return db.opts.Now().UnixNano() }

// fail stops all writes until the database is reopened.
func (db *DB) fail(cause error) {
	err := fmt.Errorf("%w: %w", ErrReadOnly, cause)
	if db.failed.CompareAndSwap(nil, &err) {
		db.log.Error("sider: storage failure; the database is now read-only", "err", cause)
	}
}

func (db *DB) failure() error {
	if err := db.failed.Load(); err != nil {
		return *err
	}
	return nil
}

// enter registers a call that Close must wait for.
func (db *DB) enter() error {
	db.qmu.Lock()
	defer db.qmu.Unlock()
	if db.closed {
		return ErrClosed
	}
	db.active.Add(1)
	return nil
}

func (db *DB) checkKey(key string) error {
	if key == "" {
		return ErrEmptyKey
	}
	if len(key) > db.opts.MaxKeySize {
		return fmt.Errorf("%w: %d bytes, limit %d", ErrKeyTooLarge, len(key), db.opts.MaxKeySize)
	}
	return nil
}

// check refuses requests that cannot be carried out whatever the database holds.
func (db *DB) check(r *request) error {
	switch r.kind {
	case reqPut:
		return db.checkPut(r.key, r.value)
	case reqPutAll:
		for _, p := range r.pairs {
			if err := db.checkPut(p.Key, p.Value); err != nil {
				return err
			}
		}
	case reqSet:
		if err := db.checkPut(r.key, r.value); err != nil {
			return err
		}
		if o := r.set; o.NX && o.XX || o.IfEqual != nil && (o.NX || o.XX) {
			return errors.New("sider: NX, XX and IfEqual are mutually exclusive")
		}
	case reqIncr:
		return db.checkKey(r.key)
	}
	return nil
}

func (db *DB) checkPut(key string, value []byte) error {
	if err := db.checkKey(key); err != nil {
		return err
	}
	if len(value) > db.opts.MaxValueSize {
		return fmt.Errorf("%w: %d bytes, limit %d", ErrValueTooLarge, len(value), db.opts.MaxValueSize)
	}
	return nil
}

// Get returns ErrNotFound for absent and expired keys.
func (db *DB) Get(key string) (Entry, error) {
	e, shared, err := db.view(key)
	if shared {
		e.Value = append(make([]byte, 0, len(e.Value)), e.Value...)
	}
	return e, err
}

// View is Get without a copy of the value, which must not be modified. It never
// changes, but holding on to it can keep a larger piece of memory from being
// freed.
func (db *DB) View(key string) (Entry, error) {
	e, _, err := db.view(key)
	return e, err
}

func (db *DB) view(key string) (e Entry, shared bool, err error) {
	r, tier, found, err := db.lookup(key, true)
	if err != nil {
		return Entry{}, false, err
	}
	if !found || r.tombstone || (r.expires != 0 && expired(r.expires, db.now())) {
		return Entry{}, false, ErrNotFound
	}
	return Entry{Key: key, Value: r.value, ExpiresAt: expiryTime(r.expires), Tier: tier}, !r.owned, nil
}

// Put stores value; ttl 0 means no expiry.
func (db *DB) Put(key string, value []byte, ttl time.Duration) error {
	r := newRequest(reqPut, key)
	r.value, r.set.TTL = value, ttl
	_, _, err := db.submit(r)
	return err
}

// PutAll stores every pair without expiry, atomically: readers and a restart
// after a crash find all of them or none. If a key is repeated its last value
// wins.
func (db *DB) PutAll(pairs []KeyValue) error {
	r := newRequest(reqPutAll, "")
	r.pairs = pairs
	_, _, err := db.submit(r)
	return err
}

// Set is Put with conditions; it reports whether the value was written.
func (db *DB) Set(key string, value []byte, opts SetOptions) (bool, error) {
	r := newRequest(reqSet, key)
	r.value, r.set = value, opts
	ok, _, err := db.submit(r)
	return ok, err
}

// Delete removes keys atomically and returns how many existed.
func (db *DB) Delete(keys ...string) (int, error) {
	r := newRequest(reqDelete, "")
	r.keys = keys
	_, n, err := db.submit(r)
	return int(n), err
}

// DeleteIfEqual removes key only if its value equals expected.
func (db *DB) DeleteIfEqual(key string, expected []byte) (bool, error) {
	r := newRequest(reqDeleteIfEqual, key)
	r.value = expected
	ok, _, err := db.submit(r)
	return ok, err
}

// Expire sets an absolute expiry. A time in the past deletes the key.
func (db *DB) Expire(key string, at time.Time) (bool, error) {
	r := newRequest(reqExpire, key)
	r.at = unixNanos(at)
	ok, _, err := db.submit(r)
	return ok, err
}

// Persist removes the expiry and reports whether there was one.
func (db *DB) Persist(key string) (bool, error) {
	ok, _, err := db.submit(newRequest(reqPersist, key))
	return ok, err
}

// IncrBy atomically adds delta to an integer value, creating it at 0. TTL is kept.
func (db *DB) IncrBy(key string, delta int64) (int64, error) {
	r := newRequest(reqIncr, key)
	r.delta = delta
	_, n, err := db.submit(r)
	return n, err
}

// ClearPrefix deletes every live key with the prefix and returns the count.
func (db *DB) ClearPrefix(prefix string) (int, error) {
	_, n, err := db.submit(newRequest(reqClear, prefix))
	return int(n), err
}

// scan calls fn for each live entry with the prefix, after the cursor, until
// it returns false.
func (db *DB) scan(prefix, after string, fn func(r *record, tier string) bool) error {
	snap, err := db.snapshot()
	if err != nil {
		return err
	}
	defer snap.release()
	if snap.state.loading {
		return ErrLoading
	}
	start := prefix
	if after != "" && after >= prefix {
		start = after + "\x00" // the first key greater than after
	}
	now := db.now()
	prefixBytes := []byte(prefix)
	it, memRanks := snap.iter(start)
	for ; it.valid(); it.next() {
		r := it.entry()
		// start >= prefix, so the first key without the prefix is past them all.
		if !bytes.HasPrefix(r.key, prefixBytes) {
			return nil
		}
		if !r.live(now) {
			continue
		}
		tier := tierTable
		if it.rank() < memRanks {
			tier = tierMemtable
		}
		if !fn(r, tier) {
			return nil
		}
	}
	return it.err()
}

// Scan returns live entries in key order and the cursor for the next page
// ("" when done).
func (db *DB) Scan(opts ScanOptions) (entries []Entry, next string, err error) {
	err = db.scan(opts.Prefix, opts.After, func(r *record, tier string) bool {
		// An empty key, which can only come from an old version, cannot be a
		// cursor. Going one over the limit beats losing the rest.
		if opts.Limit > 0 && len(entries) >= opts.Limit && entries[len(entries)-1].Key != "" {
			next = entries[len(entries)-1].Key
			return false
		}
		e := Entry{Key: string(r.key), ExpiresAt: expiryTime(r.expires), Tier: tier}
		if !opts.KeysOnly {
			e.Value = append(make([]byte, 0, len(r.value)), r.value...)
		}
		entries = append(entries, e)
		return true
	})
	if err != nil {
		return nil, "", err
	}
	return entries, next, nil
}

// Count returns the number of live keys with the prefix. It is O(n).
func (db *DB) Count(prefix string) (int, error) {
	n := 0
	err := db.scan(prefix, "", func(*record, string) bool {
		n++
		return true
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

// Flush persists all memtables to tables.
func (db *DB) Flush(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	db.mu.Lock()
	failures, installs := db.flushFailures, db.installs
	db.mu.Unlock()
	_, seq, err := db.submit(newRequest(reqRotate, ""))
	if err != nil {
		return err
	}
	kick(db.flushKick) // cuts short the wait after an earlier failure
	return db.wait(ctx, func() (bool, error) {
		if db.manifest.lastSeq >= uint64(seq) || db.installs != installs {
			return true, nil
		}
		if db.flushFailures > failures && db.flushErr != nil {
			return false, fmt.Errorf("%w: %w", ErrStorage, db.flushErr)
		}
		return false, nil
	})
}

// Compact flushes and merges every table into one, dropping dead data.
func (db *DB) Compact(ctx context.Context) error {
	if err := db.enter(); err != nil {
		return err
	}
	defer db.active.Done()
	if err := db.Flush(ctx); err != nil {
		return err
	}
	if _, err := db.compact(ctx, true); err != nil {
		if errors.Is(err, ErrCorrupt) || errors.Is(err, ErrClosed) || ctx.Err() != nil {
			return err
		}
		return fmt.Errorf("%w: %w", ErrStorage, err)
	}
	db.collectGarbage()
	return nil
}

// Health returns nil, or the error because of which writes are being refused.
// After a failure that can pass, such as a full disk, it takes about a second to
// notice that writes work again.
func (db *DB) Health() error {
	if err := db.failure(); err != nil {
		return err
	}
	st := db.state.Load()
	if st == nil {
		return ErrClosed
	}
	if err := db.writeErr.Load(); err != nil {
		return *err
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.flushErr != nil && len(st.imm) >= maxImmutables {
		return fmt.Errorf("%w: %w", ErrStorage, db.flushErr)
	}
	return nil
}

// SetReadOnly refuses all writes from now on, until the database is opened again, and
// has Health report the cause. It is what happens by itself after a sync has failed.
func (db *DB) SetReadOnly(cause error) { db.fail(cause) }

// Sync makes everything written so far durable, in every sync mode.
func (db *DB) Sync() error {
	if err := db.enter(); err != nil {
		return err
	}
	defer db.active.Done()
	if err := db.wal.sync(); err != nil {
		db.fail(err)
		return fmt.Errorf("%w: %w", ErrStorage, err)
	}
	return nil
}

// Stats returns current counters.
func (db *DB) Stats() Stats {
	db.mu.Lock()
	defer db.mu.Unlock()
	s := Stats{
		CacheBytes:         db.cache.bytes(),
		BlockReads:         db.cache.reads.Load(),
		WALBytes:           db.wal.size.Load(),
		WALSyncs:           db.wal.syncs.Load(),
		WriteBatches:       db.writeBatches.Load(),
		Writes:             db.writes.Load(),
		Flushes:            db.flushes.Load(),
		FlushFailures:      db.flushFailures,
		Compactions:        db.compactions.Load(),
		CompactionFailures: db.compactFailures,
		WriteFailures:      db.writeFailures.Load(),
		BloomChecks:        db.bloomChecks.Load(),
		BloomSkips:         db.bloomSkips.Load(),
		RecoveredRecords:   db.recoveredRecords,
		RecoveryDropped:    db.recoveryDropped,
	}
	for _, seg := range db.oldSegments {
		s.WALBytes += seg.size
	}
	for _, t := range db.manifest.tables {
		s.Tables++
		s.TableBytes += int64(t.size)
	}
	if st := db.state.Load(); st != nil {
		s.LastSequence = st.visible.Load()
		s.MemtableEntries = int(st.mem.keys.Load())
		s.MemtableBytes = st.mem.bytes.Load()
		s.ImmutableMemtables = len(st.imm)
		for _, t := range st.tables.tables {
			if t.unreadable.Load() {
				s.UnreadableTables++
			}
		}
	}
	return s
}

// Close stops background work, syncs the WAL and releases the lock.
func (db *DB) Close() error {
	db.closeOnce.Do(func() {
		db.qmu.Lock()
		db.closed = true
		db.qmu.Unlock()
		close(db.closing)
		db.active.Wait()
		db.background.Wait()

		err := db.failure()
		if err == nil {
			if db.wal.end > db.wal.size.Load() {
				db.wal.trim() // tidy, but not necessary
			}
			if err = db.wal.sync(); err != nil {
				err = fmt.Errorf("%w: %w", ErrStorage, err)
			}
		}
		db.wal.file.Close()
		db.unref(db.state.Swap(nil).tables)
		db.collectGarbage()
		if unlock := db.lock.Close(); err == nil && unlock != nil {
			err = fmt.Errorf("sider: release lock: %w", unlock)
		}
		db.closeErr = err
	})
	return db.closeErr
}
