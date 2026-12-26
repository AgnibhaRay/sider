// Package engine is Sider's embeddable storage engine: a crash-safe LSM-tree
// key-value store with TTLs, atomic read-modify-write operations and ordered
// prefix scans. See docs/ARCHITECTURE.md for the on-disk format and guarantees.
package engine

import (
	"errors"
	"log/slog"
	"time"

	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

var (
	ErrNotFound      = errors.New("sider: key not found")
	ErrClosed        = errors.New("sider: database is closed")
	ErrLocked        = errors.New("sider: data directory is in use by another process")
	ErrCorrupt       = errors.New("sider: data corruption detected")
	ErrReadOnly      = errors.New("sider: database is read-only after a storage failure")
	ErrStorage       = errors.New("sider: storage write failed")
	ErrKeyTooLarge   = errors.New("sider: key too large")
	ErrValueTooLarge = errors.New("sider: value too large")
	ErrEmptyKey      = errors.New("sider: key is empty")
	ErrNotInteger    = errors.New("sider: value is not an integer or out of range")
	ErrOverflow      = errors.New("sider: increment or decrement would overflow")
	ErrReplica       = errors.New("sider: this is a read-only replica; write to its primary")
	ErrLoading       = errors.New("sider: this replica has not received its data yet")
	ErrLogGone       = errors.New("sider: the log does not go back that far")
)

// SyncMode selects when an acknowledged write is durable.
type SyncMode int

const (
	// SyncAlways fsyncs before acknowledging. Concurrent writes share a sync.
	SyncAlways SyncMode = iota
	// SyncInterval fsyncs in the background; a power loss can lose up to about
	// SyncInterval of acknowledged writes. A process crash loses nothing.
	SyncInterval
	// SyncNever leaves syncing to the OS (WAL only; tables are always synced).
	SyncNever
)

// Options configures Open. The zero value of every field except Dir is usable.
type Options struct {
	Dir             string        // table directory; required
	WALPath         string        // WAL base path; default Dir/sider.wal
	Sync            SyncMode      // default SyncAlways
	SyncInterval    time.Duration // default 100ms, for SyncInterval
	MemtableBytes   int64         // flush threshold; default 8 MiB
	MemtableEntries int           // optional extra flush threshold; 0 = none
	CacheBytes      int64         // table blocks kept in memory; default 32 MiB, negative = none
	MaxKeySize      int           // default 64 KiB
	MaxValueSize    int           // default 16 MiB
	Logger          *slog.Logger  // default slog.Default()
	Mode            Mode          // default Primary; see replica.go
	KeepLogBytes    int64         // of the log to keep for ReadLog; default 0
	FS              vfs.FS        // default vfs.OS(); a test seam
	Now             func() time.Time
}

// Entry is a live key. Tier is "memtable" or "sstable".
type Entry struct {
	Key       string
	Value     []byte
	ExpiresAt time.Time // zero means no expiry
	Tier      string
}

// KeyValue is one write of PutAll.
type KeyValue struct {
	Key   string
	Value []byte
}

// SetOptions controls Set. At most one of NX, XX and IfEqual may be used.
type SetOptions struct {
	TTL     time.Duration // 0 = no expiry (clears an existing one unless KeepTTL)
	KeepTTL bool
	NX      bool    // only if the key does not exist
	XX      bool    // only if the key exists
	IfEqual *[]byte // only if the key exists with exactly this value
}

// ScanOptions selects keys in ascending byte order.
type ScanOptions struct {
	Prefix   string
	After    string // exclusive cursor; "" starts at the beginning
	Limit    int    // 0 = no limit
	KeysOnly bool
}

// Stats is a point-in-time view of the engine.
type Stats struct {
	MemtableEntries    int
	MemtableBytes      int64
	ImmutableMemtables int
	Tables             int
	TableBytes         int64
	CacheBytes         int64  // table blocks in memory
	BlockReads         uint64 // blocks that lookups had to read from the disk
	WALBytes           int64
	WALSyncs           uint64
	WriteBatches       uint64
	Writes             uint64
	Flushes            uint64
	FlushFailures      uint64
	Compactions        uint64
	CompactionFailures uint64
	UnreadableTables   int    // found damaged by a compaction; left as they are
	WriteFailures      uint64 // writes refused because of a storage failure
	BloomChecks        uint64
	BloomSkips         uint64
	RecoveredRecords   uint64
	RecoveryDropped    int64 // bytes of incomplete WAL tail set aside at open
	LastSequence       uint64
}
