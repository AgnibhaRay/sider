package engine

import (
	"context"
	"time"
)

// DB is an open database. All methods are safe for concurrent use.
type DB struct{}

// Open opens or creates a database, recovering the WAL and converting data
// written by Sider v2.1 and earlier.
func Open(opts Options) (*DB, error) { panic("not implemented") }

// Get returns ErrNotFound for absent and expired keys.
func (db *DB) Get(key string) (Entry, error) { panic("not implemented") }

// Put stores value; ttl 0 means no expiry.
func (db *DB) Put(key string, value []byte, ttl time.Duration) error { panic("not implemented") }

// Set is Put with conditions; it reports whether the value was written.
func (db *DB) Set(key string, value []byte, opts SetOptions) (bool, error) { panic("not implemented") }

// Delete removes keys atomically and returns how many existed.
func (db *DB) Delete(keys ...string) (int, error) { panic("not implemented") }

// DeleteIfEqual removes key only if its value equals expected.
func (db *DB) DeleteIfEqual(key string, expected []byte) (bool, error) { panic("not implemented") }

// Expire sets an absolute expiry. A time in the past deletes the key.
func (db *DB) Expire(key string, at time.Time) (bool, error) { panic("not implemented") }

// Persist removes the expiry and reports whether there was one.
func (db *DB) Persist(key string) (bool, error) { panic("not implemented") }

// IncrBy atomically adds delta to an integer value, creating it at 0. TTL is kept.
func (db *DB) IncrBy(key string, delta int64) (int64, error) { panic("not implemented") }

// ClearPrefix deletes every live key with the prefix and returns the count.
func (db *DB) ClearPrefix(prefix string) (int, error) { panic("not implemented") }

// Scan returns live entries in key order and the cursor for the next page
// ("" when done).
func (db *DB) Scan(opts ScanOptions) (entries []Entry, next string, err error) {
	panic("not implemented")
}

// Count returns the number of live keys with the prefix. It is O(n).
func (db *DB) Count(prefix string) (int, error) { panic("not implemented") }

// Flush persists all memtables to tables.
func (db *DB) Flush(ctx context.Context) error { panic("not implemented") }

// Compact flushes and merges every table into one, dropping dead data.
func (db *DB) Compact(ctx context.Context) error { panic("not implemented") }

// Checkpoint writes a consistent, independently openable copy to dir, which
// must not exist or must be empty.
func (db *DB) Checkpoint(ctx context.Context, dir string) error { panic("not implemented") }

// Health returns nil, or the error that stopped the engine accepting writes.
func (db *DB) Health() error { panic("not implemented") }

// Stats returns current counters.
func (db *DB) Stats() Stats { panic("not implemented") }

// Close stops background work, syncs the WAL and releases the lock.
func (db *DB) Close() error { panic("not implemented") }
