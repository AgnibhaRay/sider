# Sider architecture and guarantees

This document is the contract. Code that disagrees with it is a bug in one of the two.

## Packages

| Path | Role |
| --- | --- |
| `main.go` | Server binary. Must stay buildable as `go build -o sider main.go` (single file; PulseNode's CI does this from a fresh clone). |
| `engine/` | Embeddable storage engine. Standard library only. |
| `internal/vfs/` | Filesystem seam: `OS()`, plus fault-injecting and power-loss-simulating filesystems for tests. |
| `internal/server/` | TCP (line protocol + RESP2), HTTP gateway, pub/sub, metrics. |
| `client/` | Go client. Standard library only, speaks RESP2. |
| `cmd/sider-cloud/` | Supervisor that runs one engine process per database. |
| `cmd/sider-bench/` | Load generator for Sider and any RESP server. |

The module is `github.com/AgnibhaRay/sider/v2`, targets Go 1.24, and has no dependencies.

## Durability guarantees

1. With `SyncAlways` (default), once a write returns nil its effect survives process death and power loss.
2. A write that returns an error is never reported as successful. After a restart it is either entirely present or entirely absent, never partial.
3. Every batch is atomic across a crash.
4. No stored byte is returned without its checksum having been verified. Corruption is an error, never a wrong value or a silent "not found".
5. If an fsync fails, the engine becomes read-only until restarted (a failed fsync cannot be retried safely). If a WAL append fails (for example, disk full), it is rolled back by truncation and the engine keeps running; if the rollback fails too, the engine becomes read-only.
6. A failed flush never discards the WAL. The memtable stays readable, the flush is retried with backoff, and writes start failing with `ErrStorage` once too many memtables are waiting.
7. Unreadable WAL tail bytes are copied to a `*.corrupt-<unix-nanos>` file and logged before being cut off. They are never silently dropped.

## Write path

Writers queue a request. One goroutine at a time is the leader: it evaluates every queued request in order against an overlay of the pending batch, then the memtables, then the tables; writes one WAL record per request; syncs once; applies the results to the memtable; advances the visible sequence; and wakes the writers. Read-modify-write operations (`Set` with conditions, `IncrBy`, `Expire`, `DeleteIfEqual`, `ClearPrefix`) are therefore atomic without extra locks. Reads never wait for an fsync.

A write is visible to readers only once it is durable to the level of the sync mode.

`ClearPrefix` deletes every key live at the moment it is evaluated. It may be split into several WAL records, so a crash part-way can leave some keys; it returns only when all are durable.

## Files

* `<dir>/LOCK`: exclusive process lock.
* `<dir>/MANIFEST`: live tables oldest to newest, next file number, last flushed sequence, oldest needed WAL segment, checksum. Replaced atomically: write temp, sync, rename, sync directory. A flush or compaction commits when the rename is durable.
* `<dir>/<number>.sst`: immutable sorted table.
* `<walpath>.<number>`: WAL segments. A segment is deleted only after a manifest that no longer needs it is durable.

Files not named by the manifest are orphans from an interrupted operation and are removed at open. Files the engine does not recognise are left alone.

### WAL

An 8-byte magic, then records: `crc32c(u32) | length(u32) | payload`. The CRC covers the length and the payload. The payload holds the first sequence number, the operation count and the operations (`kind | key length | value length | expiry unix nanos | key | value`). Lengths are validated before anything is allocated.

Recovery replays segments in order, skipping sequences already in tables. In the newest segment an invalid record ends recovery there (guarantee 7). In any older segment it is `ErrCorrupt`.

### Tables

Blocks of about 16 KiB of sorted entries, each with a CRC, then an index block (first key, offset, length), a Bloom filter sized at 10 bits per key, and a fixed footer with offsets, entry count, CRC and magic. Index and filter stay in memory; the file stays open. A lookup reads at most one block per table that passes the filter.

### Compaction

Runs in the background without blocking reads or writes. It merges adjacent runs of similar size so that newer data always shadows older data. Tombstones and expired entries are dropped only when the merge includes the oldest table; otherwise an expired entry becomes a tombstone. Replaced tables are deleted after the manifest is durable and the last reader has finished.

## Upgrading from v2.1 and earlier

Old data had no checksums or headers: a WAL at exactly `<walpath>` and tables named `sstable_<nanos>[_compacted].db`. `Open` detects them, converts them to the new format, commits the manifest, and only then moves the originals to `<dir>/legacy-backup/`. An interrupted conversion restarts from the originals. Records are length-validated; a WAL that ends mid-record is recovered up to that point and the remainder is reported. The upgrade is one-way: to go back, restore the backup.

## Protocols

One TCP port serves both protocols, chosen from the first byte of a connection: `*` means RESP2, anything else the line protocol.

### Line protocol

Replies are unchanged from v2.1: `OK`, `PONG`, `(nil)`, `CLEARED n`, `PUBLISHED n`, `SUBSCRIBED ch`, `UNSUBSCRIBED ch`, `MESSAGE ch msg`, `ERR ...`, bare integers. PulseNode depends on them. A failed write now returns `ERR` instead of `OK`.

The line protocol cannot carry a newline. A client that sends one has sent two commands, so drivers must reject CR and LF in every argument. `GET` of a value containing a newline (written over RESP) returns `ERR value contains a newline; read it over RESP`.

**Use RESP for untrusted text or binary values.**

### RESP2

Any Redis client works for: `AUTH HELLO PING ECHO QUIT SELECT(0) CLIENT COMMAND INFO DBSIZE GET SET(EX PX EXAT PXAT NX XX KEEPTTL GET IFEQ) SETNX SETEX PSETEX MGET MSET DEL UNLINK DELIFEQ EXISTS EXPIRE PEXPIRE EXPIREAT PEXPIREAT PERSIST TTL PTTL INCR DECR INCRBY DECRBY STRLEN TYPE KEYS SCAN(MATCH COUNT TYPE) SUBSCRIBE UNSUBSCRIBE PUBLISH`, plus Sider's `CLEAR prefix` and `COMPACT`. Pipelining is supported. Unknown commands return `ERR unknown command`. `HELLO 3` returns `NOPROTO` so clients fall back to RESP2.

Pub/sub is at-most-once and in memory. A subscriber that falls too far behind is disconnected rather than allowed to block publishers.

## Network security

* TCP and HTTP listen on loopback by default. Listening more widely without a token logs a prominent warning.
* With a token set, everything except `PING`, `AUTH`, `HELLO`, `QUIT` and HTTP `/health` and `/ready` requires it. HTTP uses `Authorization: Bearer <token>`. Tokens are compared in constant time and can come from the environment or a file so they do not show in process listings.
* Request sizes, connection counts and idle time are bounded.
* Browsers get no CORS access unless origins are configured.
* TLS is available on both listeners.
