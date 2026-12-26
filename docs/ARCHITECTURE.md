# Sider architecture and guarantees

This document is the contract. Code that disagrees with it is a bug in one of the two.

## Packages

| Path | Role |
| --- | --- |
| `main.go` | Server binary. Must stay buildable as `go build -o sider main.go` (single file; PulseNode's CI does this from a fresh clone). |
| `engine/` | Embeddable storage engine. Standard library only. |
| `internal/vfs/` | Filesystem seam: `OS()`, plus fault-injecting and power-loss-simulating filesystems for tests. |
| `internal/replication/` | Keeps replicas up to date: roles, history, record of the group, both ends of the connection. |
| `internal/testport/` | Picks ports for tests. |
| `internal/server/` | TCP (line protocol + RESP2), HTTP gateway, pub/sub, metrics. |
| `client/` | Go client. Standard library only, speaks RESP2. |
| `cmd/sider-cloud/` | Supervisor that runs one engine process per database. |
| `cmd/sider-bench/` | Load generator for Sider and any RESP server. |

The module is `github.com/AgnibhaRay/sider/v2`, targets Go 1.24, and has no dependencies.

## Durability guarantees

1. With `SyncAlways` (default), once a write returns nil its effect survives process death and power loss.
2. A write that returns an error is never reported as successful. After a restart it is either entirely present or entirely absent, never partial.
3. Every batch, including a multi-key `Delete` or `PutAll`, is atomic: readers and a restart after a crash see all of it or none.
4. No stored byte is returned without its checksum having been verified. Corruption is an error, never a wrong value or a silent "not found".
5. If a WAL fsync fails, the engine becomes read-only until restarted (a failed fsync cannot be retried safely). The restart writes the bytes it recovered from the newest segment again and syncs them before it accepts writes, because after a failed fsync the operating system may show data that is not on disk and never write it. Failed syncs of tables, the manifest or a directory are failed flushes or compactions: they are retried with new files (guarantee 6). If a WAL append fails (for example, disk full), it is rolled back by truncation and the engine keeps running; if the rollback fails too, the engine becomes read-only.
   `Health`, and with it `/ready`, reports an error from the first failed append on. Until writes work again the engine makes a test append every second, of 64 KiB or as large as the largest append that failed, so it recovers by itself once there is space. Deletes are appends too, and are refused on a full disk.
6. A failed flush never discards the WAL. The memtable stays readable, the flush is retried with backoff, and writes start failing with `ErrStorage` once too many memtables are waiting.
7. Unreadable WAL tail bytes are copied to a `*.corrupt-<unix-nanos>` file and logged before being cut off. They are never silently dropped. Zeros at the very end are not reported: they are the space reserved for further records (see WAL).

## Write path

Writers queue a request. One goroutine at a time is the leader: it evaluates every queued request in order against an overlay of the pending batch, then the memtables, then the tables; writes one WAL record per request; syncs once; applies the results to the memtable; advances the visible sequence; and wakes the writers. Read-modify-write operations (`Set` with conditions, `PutAll`, `IncrBy`, `Expire`, `DeleteIfEqual`, `ClearPrefix`) are therefore atomic without extra locks. Reads never wait for an fsync.

A write is visible to readers only once it is durable to the level of the sync mode.

One caller can hand over many operations at once with `Run`. They are evaluated in order like those of different callers, each with its own record in the log, and share the sync. It is not a transaction: a crash can leave the first of them without the rest, never the other way around. The server uses it for pipelines.

`ClearPrefix` deletes every key live at the moment it is evaluated. It may be split into several WAL records, so a crash part-way can leave some keys; it returns only when all are durable.

## Files

* `<dir>/LOCK`: exclusive process lock.
* `<dir>/MANIFEST`: live tables oldest to newest, next file number, last flushed sequence, oldest needed WAL segment, the random id of the database, checksum. Replaced atomically: write temp, sync, rename, sync directory. A flush or compaction commits when the rename is durable.
* `<dir>/<number>.sst`: immutable sorted table.
* `<walpath>.<number>`: WAL segments. A segment is deleted only after a manifest that no longer needs it is durable.

Files not named by the manifest are orphans from an interrupted operation and are removed at open. Files the engine does not recognise are left alone.

### WAL

A segment starts with an 8-byte magic, the id of its database (`u64`) and a CRC of both. Then follow records: `crc32c(u32) | length(u32) | payload`. The CRC covers the length and the payload. The payload holds the first sequence number, the operation count and the operations (`kind | key length | value length | expiry unix nanos | key | value`). Lengths are validated before anything is allocated.

The newest segment is kept longer than its records by as much as it holds, between 4 KiB and 256 KiB. The rest is zeros, which the next records overwrite. A file that grows with every write makes each sync wait for the filesystem to record the new length too, which on ext4 took several times as long as the data itself. On Linux a sync of the log is therefore an `fdatasync`, except after a truncation, which needs a full `fsync`. No record starts with a zero length, so after a crash the zeros mark the end. They are cut off when a segment is finished, before the next one is created, and by `Close`. If there is no room for them, writes go on without.

Recovery replays segments in order, skipping sequences already in tables. In the newest segment an invalid record ends recovery there (guarantee 7). In any older segment it is `ErrCorrupt`.

`Open` refuses a WAL path whose segments carry the id of another database, even if they hold no records, and never deletes or overwrites a segment it did not create. Two databases may therefore not share a WAL path. The id is chosen when the first segment is created. A backup has none yet, so each copy of it that is opened becomes a database of its own and does not accept the log of the original or of another copy.

### Tables

Blocks of about 16 KiB of sorted entries, each with a CRC, then an index block (first key, offset, length), a Bloom filter sized at 10 bits per key, and a fixed footer with offsets, entry count, CRC and magic. Index and filter stay in memory; the file stays open. A lookup reads at most one block per table that passes the filter.

Blocks that lookups have read stay in memory, up to `CacheBytes` in all, with the position of each entry. When there is no more room, a block gets in only if it was wanted before not long ago, and replaces one that has not been used lately; so reading a large database once does not push out what is read all the time. Scans and compaction use what is there but add nothing. A block is verified before it is kept, and leaves with its table.

### Compaction

Runs in the background without blocking reads or writes. It merges adjacent runs of similar size so that newer data always shadows older data. Tombstones and expired entries are dropped only when the merge includes the oldest table; otherwise an expired entry becomes a tombstone. Replaced tables are deleted after the manifest is durable and the last reader has finished.

A table with a block that cannot be read is left out of automatic compaction, together with everything older, so that the tables written since are still merged. `Stats` and `/metrics` count such tables. `COMPACT` includes it and fails with `ErrCorrupt`.

## Backups

`Checkpoint` writes an independent database to an empty directory: it flushes the memtables, hard-links the live tables (or copies and syncs them, if links are not possible) and writes a manifest that needs no WAL. The result is one point in time. It holds every write acknowledged before the call, and possibly some made during it. Reads, writes and compaction continue meanwhile; tables that a compaction replaces are kept until the checkpoint has them. The tables are not re-read, so damage already on the disk is copied and found when the copy is read.

With `--backup-dir` the server offers this as `BACKUP [name]` and `POST /api/backup`:

* A backup is made in `<backup-dir>/.partial-<name>`, then renamed to `<backup-dir>/<name>`, and the directory is synced before the reply. Whatever is visible under a valid name is complete.
* A failed backup is removed. One interrupted by a crash is removed at the next start; one interrupted by a shutdown, at once. Nothing else in the directory is ever deleted.
* Names are 1 to 128 of `A-Z a-z 0-9 . - _`, not starting with a dot. An existing name is refused. The default is the UTC time and a random suffix.
* One backup runs at a time; a second request is refused, not queued. It continues if the client that asked disconnects.
* `<backup-dir>/.lock` keeps a second server out. The directory may not be the data directory, be inside it, or contain it or the directory of the WAL. Symbolic links are followed for this check.
* The line protocol, and with it `/api/exec`, has no `BACKUP`.

A database without an id, which is what a backup is, refuses to open if there are segments at its WAL path.

## Replication

[REPLICATION.md](REPLICATION.md) has the guarantees and describes how it works. What the engine contributes:

* `ReadLog(after)` reads the records of the WAL as they are, from any sequence that is still there, and waits for more. It returns a record only once it is durable to the level of the sync mode. Segments that a reader still needs are kept until it has caught up once, up to a limit (`KeepLog`); apart from that, `KeepLogBytes` says how much of the log outlives its flush. A segment that turns out to be damaged counts as gone.
* `Apply(records)` writes such records to the WAL of a replica unchanged, so that both have the same sequence numbers. A record that does not follow the last one is refused.
* `Snapshot(dir)` is a `Checkpoint` together with a reader of the log from exactly that point. `ReadCheckpoint(dir)` reads its files to send them, and checks each block on the way.
* `Install(dir)` replaces everything by a checkpoint. The commit is the manifest, as for a flush. Readers see all of the old or all of the new. A failure can leave either, so whoever calls it has to note beforehand that the origin of the data is uncertain.
* `SetMode`: a `Replica` refuses writes with `ErrReplica`; a `LoadingReplica` refuses reads too, with `ErrLoading`.

`<dir>/REPLICATION` holds the state of the node as JSON followed by a line with its CRC, and is replaced atomically. A database that has never been part of a group has no such file, keeps no extra log and begins no epochs. The directories `incoming` and `outgoing-*` are copies in transit and are removed at the start; `replaced-*` are databases that were replaced although they had something that the primary lacked, and are never removed.

Frames after the answer to `REPLICATE` are `type(u8) | length(u32) | crc32c(u32) | payload`, in both directions. The version is the first argument of `REPLICATE`; a primary refuses one that it does not know.

## Upgrading from v2.1 and earlier

Old data had no checksums or headers: a WAL at exactly `<walpath>` and tables named `sstable_<nanos>[_compacted].db`. `Open` detects them, converts them to the new format, commits the manifest, and only then moves the originals to `<dir>/legacy-backup/`. An interrupted conversion restarts from the originals. Records are length-validated; a WAL that ends mid-record is recovered up to that point and the remainder is reported. The upgrade is one-way: to go back, restore the backup.

A damaged table stops the upgrade with `ErrCorrupt`, naming the file. Zero-filled regions, which a power loss can leave, count as damage. A table torn because v2.1 was killed during `COMPACT` looks the same as real loss, although its inputs are still there; move the named file out of the directory to continue without it.

`Open` does not create an empty database if the parent of its directory or the directory of its WAL holds tables of v2.1: the path is then almost certainly wrong.

## Protocols

One TCP port serves both protocols, chosen from the first byte of a connection: `*` means RESP2, anything else the line protocol. Line breaks before it are skipped. A TLS handshake (0x16) on a port without TLS closes the connection: a web page can put line breaks and commands of its choice inside one.

### Line protocol

Replies are unchanged from v2.1: `OK`, `PONG`, `(nil)`, `CLEARED n`, `PUBLISHED n`, `SUBSCRIBED ch`, `UNSUBSCRIBED ch`, `MESSAGE ch msg`, `ERR ...`, bare integers. PulseNode depends on them. A failed write now returns `ERR` instead of `OK`.

The line protocol cannot carry a newline. A client that sends one has sent two commands, so drivers must reject CR and LF in every argument. `GET` of a value containing a newline (written over RESP) returns `ERR value contains a newline; read it over RESP`. So does a value with a lone CR, because some line readers, Java's among them, end a line there. For the same reason a published message containing CR or LF is withheld from line-protocol subscribers, not counted in `PUBLISHED`, and counted in `sider_pubsub_unrepresentable_total`; RESP subscribers receive it intact.

An empty key and `CLEAR` with an empty prefix are errors.

**Use RESP for untrusted text or binary values.**

### RESP2

Any Redis client works for: `AUTH HELLO PING ECHO QUIT SELECT(0) CLIENT COMMAND INFO DBSIZE GET SET(EX PX EXAT PXAT NX XX KEEPTTL GET IFEQ) SETNX SETEX PSETEX MGET MSET DEL UNLINK DELIFEQ EXISTS EXPIRE PEXPIRE EXPIREAT PEXPIREAT PERSIST TTL PTTL INCR DECR INCRBY DECRBY STRLEN TYPE KEYS SCAN(MATCH COUNT TYPE) SUBSCRIBE UNSUBSCRIBE PUBLISH`, plus Sider's `CLEAR prefix`, `COMPACT` and `BACKUP [name]`, and for replication `REPLICAOF SLAVEOF ROLE WAIT REPLICATION` (and `REPLICATE`, which only replicas send). `ROLE`, `WAIT` and the replication section of `INFO` have the form that Redis gives them. A replica answers writes with `READONLY`, and everything with `LOADING` until it has data. Pipelining is supported, within the limit below. Empty lines between commands are ignored. Unknown commands return `ERR unknown command`. `HELLO 3` returns `NOPROTO`. Most clients then fall back to RESP2; node-redis 6 does not and needs `RESP: 2` in its options.

`internal/server/redis_test.go` compares replies, errors included, with a real `redis-server` and lists the intended differences. Beyond unsupported commands: the empty key is refused, `EXPIRE` has no `NX`/`XX`/`GT`/`LT`, and `PING` works before authentication.

`MSET` is atomic. `MGET`, `EXISTS` and `KEYS` read key by key or page by page, not from one snapshot.

`SCAN` goes in key order and returns every key present throughout exactly once. A cursor is a random number that the server maps to the last key examined. The table is bounded (16384 cursors, 16 MiB, least recently used evicted) and does not survive a restart; an unknown cursor is an error, never a shortened scan. A page can hold one key more than `COUNT` if data from v2.1 contains the empty key.

Replies to a pipeline are batched, and flushed at least every 100 ms while it runs, unless a single command or commit takes longer. A client may send a whole pipeline before it reads: up to 64 MiB of replies wait in memory. Beyond that the server stops reading commands until the client has read some, and disconnects it, with a log line and `sider_stuck_clients_dropped_total`, if it accepts nothing for 30 seconds.

Consecutive writes of a pipeline are gathered as long as the client has sent more, up to 4096 commands or 4 MiB, and then committed with one sync. Their replies follow when that is done, so an `OK` means as much as it does without a pipeline. Reads of one key (`GET`, `TTL`, `STRLEN`, `TYPE`) that come between them are part of the batch and see the writes before them. Any other command first commits what has been gathered. A client that sends one command at a time is not kept waiting for more. Over TLS and on Windows, a batch is no larger than what one read of the connection returns (8 KiB). The line protocol and HTTP do not gather.

Pub/sub is at-most-once and in memory. A subscriber that falls too far behind is disconnected rather than allowed to block publishers.

## Network security

* TCP and HTTP listen on loopback by default. Listening more widely without a token logs a prominent warning.
* With a token set, everything except `PING`, `AUTH`, `HELLO`, `QUIT` and HTTP `/health` and `/ready` requires it. HTTP uses `Authorization: Bearer <token>`. Tokens are compared in constant time and can come from the environment or a file so they do not show in process listings.
* Request sizes and connection counts are bounded. `--max-clients` is lowered at startup if the limit on open files would leave the engine fewer than 256. Idle time is unlimited unless `--idle-timeout` is set.
* A TCP client that has not authenticated has 30 seconds to do so, and at most 16 KiB per command and of waiting replies. When all connections are taken, a new one replaces the oldest that has not authenticated. An HTTP request without a valid `Authorization` header may have a body of 16 KiB; only `/api/exec` accepts one at all, because the token may be inside.
* Browsers get no CORS access unless origins are configured. Without a token, HTTP requests with an `Origin` that is not configured are refused, and so are requests to a loopback address whose `Host` is a name other than `localhost` (DNS rebinding). `/health` and `/ready` are exempt.
* TLS is available on both listeners, and for the connection of a replica to its primary, which verifies the certificate.
* Whoever has the token can use `REPLICAOF`, which makes the server connect to any address and send it the token. `--replication=false` turns that off; sider-cloud does so for its databases.
