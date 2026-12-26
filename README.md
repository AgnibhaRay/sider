<p align="center">
  <img src=".github/assets/sider-banner.svg" alt="Sider, an open-source project from Boxkeel" width="800" />
</p>

Sider is a persistent key-value store with TTLs, atomic operations, prefix deletes and pub/sub. It is one Go binary with no dependencies. Redis clients can talk to it, and Go programs can embed the storage engine directly. It is an open-source project from Boxkeel, made and maintained by [Agnibha Ray](https://github.com/AgnibhaRay).

It stores data in a log-structured merge tree: writes go to a write-ahead log and an in-memory table, which is flushed to sorted, checksummed files that are merged in the background. The dataset may be larger than memory.

## Guarantees and limits

What it promises, by default (`--sync always`):

* An acknowledged write survives a crash of the process and a power loss, as far as the disk honours fsync. Concurrent writes share a sync.
* A write that fails is reported as an error, and no write is ever half applied. `MSET` and multi-key `DEL` are atomic.
* `INCR`, `SET` with `NX`, `XX` or `IFEQ`, `DELIFEQ` and `EXPIRE` are atomic read-modify-write operations.
* Every stored byte is checksummed. Damage is reported as an error, never returned as a value or as a missing key.
* If the log cannot be synced, the server stops accepting writes and says so, on `/ready` too, until it is restarted. If the disk is full, writes fail until there is space again.

What it does not do:

* **No automatic failover and no sharding.** Other machines can hold [live copies](#several-machines) that serve reads and take over when you say so. Copying is asynchronous: if the primary is lost, so are the writes that no copy had yet. Every server holds all the data. Without a copy, losing the machine means losing everything since the last backup.
* **Strings only.** No lists, hashes, sets, streams, scripts or `MULTI`. One database.
* **Pub/sub is at most once and in memory.** A message reaches the subscribers connected at that moment. A subscriber that disconnects or falls too far behind misses messages.
* **No eviction.** There is no memory or disk limit after which old keys are dropped. Expired keys disappear at once for readers; compaction reclaims their space later.
* **Memory grows with the data.** The block index and Bloom filters of every table stay in memory, plus up to five in-memory tables of `--memtable-bytes` and `--cache-bytes` of what is read most, plus the requests and replies in transit. Values stay on disk. See [Memory](#memory).
* `DBSIZE` and `KEYS` read all keys. Compaction can temporarily need as much free disk space as the data takes.
* **Backups are full copies, made on request** ([below](#backup-and-restore)). Nothing schedules them, deletes old ones or copies them to another machine, and there is no recovery to a point between two backups.

[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) states the guarantees precisely and describes the file formats.

## Quick start

```bash
go build -o sider main.go   # Go 1.24 or newer
./sider                     # clients on 127.0.0.1:4000, HTTP on 127.0.0.1:4001
```

```console
$ redis-cli -p 4000
127.0.0.1:4000> SET session:42 alice EX 300
OK
127.0.0.1:4000> TTL session:42
(integer) 300
127.0.0.1:4000> CLEAR session:
(integer) 1
```

Data goes to `./data` and `./sider.wal.*` unless told otherwise. To accept connections from other machines, set a token and an address:

```bash
openssl rand -hex 32 > token
./sider --auth-token-file token --port :4000 --tls-cert cert.pem --tls-key key.pem
```

## Clients

### Redis clients

Any client that speaks RESP2 works, with the token as password:

```python
import redis  # pip install redis
db = redis.Redis(port=4000, password="...", protocol=2)
db.set("greeting", "hello", ex=60)
```

The writes that are in the pipeline when it reaches the server share disk syncs, so one connection can store thousands of values in the time of a few. A pipeline can have any number of commands, but no more than 64 MiB of replies should be waiting while the client is still sending; split it if there can be more. Most clients send all of it before they read, and would block.

Newer clients ask for RESP3, which Sider refuses. redis-cli, redis-py, go-redis and ioredis then use RESP2 by themselves. node-redis 6 does not: pass `RESP: 2` to `createClient`.

### Go

```go
kv, err := client.New(client.Options{Addr: "127.0.0.1:4000", Token: token})
if err != nil {
	return err
}
defer kv.Close()
if _, err := kv.Set(ctx, "greeting", []byte("hello"), client.SetOptions{TTL: time.Minute}); err != nil {
	return err
}
value, err := kv.Get(ctx, "greeting") // client.ErrNil if missing
```

`github.com/AgnibhaRay/sider/v2/client` has pooling, pipelines, JSON helpers, leases and subscriptions that reconnect and report gaps. [docs/GO_CLIENT.md](docs/GO_CLIENT.md) covers it, with patterns for caching in front of Postgres and feeding server-sent events.

### Embedding the engine

```go
db, err := engine.Open(engine.Options{Dir: "data"})
if err != nil {
	return err
}
defer db.Close()
if err := db.Put("greeting", []byte("hello"), time.Minute); err != nil {
	return err
}
entry, err := db.Get("greeting") // engine.ErrNotFound if missing
```

`github.com/AgnibhaRay/sider/v2/engine` is the whole storage engine. One process at a time may open a directory.

### Python and Java drivers

Single files without dependencies, for projects that do not want a Redis client.

```python
# cp py-driver.py yourproject/sider.py
from sider import SiderClient

with SiderClient("localhost", 4000, token="...") as client:
    client.put_with_ttl("session:42", 60, "alice")
    client.get("session:42")    # None if missing; errors raise SiderError
    with client.subscribe("events") as messages:
        for message in messages:
            print(message)
```

`SiderCLI.java` (Java 17) contains the class `SiderCLI.SiderClient` with the same methods, for example `putWithTtl`. Neither driver supports TLS. A lost subscription raises an error; it does not resubscribe, because messages would have been missed. Run either file by itself for an interactive prompt.

## Protocols

The port serves both protocols and tells them apart by the first byte.

**RESP2**, for Redis clients and for anything binary or untrusted:

| | |
| --- | --- |
| Values | `GET` `SET` (`EX` `PX` `EXAT` `PXAT` `KEEPTTL` `NX` `XX` `IFEQ` `GET`) `SETNX` `SETEX` `PSETEX` `MGET` `MSET` `STRLEN` `INCR` `DECR` `INCRBY` `DECRBY` |
| Keys | `DEL` `UNLINK` `DELIFEQ` `EXISTS` `TYPE` `KEYS` `SCAN` (`MATCH` `COUNT` `TYPE`) `DBSIZE` |
| Expiry | `EXPIRE` `PEXPIRE` `EXPIREAT` `PEXPIREAT` `PERSIST` `TTL` `PTTL` |
| Pub/sub | `SUBSCRIBE` `UNSUBSCRIBE` `PUBLISH` |
| Connection | `AUTH` `HELLO` `PING` `ECHO` `QUIT` `SELECT 0` `CLIENT` `COMMAND` `INFO` |
| Replication | `REPLICAOF host port` `REPLICAOF NO ONE` `ROLE` `WAIT` `REPLICATION STATUS` `REPLICATION FORGET node` |
| Sider's own | `CLEAR prefix` (delete every key with the prefix; `CLEAR ""` deletes all) `COMPACT` `BACKUP [name]` |

**Line protocol**, for `nc` and existing v2.1 clients. One command per line; the last argument may contain spaces but nothing can contain a newline, so never build a line from untrusted text.

| Command | Reply |
| --- | --- |
| `PUT key value`, `PUTEX key seconds value` | `OK` |
| `GET key` | the value, or `(nil)` |
| `DEL key` | `OK`, whether or not it existed |
| `EXPIRE key seconds` | `1`, or `0` if the key does not exist |
| `TTL key` | seconds left, `-1` without expiry, `-2` if missing |
| `CLEAR prefix` | `CLEARED n` |
| `PUBLISH channel message` | `PUBLISHED n` |
| `SUBSCRIBE channel`, `UNSUBSCRIBE channel` | `SUBSCRIBED channel`, `UNSUBSCRIBED channel`, then `MESSAGE channel message` |
| `REPLICAOF host port`, `REPLICAOF NO ONE` | `OK` |
| `AUTH token`, `PING`, `INFO`, `COMPACT` | |

Failures are answered with `ERR ...`.

**HTTP**, on its own port. With a token set, send `Authorization: Bearer <token>`.

| Endpoint | |
| --- | --- |
| `GET /health`, `GET /ready` | Process is up; engine accepts writes, or, on a replica, has data to serve. No token needed. |
| `GET /metrics` | Prometheus |
| `GET /api/stats`, `GET /api/keys?q=&limit=&cursor=` | JSON |
| `POST /api/exec` | `{"command": "GET key"}`, a line-protocol command; the answer is in `response`, as base64 with `"response_encoding": "base64"` if it is not valid UTF-8 |
| `POST /api/backup` | [Make a backup](#backup-and-restore); optional body `{"name": "nightly"}` |
| `GET /api/replication` | The role of this server and [the record](docs/REPLICATION.md) of all others in its group |
| `POST /api/replication/role`, `POST /api/replication/forget` | `{"primary": "host:port"}` follows that server, `{"primary": ""}` promotes this one; `{"node": "..."}` removes a replica from the record |
| `GET /api/events` (also `/api/monitor`), `GET /ws/monitor` | Executed commands as they happen, without values |

## Configuration

Each flag can also be set as an environment variable; the flag wins.

| Flag | Environment | Default | |
| --- | --- | --- | --- |
| `--port` | `SIDER_PORT` | `127.0.0.1:4000` | `4000` is loopback only, `:4000` all interfaces |
| `--http-port` | `SIDER_HTTP_PORT` | `127.0.0.1:4001` | Empty disables HTTP |
| `--data-dir` | `SIDER_DATA_DIR` | `data` | Tables |
| `--wal-file` | `SIDER_WAL_FILE` | `sider.wal` | Log; files are named `<path>.<number>` |
| `--backup-dir` | `SIDER_BACKUP_DIR` | | Where backups go. Empty disables them. Not inside the data directory, not shared with another server |
| `--auth-token` | `SIDER_AUTH_TOKEN` | | As a flag it shows in process listings |
| `--auth-token-file` | `SIDER_AUTH_TOKEN_FILE` | | File containing the token |
| `--sync` | `SIDER_SYNC` | `always` | `interval`: a power loss can lose about the last `--sync-interval`. `never`: up to the operating system. Neither loses anything when only the process dies. |
| `--sync-interval` | `SIDER_SYNC_INTERVAL` | `100ms` | |
| `--memtable-bytes` | `SIDER_MEMTABLE_BYTES` | `8388608` | Flush the in-memory table at this size |
| `--cache-bytes` | `SIDER_CACHE_BYTES` | `33554432` | Keep this much of what is read most in memory; 0 is off |
| `--memtable-limit` | `SIDER_MEMTABLE_LIMIT` | `0` | Also flush at this many keys; 0 is off |
| `--max-clients` | `SIDER_MAX_CLIENTS` | `10000` | Per port. Lowered, with a warning, if the limit on open files (`ulimit -n`) is too small for it |
| `--idle-timeout` | `SIDER_IDLE_TIMEOUT` | `0` | Disconnect idle clients, except subscribers; 0 is never. With a token set, a client always has 30 seconds to authenticate |
| `--tls-cert`, `--tls-key` | `SIDER_TLS_CERT`, `SIDER_TLS_KEY` | | PEM files; enables TLS on both ports |
| `--cors-origins` | `SIDER_CORS_ORIGINS` | | Browser origins that may use the HTTP API |
| `--name` | `SIDER_NAME` | `sider-primary` | Shown in stats, and to the other servers of a group |
| `--replica-of` | `SIDER_REPLICA_OF` | | `host:port` of the primary to follow. This server is then a read-only replica |
| `--advertise` | `SIDER_ADVERTISE` | as seen by the primary | `host:port` at which clients reach this replica, for the record |
| `--primary-tls`, `--primary-tls-ca` | `SIDER_PRIMARY_TLS`, `SIDER_PRIMARY_TLS_CA` | | Connect to the primary with TLS; a PEM file with authorities to trust |
| `--replica-log-bytes` | `SIDER_REPLICA_LOG_BYTES` | `268435456` | Log to keep for replicas that are away, once there are any. Up to four times as much while one gets a copy or catches up |
| `--replication` | `SIDER_REPLICATION` | `true` | `false` refuses replicas and `REPLICAOF` |
| `--log-format` | `SIDER_LOG_FORMAT` | `text` | or `json` |

Keys may be up to 64 KiB and values up to 16 MiB.

## Several machines

```bash
./sider --name db1 --port :4000 --auth-token-file token                          # on db1
./sider --name db2 --port :4000 --auth-token-file token --replica-of db1:4000    # on db2, db3, ...
```

A replica gets a copy of everything and then each write as soon as it is on the primary's disk. It serves reads and refuses writes. The primary remembers every replica, across restarts, with where it is and how far it got: `GET /api/replication` shows it. If the primary is lost, promote a replica with `REPLICAOF NO ONE` and point the others to it with `REPLICAOF db2 4000`. After a write, `WAIT 1 1000` waits until a replica has it.

[docs/REPLICATION.md](docs/REPLICATION.md) says what you can rely on, what to do when the primary is lost, and what to monitor. Read it before you depend on this.

## Operations

### Backup and restore

Start the server with `--backup-dir`, then ask for a backup over either port while it runs. The reply is the name, sent once the backup is complete and on disk:

```console
$ ./sider --backup-dir backups --auth-token-file token &
$ redis-cli -p 4000 -a "$(cat token)" --no-auth-warning BACKUP nightly
"nightly"
$ curl -X POST -H "Authorization: Bearer $(cat token)" http://127.0.0.1:4001/api/backup
{"name":"20261224T150405Z-3f9a1c2e"}
```

A backup is a directory, `backups/nightly`, that holds the whole database at one moment, including every write acknowledged before you asked. Other clients are not held up. Names consist of letters, digits, dots, dashes and underscores; an existing name is refused.

**Copy it to another machine.** If `--backup-dir` is on the same filesystem as the data, the backup consists of hard links: it is quick and takes little space, but it is the same bytes on the same disk, and is lost or damaged with them. It protects against mistakes, not against losing the disk.

```bash
rsync -a backups/nightly/ backup-host:/srv/sider/nightly/
rm -r backups/nightly      # old backups keep space in use that compaction would have freed
```

On another filesystem the server makes a full copy, which takes longer: give the client a generous timeout. If the client gives up, the server finishes the backup anyway.

To restore, stop the server and start one on a **copy** of the backup. Neither the new directory nor the new `--wal-file` may exist yet:

```bash
cp -R /srv/sider/nightly restored
./sider --data-dir restored --wal-file restored.wal
```

A backup needs no log. The server refuses to start if `--wal-file` points to the log of another database, so an old log is never mixed in, and trying a restore next to the running server cannot harm it. If the restored copy is to take the place of the original, with the same `--wal-file`, first move the old `sider.wal.*` files away together with the old data directory. Do not point `--data-dir` at the backup itself, because the server would change it. Try a restore before you need one.

A program that embeds the engine can call `db.Checkpoint(ctx, dir)`, which makes the same thing. Copying the data directory of a running server by hand does not give a usable backup.

### Monitoring

Scrape `/metrics` and alert on:

* `sider_read_only` = 1, or `/ready` failing: writes are being refused. `sider_write_failures_total` counts them. `/ready` says why:
  * `storage write failed`: usually the disk is full. Add space; the server continues by itself within seconds. Deleting keys does not help, because `DEL` and `CLEAR` have to be written too and are refused as well.
  * `database is read-only after a storage failure`: the log could not be synced. Fix the disk, then restart.
* `sider_flush_failures_total` or `sider_compaction_failures_total` rising: also usually a full disk.
* `sider_unreadable_tables` > 0: a table is damaged. Reads of the keys in the damaged part fail and the rest works, but the space of old versions in this table and older ones is no longer reclaimed. Check the disk, and restore a backup that you had copied to another one: a backup on the same disk shares the damaged file.
* `sider_recovery_dropped_bytes` > 0 after a start: the log had a damaged tail. It was set aside in a `*.corrupt-*` file. After a power loss this is normal for writes that were never acknowledged.
* `sider_backup_failures_total` rising, or no recent backup: `time() - max_over_time(sider_backup_last_success_timestamp_seconds[2d]) > 86400`. The gauge starts at 0 when the server does. Both exist only with `--backup-dir`.
* With replicas: see [docs/REPLICATION.md](docs/REPLICATION.md#monitoring).
* `sider_pubsub_slow_subscribers_dropped_total` rising: subscribers cannot keep up.
* `sider_stuck_clients_dropped_total` rising: clients send without reading the replies. Usually the pipelines are too large.

If reads are slow, compare `sider_block_reads_total` with the reads: each one is a read of the disk (or of the file cache of the kernel) that a larger `--cache-bytes` may save.

### Memory

As a rule of thumb the process needs (5 x `--memtable-bytes` + `--cache-bytes` + clients writing or reading at once x value size) x 2, plus about 1.5 bytes per key and 10 MB per GB of data for filters and indexes. The factor 2 is for the garbage collector. With the defaults and small values that is about 145 MB; with 50 clients writing 1 MB values, about 245 MB. A client that pipelines without reading can hold another 64 MiB of replies.

**Give a container at least twice that.** Its limit also counts file data that the kernel has yet to write to disk, and the kernel kills the server if both do not fit. With those 50 clients writing without pause, 512 MB was enough in every test and 256 MB was not. Setting `GOMEMLIMIT` did not prevent the kills, because it only covers the process.

If strangers can reach the ports, also lower `--max-clients`: a connection can cost up to about 130 KiB before it has authenticated.

### Upgrading from 2.2

Replace the binary and restart. Nothing is converted. The process needs about 65 MB more memory with the defaults, and `REPLICAOF` is new: see the top of [CHANGELOG.md](CHANGELOG.md).

### Upgrading from 2.1

Back up, stop the old server, and start the new one with the same `--data-dir` and `--wal-file`. The first start converts the files and then moves the originals to `<data-dir>/legacy-backup`, which you can delete once satisfied. This needs free space for a second copy, and 2.1 cannot read the result. If the paths are wrong, so that the new server would start empty next to the old tables, it refuses to start.

Before that, read the breaking changes in [CHANGELOG.md](CHANGELOG.md). The most likely to matter: the server now listens on loopback only unless `--port` says otherwise, and HTTP now requires the token.

### Docker

```bash
SIDER_AUTH_TOKEN=$(openssl rand -hex 32) docker compose up -d
```

[docker-compose.yml](docker-compose.yml) refuses to start without a token and publishes the ports on loopback. Data is in the volume `/data`; a bind-mounted directory must be writable by uid 10001. For backups, mount a volume at `/backups` and set `SIDER_BACKUP_DIR=/backups`; docker-compose.yml has the lines to uncomment. A volume counts as another filesystem, so these are full copies, but usually still on the same disk. Coming from a 2.1 image, follow the steps at the top of [docker-compose.yml](docker-compose.yml) or the [Dockerfile](Dockerfile) first. **Do not run `docker compose up` before that:** it removes the old container, and the log of 2.1 was inside it.

### Many databases on one machine

`cmd/sider-cloud` runs one server process per database, restarts them if they crash, and offers an HTTP API to create, inspect and delete them. `POST /api/databases/{id}/token` replaces a database's token: it restarts the database and answers with the new token once the old one no longer works. It answers 409 if a process left by a killed supervisor still accepts the old one. It does not make backups, and its databases cannot have replicas. It listens on loopback and requires an admin token (`--admin-token-file` or `SIDER_CLOUD_ADMIN_TOKEN`; otherwise it generates one). Run it with `--help` for the flags.

## Performance

Measure on your own disk. With `--sync always`, write throughput is mostly decided by how fast the disk completes an fsync and how many clients write at once.

```bash
go run ./cmd/sider-bench --target sider=127.0.0.1:4000,token --clients 50 --duration 10s
```

It works against any RESP server, checks every reply, and prints the durability setting it measured.

## Development

```bash
go test -race ./...                                           # about 90 seconds
SIDER_TORTURE_SECONDS=60 go test -timeout 20m -run Torture ./engine   # longer crash and fault tests
drivers/test.sh                                               # Python and Java drivers
drivers/integration.sh HOST PORT [TOKEN]                      # drivers against a running server
```

The engine is tested by simulating a power loss at every filesystem operation, injecting disk faults, killing a real process and flipping bits in its files. Replication is tested with servers that crash, lose their connections and replace each other at random. If `redis-server` 8.4 or newer is installed, the server's replies are compared with it. `main.go` must stay buildable as a single file, because deployments build it that way.

The website and console are in `web/`.

## Licence

[MIT](LICENSE)
