# Changelog

## 2.3.0 (2026-12-26)

Sider can run on several machines, and one connection can write as fast as many.

### Before you upgrade from 2.2

* Nothing is converted. Replace the binary and restart. 2.2 can still open the data, unless the server has become part of a group with replicas.
* **The process needs more memory**: about 145 MB with the defaults instead of 80, because it keeps what is read most in memory. `--cache-bytes 0` turns that off.
* **A client with the token can make the server follow another one**, with `REPLICAOF`, which replaces its data. If you give the token to people you do not trust with that, start the server with `--replication=false`. sider-cloud does so for its databases.

### Faster

* **Pipelined writes share a disk sync.** Before, each `SET` in a pipeline waited for its own. One connection can now write as fast as many.
* **On Linux, a write that waits for the disk takes a fraction of the time.** The log now reserves space ahead, so that a sync does not have to record a new file length. With one client and no pipeline, `SET` went from 1,800 to 9,300 per second on ext4 in Docker. Expect less on disks that are slow to flush, and no change on macOS.
* **Reads of keys that are on disk come from a cache in memory.** `--cache-bytes` (default 32 MiB, 0 turns it off) is its size. The process needs up to twice that much more memory. New metrics: `sider_cache_bytes` and `sider_block_reads_total`.
* RESP commands cost less: a `GET` makes 2 allocations instead of 14.

### Added

* **Replication.** `--replica-of host:port` makes a server a read-only replica that follows a primary, and `REPLICAOF NO ONE` promotes it. The primary keeps a record of all replicas, `GET /api/replication`. Replicas that were away continue where they were. New commands: `REPLICAOF`, `SLAVEOF`, `ROLE`, `WAIT`, `REPLICATION`. There is no automatic failover. See [docs/REPLICATION.md](docs/REPLICATION.md).
* `INFO` over RESP has a replication section, in the form that tools for Redis expect.
* `engine`: `ReadLog`, `Apply`, `Snapshot`, `ReadCheckpoint`, `Install`, `SetMode`, `KeepLog`, `Sync` and `SetReadOnly`, on which replication is built.
* `engine`: `Run` does many operations with one sync, and `View` is `Get` without copying the value. `Options.CacheBytes`, `Stats.CacheBytes` and `Stats.BlockReads`.

## 2.2.0 (2026-12-25)

The engine, the server, the drivers and the supervisor were rewritten. Data from 2.1 and earlier is converted on the first start; see "Upgrading" in the README.

### Security

* **Replace the token of any sider-cloud database made with 2.1.** The token and the address of a real one were in the source of the website and of sider-bench, and are still in the Git history. Upgrading does not change tokens. Once upgraded, use `POST /api/databases/{id}/token`.

### Breaking changes

* **Loopback by default.** The server listens on `127.0.0.1:4000` and `127.0.0.1:4001` instead of all interfaces. Pass `--port :4000` (and `--http-port :4001`) to be reachable from other machines, and set a token.
* **HTTP requires the token.** With a token set, everything except `/health` and `/ready` needs `Authorization: Bearer <token>`. Before, `/api/stats`, `/api/keys` and the monitor streams were open to anyone.
* **No CORS by default.** Browser origins must be listed in `--cors-origins`. Without a token, requests from other origins are refused.
* **The file formats changed.** 2.1 cannot open converted data. The originals are kept in `<data-dir>/legacy-backup`. The log is now `<wal-file>.<number>`.
* **Failed writes return `ERR`.** 2.1 answered `OK` even when nothing had reached the disk.
* **Python and Java drivers.** A missing key is `None` or `null`, not the string `"(nil)"`. Errors raise exceptions instead of being returned as text, also when connecting. They default to `localhost` and need a 2.2 server.
* **Module path.** It is now `github.com/AgnibhaRay/sider/v2` instead of `sider`, and needs Go 1.24. `go build -o sider main.go` works as before.
* **Line protocol.** Replies are unchanged, except: an empty key is an error; `CLEAR` followed by two spaces is an error instead of deleting everything; a value containing CR or LF, which only RESP can store, is refused by `GET`; `SUBSCRIBE` is refused over HTTP.
* **Limits before authentication.** With a token set, a TCP client has 30 seconds to authenticate and may send commands of up to 16 KiB until then. `/api/exec` with the token in the body instead of the `Authorization` header is limited to 16 KiB.
* **`/api/exec`** returns an answer that is not valid UTF-8 as base64, with `"response_encoding": "base64"`. 2.1 replaced the invalid bytes.
* **`--memtable-limit`** defaults to 0 (off). The in-memory table is flushed by size, `--memtable-bytes`.
* **Docker.** The container runs as uid 10001 and keeps everything in `/data`. Follow the steps at the top of docker-compose.yml or the Dockerfile before you remove a 2.1 container or run `docker compose up`, which removes it.
* **sider-cloud** requires an admin token, listens on loopback, and advertises `localhost` unless `--host`, `--port` and `--tcp-bind` say otherwise.

### Added

* RESP2 on the same port, so Redis clients work, with conditional writes, counters, `SCAN`, atomic `MSET` and pipelining.
* A Go client (`client/`) and an embeddable engine (`engine/`) with checkpoints.
* Online backups: `--backup-dir` enables `BACKUP [name]` and `POST /api/backup`, with metrics for the last success and for failures. The Go client has `Backup`.
* Checksums on everything stored, crash-safe commits, a disk sync shared between concurrent writes, and compaction that does not block reads or writes.
* `/ready`, Prometheus `/metrics`, TLS, connection limits, idle timeout, structured logs, and environment variables for every flag.
* sider-cloud: owners, health checks, restart with backoff, crash-safe registry and deletion, and `POST /api/databases/{id}/token` to replace a token.
* sider-bench: works against any RESP server and checks every reply.

### Fixed

* Data loss: 2.1 cleared its log and deleted compacted tables without syncing the files that replaced them, and without checking that they had been written at all. A power cut or a full disk at that moment lost data.
* Damaged or cut-off records were read as if they were valid.
* `SUBSCRIBE` over HTTP followed by a publish to that channel crashed the server.
* One subscriber that stopped reading blocked every publisher to its channel.
* `/api/keys` always showed a TTL of -1 for keys in tables.
