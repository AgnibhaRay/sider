# Running Sider on several machines

One server is the **primary** and takes all writes. Any number of **replicas** follow it: each keeps a complete copy, serves reads, and can take over if the primary is lost. The primary keeps a record of every replica that has ever connected, and each replica gets that record too.

What this is not: there is no automatic failover, and no sharding. A person, or a tool of yours, decides when a replica takes over. Every server holds all of the data.

## Setting it up

All servers of a group share one token. Give each a name.

```bash
# on db1
./sider --name db1 --port :4000 --auth-token-file token

# on db2 and db3
./sider --name db2 --port :4000 --auth-token-file token --replica-of db1:4000
```

That is all. The primary needs no configuration. A new replica first gets a copy of everything, while the primary goes on serving. Until that has arrived it answers `-LOADING` and `/ready` fails, so a load balancer that checks `/ready` does not send it clients.

Ask any of them how the group is doing:

```console
$ curl -s -H "Authorization: Bearer $(cat token)" http://127.0.0.1:4001/api/replication | jq
{
  "role": "primary", "node": "5f0c…", "name": "db1", "term": 1, "highest_term": 1, "epoch": "91ab…", "sequence": 48211,
  "replicas": [
    {"node": "c2d4…", "name": "db2", "addr": "10.0.0.2:4000", "first_seen": "…", "last_seen": "…", "sequence": 48211, "state": "following", "behind": 0},
    {"node": "77e1…", "name": "db3", "addr": "10.0.0.3:4000", "first_seen": "…", "last_seen": "…", "sequence": 40127, "state": "offline", "behind": 8084}
  ]
}
```

`REPLICATION STATUS` returns the same over the client port, and `INFO` and `ROLE` answer like Redis, for tools that know those. The record is kept in the file `REPLICATION` in the data directory and survives restarts. A replica that is gone for good stays in it as `offline` until you remove it: `REPLICATION FORGET <node>`, or `POST /api/replication/forget` with `{"node": "…"}`.

The connection between the servers carries the token and all data. Use a private network, or TLS: start the primary with `--tls-cert` and `--tls-key`, and the replicas with `--primary-tls`, plus `--primary-tls-ca ca.pem` if the certificate is not signed by an authority that the system trusts.

## What you can rely on

* **Replication is asynchronous.** The primary confirms a write once it is on its own disk, and then sends it. If the primary is lost, so is what no replica had yet: normally the last few milliseconds. `WAIT 1 1000` after a write waits up to a second until one replica has confirmed everything written so far, and returns how many have. Check that number. A replica confirms what is on its own disk, if it runs with `--sync always`.
* **A replica never has a write that the primary could still lose.** Only what is on the primary's disk is sent. With `--sync interval` that means replicas follow at that interval; with `--sync never` there is no such promise.
* **A replica is always a state that its primary was in**, a moment ago. Writes arrive in order, and an `MSET` or a multi-key `DEL` arrives whole. While a new copy replaces old data, readers see all of the old or all of the new. A former primary may have writes that nobody else got, so it answers `-LOADING` until it has reached the new one.
* **Data is not mixed.** Each run of a primary has an identity, which is recorded with the position. A replica continues from the log only if everything it has is part of the primary's history. Otherwise it gets a new copy.
* **Nothing is thrown away without a trace.** If a server that is to follow another has writes which that one lacks, a copy of its data is kept in `<data-dir>/replaced-<time>` before it is replaced, with a line in the log. It is an ordinary database: start a server on a copy of it to see what was in there, and delete it when you are done. Sider never deletes it.
* **Being away is cheap.** The primary keeps up to `--replica-log-bytes` (256 MiB) of its log for replicas that are away. One that returns within that continues where it was; one that missed more gets a new copy. While a copy is on its way, and until the replica has caught up after it, the log may take four times as much. A replica that is too slow even for that is given up, so that it does not fill the disk of the primary: it starts over, and says so in its status. Raise `--replica-log-bytes` on the primary if that happens, for example with a lot of data, many writes and a slow connection.
* **Damage does not spread.** Every block of a copy is checked as it is sent. If one is damaged on the disk of the primary, both sides report it, and the replica keeps what it has.

And what to know:

* A replica refuses writes with `-READONLY`. Clients have to be told where the primary is; the Go client and the drivers do not find it by themselves.
* A replica that has lost its primary keeps serving what it has. If that must not be too old, watch `sider_replica_lag_seconds`.
* **Expiry uses the clock of each server.** Keep the clocks in sync.
* **Pub/sub is not replicated.** A message reaches the subscribers of the server it was published on.
* A replica takes about as much disk and memory as the primary. A new copy needs space for both the old and the new data.
* The primary sends the log to each replica separately.
* If the disk of a primary is so full that it cannot save its state when it starts, it can be read but not written until it is started again with room. `/ready` fails, and the log says why.

## What it costs

Little on the primary, as long as every server has a disk of its own. These are writes per second with `--sync always`, 128-byte values and everything on one laptop (Apple silicon, macOS):

| Replicas | 50 clients | 1 client, pipeline of 50 | 1 client |
|---|---|---|---|
| None | 8,000 | 15,300 | 333 |
| 1, using no disk time | 7,900 | 14,800 | 330 |
| 2, using no disk time | 7,600 | 13,600 | 333 |
| 1, on the disk of the primary | 4,200–6,100 | 7,900–9,300 | 170–230 |
| 2, on the disk of the primary | 3,300 | 6,700–7,000 | 180–200 |

"Using no disk time" is a replica with `--sync never`, to show what a replica costs when it does not compete for the disk. On a machine of its own a replica can run with `--sync always` and should cost the primary the same. Two servers on one disk are good for trying this out and for nothing else. When the writing stopped, the replicas were at most 750 writes behind, and they had everything within 7 ms. This has not been measured between real machines, where the network adds its share to `WAIT` but not to the writes.

## When the primary is lost

1. **Make sure that it is really gone**, or that no client can reach it. If two servers accept writes, the writes of one of them will be lost (kept aside, but not merged).
2. **Pick the replica that has most.** Compare `sequence` in their status. All replicas of one primary count the same way.
3. **Promote it:** `REPLICAOF NO ONE`, or `POST /api/replication/role` with `{"primary": ""}`. It accepts writes at once.
4. **Point the others to it:** `REPLICAOF db2 4000`, or `{"primary": "db2:4000"}`. They continue from where they are if the new primary has all they have.
5. **Point the clients to it.**
6. **Change `--replica-of` in the configuration of every server to match.** Take it away from the new primary. See the next section for why.

When the old primary comes back, start it with `--replica-of db2:4000`. If it had writes that nobody else got, they end up in `replaced-<time>`.

For a planned switch, stop the primary first, with SIGTERM. Once its clients are gone it waits up to five seconds for the connected replicas to receive everything. The last lines of its log say which replicas are `complete`. Promote one of those, and nothing is lost. Then continue with step 4.

### The flag and the command

A command changes the role at once and is remembered across restarts. `--replica-of` counts when it is **different from what it was at the last start**. So a promoted server stays the primary when it restarts, even if nobody has changed its flags yet; it logs a warning each time.

The other side of this: if a server was promoted while it had `--replica-of db1:4000`, then starting it with that same flag does not make it follow db1 again. Send it `REPLICAOF db1 4000`.

### Which primary is newer

Each promotion raises a number, the **term**. A replica that knows of a term does not follow a primary with a lower one, so a primary that comes back from the dead cannot take the replicas with it. It logs an error instead, and its `highest_term` is above its `term`, which is worth an alert.

If the one with the lower term is the right one all the same, promote it again with `REPLICAOF NO ONE`. That puts it ahead of all others.

## Monitoring

| Metric | |
| --- | --- |
| `sider_replica` | 1 on a replica, 0 on a primary. Alert if the sum over a group is not one less than its size. |
| `sider_replicas_connected` | On the primary. Alert if it is lower than you expect. |
| `sider_replica_up{node,name}`, `sider_replica_behind{node,name}` | On the primary, for each known replica: whether it follows, and how many operations it has not confirmed. |
| `sider_replica_link_up`, `sider_replica_lag_seconds` | On a replica: whether it follows, and how long ago it last had everything. |
| `sider_replica_copies_total` | On a replica: copies of everything received. If it keeps rising, `--replica-log-bytes` on the primary is too small, or the connection keeps breaking. |
| `sider_replication_highest_term` > `sider_replication_term` | On a primary: another one has been promoted since. |

The metrics exist once a server is part of a group.

## Backups, upgrades, copies of machines

A replica is not a backup: `CLEAR ""` reaches it within milliseconds. [Backups](../README.md#backup-and-restore) can be made on a replica, to take the work off the primary.

A backup is not part of any group. To start over from one, restore it on the primary and let the replicas get new copies. If there has been a promotion before, the replicas refuse the primary at first, because it seems to be an old one: send it `REPLICAOF NO ONE`. A replica cannot be started from a backup of the primary to save the first copy: nothing in it says where in the primary's history it belongs.

Do not copy a data directory together with the file `REPLICATION` to a second server. Two servers would have the same identity, and the primary refuses the second while the first is connected. Delete the file in the copy.

Do not open the data directory of a group with anything but the server: not with a program that embeds the engine, nor with a version of Sider from before replication. A write made that way on a replica takes the place of one of its primary, and nobody notices that the replica lacks that one. If it has happened, stop the replica, delete `REPLICATION` and start it again: it gets a new copy. The server refuses to start on such a directory with `--replication=false`. To take a server out of its group for good, stop it and delete `REPLICATION`.

`--replication=false` turns all of this off. Consider it if you give tokens to people you do not trust with the machine: `REPLICAOF` makes the server connect to an address of the client's choice. sider-cloud always sets it for the databases that it runs.

## How it works

A replica connects to the client port, authenticates like a client, and sends `REPLICATE` with its identity and position: the epoch that its last write was made in, and the sequence of that write. The primary compares this with its history, a list of epochs and the sequence at which each began. It begins a new epoch each time it starts and each time a server is promoted, because after a crash the last writes can be missing although a replica has them.

If the replica's position is part of the history and the log still goes back that far, the answer is `+CONTINUE`. Otherwise it is `+SNAPSHOT`, and a checkpoint is sent, file by file. The replica puts it in place of its own tables in one step, and only then records the new history. If that is interrupted, it has no position and asks for another copy.

After that come the records of the log, exactly as the primary wrote them, as soon as they are on its disk. The replica checks them, writes them to its own log, syncs it according to its own `--sync`, applies them and confirms the last sequence. Every second both sides say that they are still there. After 30 seconds of silence the connection counts as broken and the replica connects again, for as long as it takes. It waits longer each time it fails, up to 15 seconds, or 90 if it is the copy that fails. While its own disk refuses writes it does not try.

`internal/replication` is tested with three servers on simulated disks that crash, lose power and connections, and replace each other at random, while every state of every server is compared with what the primary had at that point.
