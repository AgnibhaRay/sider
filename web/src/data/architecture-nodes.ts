/* The seven parts of the architecture diagram. Facts here come from
   docs/ARCHITECTURE.md and the engine package; keep them in step. */

export type FlowType = "write" | "read" | "compact" | "pubsub";

export interface NodeInfo {
  id: string;
  tag: string;
  name: string;
  short: string;
  tier: string;
  badge: string;
  accentColor: string;
  headline: string;
  summary: string;
  details: string[];
  layoutTitle: string;
  layout: string;
  properties: { label: string; val: string }[];
}

export const ARCHITECTURE_NODES: NodeInfo[] = [
  {
    id: "client",
    tag: "01",
    name: "TCP Gateway",
    short: "TCP",
    tier: "Network layer",
    badge: "PORT :4000",
    accentColor: "#38bdf8",
    headline: "Two protocols on one port",
    summary:
      "The first byte of a connection picks the protocol: an asterisk means RESP2, the protocol of Redis clients. Anything else is the plain line protocol.",
    details: [
      "RESP2 carries any bytes, so use it for untrusted text and binary values",
      "Pipelining is supported",
      "Request sizes, connection counts and idle time are bounded",
    ],
    layoutTitle: "The same write in both protocols",
    layout: `RESP2
*3\\r\\n$3\\r\\nSET\\r\\n$1\\r\\nk\\r\\n$1\\r\\nv\\r\\n

Line protocol
PUT k v\\n`,
    properties: [
      { label: "Protocols", val: "RESP2, lines" },
      { label: "Default bind", val: "Loopback" },
      { label: "Encryption", val: "Optional TLS" },
    ],
  },
  {
    id: "wal",
    tag: "02",
    name: "Write-Ahead Log",
    short: "WAL",
    tier: "Durability",
    badge: "FSYNC",
    accentColor: "#f59e0b",
    headline: "Synced before the reply",
    summary:
      "Writers queue up and one of them commits for the whole group: one record per request, then a single fsync. Only then do the writes become visible and get their OK.",
    details: [
      "A CRC32C covers the length and payload of every record",
      "A failed fsync makes the engine read-only until it restarts",
      "Unreadable bytes at the end of the log are set aside in a file, never silently dropped",
    ],
    layoutTitle: "WAL record",
    layout: `crc32c   u32
length   u32
payload  first sequence, count, then
         kind | key length | value length
         | expiry | key | value`,
    properties: [
      { label: "Checksum", val: "CRC32C" },
      { label: "Sync mode", val: "Always" },
      { label: "Commit", val: "Grouped" },
    ],
  },
  {
    id: "memtable",
    tag: "03",
    name: "Skip List MemTable",
    short: "MemTable",
    tier: "Memory",
    badge: "SORTED RAM",
    accentColor: "#10b981",
    headline: "O(log n) expected search and insert",
    summary:
      "The newest data, in key order. Only the committing writer adds to it, and any number of readers walk it at the same time without taking a lock.",
    details: [
      "Up to 16 levels",
      "At the size limit it is frozen, stays readable, and is written out as an SSTable",
      "Its part of the log is deleted only once that table is durable",
    ],
    layoutTitle: "Read order",
    layout: `active memtable
frozen memtables   newest first
SSTables           newest first`,
    properties: [
      { label: "Structure", val: "Skip list" },
      { label: "Flush at", val: "8 MiB default" },
      { label: "Readers", val: "Lock-free" },
    ],
  },
  {
    id: "bloom",
    tag: "04",
    name: "Bloom Filter",
    short: "Bloom",
    tier: "Read shortcut",
    badge: "10 BITS / KEY",
    accentColor: "#06b6d4",
    headline: "Rules a table out without reading it",
    summary:
      "Each SSTable has a filter that stays in memory. It answers either no, which is certain, or maybe, which costs one block read to check.",
    details: [
      "Seven probes per key from one 64-bit hash",
      "Never a false negative; at this size, theory gives about 1% false positives",
      "Sized for the number of keys in the table",
    ],
    layoutTitle: "Lookup of one key in one table",
    layout: `filter says no     skip the table
filter says maybe  binary search the index,
                   read one block`,
    properties: [
      { label: "Size", val: "10 bits/key" },
      { label: "Probes", val: "7" },
      { label: "Kept in", val: "Memory" },
    ],
  },
  {
    id: "sstable",
    tag: "05",
    name: "Immutable SSTables",
    short: "SSTables",
    tier: "Storage",
    badge: "ON DISK",
    accentColor: "#a855f7",
    headline: "One block read per matching table",
    summary:
      "Sorted tables that never change after they are written. The index lives in memory, so a lookup goes straight to the one block that can hold the key.",
    details: [
      "Every block has its own CRC, checked on every read",
      "Corruption is reported as an error, never as a wrong value or a missing key",
      "A manifest, replaced atomically, names the live tables",
    ],
    layoutTitle: "Table file",
    layout: `data blocks   about 16 KiB each, with CRC
index block   first key, offset, length
Bloom filter
footer        offsets, count, CRC, magic`,
    properties: [
      { label: "Block", val: "16 KiB" },
      { label: "Index", val: "In memory" },
      { label: "Changes", val: "Never" },
    ],
  },
  {
    id: "compactor",
    tag: "06",
    name: "Compactor",
    short: "Compactor",
    tier: "Background",
    badge: "SIZE-TIERED",
    accentColor: "#ec4899",
    headline: "Merges neighbours of similar size",
    summary:
      "Adjacent tables of similar size are merged into one, so newer data always shadows older data. Reads and writes carry on meanwhile.",
    details: [
      "Deleted and expired keys disappear once a merge includes the oldest table",
      "Old tables are removed after the new manifest is durable and the last reader has finished",
      "A crash midway leaves only orphan files, which are removed at the next start",
    ],
    layoutTitle: "Commit of a merge",
    layout: `write new table     fsync
write new manifest  fsync, rename, fsync dir
delete old tables`,
    properties: [
      { label: "Strategy", val: "Size-tiered" },
      { label: "Blocks reads", val: "No" },
      { label: "Start by hand", val: "COMPACT" },
    ],
  },
  {
    id: "pubsub",
    tag: "07",
    name: "Pub/Sub Hub",
    short: "Pub/Sub",
    tier: "Messaging",
    badge: "IN MEMORY",
    accentColor: "#eab308",
    headline: "At most once, never blocking",
    summary:
      "Messages go to whoever is subscribed at that moment and are not stored. A subscriber that falls too far behind is disconnected rather than allowed to hold up publishers.",
    details: [
      "PUBLISH replies with the number of subscribers reached",
      "After reconnecting, a subscriber should reload its state from the keys",
      "The Go client reports every gap so that callers can do so",
    ],
    layoutTitle: "What a line-protocol subscriber sees",
    layout: `SUBSCRIBE events
SUBSCRIBED events
MESSAGE events hello`,
    properties: [
      { label: "Delivery", val: "At most once" },
      { label: "Storage", val: "None" },
      { label: "Port", val: "Same as data" },
    ],
  },
];

export const FLOWS: Record<FlowType, { tab: string; title: string; subtitle: string; path: string; color: string }> = {
  write: {
    tab: "Write (PUT)",
    title: "WRITE PATH",
    subtitle: "The log is synced first, then the memtable is updated",
    path: "Client → WAL append and fsync → MemTable → OK",
    color: "#f59e0b",
  },
  read: {
    tab: "Read (GET)",
    title: "READ PATH",
    subtitle: "Memory first, then only the tables whose filter says maybe",
    path: "Client → MemTable → Bloom filter → SSTable block",
    color: "#06b6d4",
  },
  compact: {
    tab: "Flush and compact",
    title: "FLUSH AND COMPACTION",
    subtitle: "A full memtable becomes a table; similar tables are merged",
    path: "MemTable → SSTable → merged SSTable",
    color: "#a855f7",
  },
  pubsub: {
    tab: "Pub/Sub",
    title: "PUB/SUB",
    subtitle: "Messages go straight to current subscribers and never to disk",
    path: "Publisher → Hub → Subscribers",
    color: "#eab308",
  },
};
