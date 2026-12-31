"use client";

import React, { useState } from "react";
import { go, java, lineProtocol, node, python, redisCli, REPLICAS } from "@/data/snippets";
import { REPO_URL } from "@/lib/site";
import { CodeBlock } from "../CodeBlock";
import { LaserBorderCard } from "../LaserBorderCard";
import { ScrollReveal } from "../ScrollReveal";
import { SnippetTabs } from "./SnippetTabs";

const EXAMPLE = { host: "localhost", port: 4000, token: "YOUR_TOKEN" };
const CLIENTS = [redisCli(EXAMPLE), go(EXAMPLE), python(EXAMPLE), node(EXAMPLE), java(EXAMPLE)];

const TABS = [
  { id: "clients", label: "Clients" },
  { id: "line", label: "Line protocol" },
  { id: "http", label: "HTTP gateway" },
  { id: "machines", label: "Several machines" },
  { id: "engine", label: "Storage engine" },
] as const;

const RESP_COMMANDS = [
  { group: "Keys", list: "GET SET MGET MSET SETNX SETEX PSETEX DEL UNLINK EXISTS TYPE STRLEN" },
  { group: "Conditional", list: "SET with NX, XX or IFEQ, DELIFEQ" },
  { group: "Expiry", list: "EXPIRE PEXPIRE EXPIREAT PEXPIREAT PERSIST TTL PTTL" },
  { group: "Counters", list: "INCR DECR INCRBY DECRBY" },
  { group: "Iteration", list: "SCAN KEYS DBSIZE CLEAR" },
  { group: "Pub/sub", list: "PUBLISH SUBSCRIBE UNSUBSCRIBE" },
  { group: "Replication", list: "REPLICAOF SLAVEOF ROLE WAIT, REPLICATION STATUS, REPLICATION FORGET" },
  { group: "Server", list: "AUTH HELLO PING ECHO SELECT CLIENT COMMAND INFO COMPACT BACKUP QUIT" },
];

const LINE_COMMANDS = [
  { syntax: "AUTH <token>", reply: "OK", note: "Needed first when the server has a token." },
  { syntax: "PING", reply: "PONG", note: "Works without a token." },
  { syntax: "PUT <key> <value>", reply: "OK", note: "Everything after the key is the value, quotes included." },
  { syntax: "PUTEX <key> <seconds> <value>", reply: "OK", note: "Same, with a time to live." },
  { syntax: "GET <key>", reply: "the value, or (nil)", note: "Fails if the value contains a newline." },
  { syntax: "DEL <key>", reply: "OK", note: "Also OK if the key did not exist." },
  { syntax: "EXPIRE <key> <seconds>", reply: "1 or 0", note: "0 means there is no such key." },
  { syntax: "TTL <key>", reply: "seconds, -1 or -2", note: "-1: never expires. -2: no such key." },
  { syntax: "CLEAR <prefix>", reply: "CLEARED <n>", note: "Deletes every key that starts with the prefix." },
  { syntax: "SUBSCRIBE <channel>", reply: "SUBSCRIBED <channel>", note: "Then MESSAGE <channel> <text> for each message." },
  { syntax: "PUBLISH <channel> <text>", reply: "PUBLISHED <n>", note: "n is the number of subscribers reached." },
  { syntax: "REPLICAOF <host> <port>", reply: "OK", note: "Follows that server and replaces the data here. REPLICAOF NO ONE promotes this one." },
  { syntax: "INFO", reply: "several lines", note: "Version, uptime and counters." },
  { syntax: "COMPACT", reply: "OK Compact Started", note: "Merges tables in the background." },
];

const HTTP = [
  {
    method: "GET",
    path: "/health, /ready",
    note: "Whether the process runs, and whether it can accept writes. No token needed.",
    code: `$ curl http://localhost:4001/ready`,
  },
  {
    method: "GET",
    path: "/api/stats, /metrics",
    note: "Sizes, counters and uptime as JSON, or in the Prometheus format.",
    code: `$ curl -H "Authorization: Bearer YOUR_TOKEN" \\
    http://localhost:4001/api/stats`,
  },
  {
    method: "GET",
    path: "/api/keys",
    note: "Keys and values in pages. Pass next_cursor back as cursor for the next page. Values that are not UTF-8 text come as base64.",
    code: `$ curl -H "Authorization: Bearer YOUR_TOKEN" \\
    "http://localhost:4001/api/keys?q=user&limit=100"`,
  },
  {
    method: "POST",
    path: "/api/exec",
    note: "Runs one line-protocol command. The answer holds the command and its response.",
    code: `$ curl -H "Authorization: Bearer YOUR_TOKEN" \\
    -d '{"command": "PUT greeting hello world"}' \\
    http://localhost:4001/api/exec`,
  },
  {
    method: "POST",
    path: "/api/backup",
    note: "Copies the whole database into the directory given with --backup-dir while the server keeps running. Off without that flag, and not available for Sider Cloud databases. Also available as the BACKUP command.",
    code: `$ curl -H "Authorization: Bearer YOUR_TOKEN" \\
    -d '{"name": "nightly"}' \\
    http://localhost:4001/api/backup`,
  },
  {
    method: "GET",
    path: "/api/replication",
    note: "The role of this server, and every other one in its group: address, state, when it was last seen and how many writes it is behind.",
    code: `$ curl -H "Authorization: Bearer YOUR_TOKEN" \\
    http://localhost:4001/api/replication`,
  },
  {
    method: "GET",
    path: "/api/events",
    note: "Commands as they run, as server-sent events: time, client, command, key, status and duration.",
    code: `$ curl -N -H "Authorization: Bearer YOUR_TOKEN" \\
    http://localhost:4001/api/events`,
  },
];

const MACHINES = [
  {
    title: "What a replica has",
    body: "All of the data. It gets a copy first and then each write, whole and in order, once that is on the disk of the primary. It serves reads and refuses writes with READONLY.",
  },
  {
    title: "What can be lost",
    body: "The primary answers before a replica has the write. If it is lost, so are usually its last few milliseconds. WAIT 1 1000 after a write waits up to a second for one replica and returns how many have it.",
  },
  {
    title: "The record",
    body: "The primary keeps a list of every replica that ever connected, across restarts, and passes it on to all of them. A machine that is gone for good stays in it until REPLICATION FORGET.",
  },
  {
    title: "Being away",
    body: "A replica that comes back continues where it was, if the primary still has the log since then, 256 MiB by default. Otherwise it gets a new copy.",
  },
  {
    title: "Taking over",
    body: "A person decides. Make sure that the primary is gone, promote the replica with the highest sequence, then point the other replicas and the clients to it.",
  },
  {
    title: "The connection",
    body: "It carries the token and all data. Use a private network, or TLS with --tls-cert and --tls-key on the primary and --primary-tls on the replicas.",
  },
];

const ENGINE = [
  {
    title: "Write-ahead log",
    body: "Writers queue, and one of them writes the records of the whole group and syncs the file once. Each record carries a CRC32C. Only after the sync are the writes visible and acknowledged.",
  },
  {
    title: "Memtable",
    body: "A skip list holds the newest writes in key order. Readers never block. At 8 MiB it is frozen, written out as a table, and its log file is deleted.",
  },
  {
    title: "Sorted tables",
    body: "Immutable files made of 16 KiB blocks, each with its own checksum. The block index and a Bloom filter with 10 bits per key stay in memory, so a lookup reads at most one block per table that may hold the key. Blocks that are read often stay in memory, 32 MiB by default.",
  },
  {
    title: "Compaction",
    body: "Adjacent tables of similar size are merged in the background. Deleted and expired keys are dropped once the merge includes the oldest table.",
  },
  {
    title: "Failures",
    body: "A checksum mismatch is an error, never a wrong value. If a sync fails, the engine refuses further writes until it is restarted, because the state of the file is no longer known.",
  },
  {
    title: "Limits",
    body: "Keys up to 64 KiB, values up to 16 MiB. One process owns a data directory. Replicas hold all of the data, follow a moment behind, and take over only when you say so.",
  },
];

function TabIntro({ as: Heading, title, children }: { as: "h2" | "h3"; title: string; children: React.ReactNode }) {
  return (
    <div className="pb-5 mb-6 border-b border-[#414042]">
      <Heading className="text-[22px] font-semibold text-white tracking-tight">{title}</Heading>
      <p className="text-[14px] text-[#d1d3d4] leading-relaxed mt-2">{children}</p>
    </div>
  );
}

function Parts({ as: Heading, parts }: { as: "h3" | "h4"; parts: { title: string; body: string }[] }) {
  return (
    <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-5">
      {parts.map((part) => (
        <div key={part.title} className="p-5 rounded-[18px] bg-[#0e0e0e] border border-[#414042]">
          <Heading className="text-[15px] font-semibold text-white mb-2">{part.title}</Heading>
          <p className="text-[13px] text-[#a7a9ac] leading-relaxed">{part.body}</p>
        </div>
      ))}
    </div>
  );
}

/* asPage: the section is a page of its own, so its title is the h1. */
export function DocsSection({ asPage = false }: { asPage?: boolean }) {
  const [tab, setTab] = useState<(typeof TABS)[number]["id"]>("clients");
  const Title = asPage ? "h1" : "h2";
  const Heading = asPage ? "h2" : "h3";
  const Subheading = asPage ? "h3" : "h4";

  return (
    <section id="docs" className="w-full max-w-[1200px] mx-auto px-4 sm:px-6 py-20 scroll-mt-24 border-t border-[#414042]/50">
      <ScrollReveal variant="drop" delayMs={50}>
        <div className="text-center mb-12">
          <div className="inline-flex items-center px-4 py-1 rounded-[30px] bg-[#191919] border border-[#7084ff]/40 text-[11px] text-[#7084ff] font-mono font-semibold uppercase tracking-wider mb-3">
            Documentation
          </div>
          <Title className="text-[28px] sm:text-[44px] font-medium text-white tracking-tight leading-tight px-2">
            Connect, store, subscribe.
            <br />
            <span className="bg-gradient-to-r from-[#7084ff] via-[#3dd6f5] to-[#405bff] bg-clip-text text-transparent">
              Protocols and engine.
            </span>
          </Title>
          <p className="text-[13px] sm:text-[16px] text-[#d1d3d4] max-w-2xl mx-auto mt-3 px-2">
            The examples use a server on this machine: clients on port 4000, HTTP on port 4001.
          </p>
        </div>
      </ScrollReveal>

      <div className="flex sm:justify-center mb-8 overflow-x-auto no-scrollbar">
        <div className="flex items-center gap-1.5 bg-[#191919] p-1.5 rounded-[60px] border border-[#414042]">
          {TABS.map((t) => (
            <button
              key={t.id}
              type="button"
              aria-pressed={tab === t.id}
              onClick={() => setTab(t.id)}
              className={`px-3.5 sm:px-5 py-1.5 sm:py-2 rounded-[30px] text-[12px] sm:text-[13px] shrink-0 font-medium transition-colors whitespace-nowrap ${
                tab === t.id ? "bg-[#405bff] text-white" : "text-[#a7a9ac] hover:text-white hover:bg-white/5"
              }`}
            >
              {t.label}
            </button>
          ))}
        </div>
      </div>

      <ScrollReveal variant="swoop-up" delayMs={80}>
        <LaserBorderCard glowColor="#7084ff">
          <div className="p-4 sm:p-8 font-sans">
            {tab === "clients" && (
              <>
                <TabIntro as={Heading} title="Use a Redis client or a driver">
                  The server speaks RESP2, the protocol of Redis clients, so keys and values may hold any bytes,
                  including newlines. RESP3 is not supported. redis-cli, redis-py, go-redis and ioredis fall back to
                  RESP2 by themselves; node-redis 6 needs the option RESP: 2. A command that is not listed below
                  returns an error.
                </TabIntro>
                <SnippetTabs snippets={CLIENTS} />
                <Subheading className="text-[15px] font-semibold text-white mt-8 mb-3">Commands</Subheading>
                <dl className="grid gap-x-6 gap-y-2 sm:grid-cols-[8rem_1fr] text-[12px] font-mono">
                  {RESP_COMMANDS.map((c) => (
                    <React.Fragment key={c.group}>
                      <dt className="text-[#8c9cff]">{c.group}</dt>
                      <dd className="text-[#d1d3d4] mb-2 sm:mb-0">{c.list}</dd>
                    </React.Fragment>
                  ))}
                </dl>
              </>
            )}

            {tab === "line" && (
              <>
                <TabIntro as={Heading} title="Line protocol">
                  The same port also accepts plain text: one command per line, one reply per line. It is handy with
                  netcat. Because a newline ends the command, use a Redis client for values that may contain one, and
                  for anything that comes from users.
                </TabIntro>
                <CodeBlock code={lineProtocol(EXAMPLE).code} className="rounded-[16px] bg-[#0e0e0e] border border-[#414042] mb-6" />
                <div className="overflow-x-auto" tabIndex={0} role="region" aria-label="Line protocol commands">
                  <table className="min-w-[680px] w-full text-left text-[12px]">
                    <thead>
                      <tr className="border-b border-[#414042] text-[#8a8b8f] uppercase font-mono text-[11px]">
                        <th scope="col" className="pb-3 pr-4 font-medium">Command</th>
                        <th scope="col" className="pb-3 pr-4 font-medium">Reply</th>
                        <th scope="col" className="pb-3 font-medium">Notes</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-[#2c2c2c]">
                      {LINE_COMMANDS.map((c) => (
                        <tr key={c.syntax}>
                          <th scope="row" className="py-3 pr-4 font-mono font-normal text-[#8c9cff] whitespace-nowrap">{c.syntax}</th>
                          <td className="py-3 pr-4 font-mono text-[#3ecf8e] whitespace-nowrap">{c.reply}</td>
                          <td className="py-3 text-[#a7a9ac]">{c.note}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
                <p className="text-[13px] text-[#a7a9ac] mt-4">
                  Errors start with ERR, for example <code className="text-[#d1d3d4]">ERR NOAUTH Authentication required</code>.
                </p>
              </>
            )}

            {tab === "http" && (
              <>
                <TabIntro as={Heading} title="HTTP gateway">
                  For monitoring and tools; applications should use the client port. It listens on the loopback address
                  unless told otherwise. On Sider Cloud it is not reachable directly: the console uses it for you.
                </TabIntro>
                <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
                  {HTTP.map((e) => (
                    <div key={e.path} className="p-4 rounded-[16px] bg-[#0e0e0e] border border-[#414042] min-w-0">
                      <Subheading className="flex items-center gap-2 mb-2 font-mono text-[12px] text-white">
                        <span className="px-2 py-0.5 rounded text-[11px] bg-[#405bff]/20 text-[#8c9cff] font-bold">{e.method}</span>
                        {e.path}
                      </Subheading>
                      <p className="text-[12px] text-[#a7a9ac] mb-3">{e.note}</p>
                      <CodeBlock code={e.code} className="rounded-[10px] bg-[#141414]" />
                    </div>
                  ))}
                </div>
              </>
            )}

            {tab === "machines" && (
              <>
                <TabIntro as={Heading} title="Several machines">
                  One server, the primary, takes all writes. Any number of replicas follow it and keep a complete copy.
                  Sider Cloud databases have no replicas.{" "}
                  <a href={`${REPO_URL}/blob/main/docs/REPLICATION.md`} className="text-[#8c9cff] underline underline-offset-4">
                    All the details
                  </a>
                </TabIntro>
                <CodeBlock code={REPLICAS.code} className="rounded-[16px] bg-[#0e0e0e] border border-[#414042] mb-6" />
                <Parts as={Subheading} parts={MACHINES} />
              </>
            )}

            {tab === "engine" && (
              <>
                <TabIntro as={Heading} title="Storage engine">
                  A log-structured merge tree in Go, with no dependencies outside the standard library.
                </TabIntro>
                <Parts as={Subheading} parts={ENGINE} />
              </>
            )}
          </div>
        </LaserBorderCard>
      </ScrollReveal>
    </section>
  );
}
