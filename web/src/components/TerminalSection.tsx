"use client";

import React, { useState, useRef, useEffect } from "react";
import { SectionHeader } from "./SectionHeader";
import { CloudCallout, RegionChip } from "./CloudCallout";

interface CommandLog {
  cmd: string;
  output: string;
  time: string;
}

interface KVItem {
  val: string;
  expiresAt?: number; // timestamp in ms
}

type PlateId = "ttl" | "clear" | "pubsub" | "compaction";

const PLATES: {
  id: PlateId;
  numeral: string;
  tab: string;
  title: string;
  body: string;
  commands: string[];
  run: string;
  runLabel: string;
}[] = [
  {
    id: "ttl",
    numeral: "I",
    tab: "TTL",
    title: "Nanosecond-Precision Key Expiry",
    body: "Unlike naive in-memory timers that vanish when a process dies, Sider packs an 8-byte Unix timestamp directly into every WAL frame and SSTable file record. Key expiration survives unexpected server crashes and compactions.",
    commands: ['PUTEX session:token 3600 "auth_hash"', "TTL session:token", "EXPIRE session:token 7200"],
    run: 'PUTEX session:token 3600 "auth_hash"',
    runLabel: "Run PUTEX",
  },
  {
    id: "clear",
    numeral: "II",
    tab: "Clear",
    title: "O(1) Namespace Cache Invalidation",
    body: "Evict entire tenant caches, session partitions, or prefixes without running dangerous blocking SCAN operations. CLEAR writes a single range tombstone directly to the WAL.",
    commands: ["CLEAR user:", "KEYS"],
    run: "CLEAR user:",
    runLabel: "Run CLEAR",
  },
  {
    id: "pubsub",
    numeral: "III",
    tab: "Pub/Sub",
    title: "Non-Blocking TCP Pub/Sub Broker",
    body: "Built directly into the Go engine using goroutine channel multiplexing. Thousands of microservices can publish and subscribe over TCP port 4000 with microsecond latency.",
    commands: ["SUBSCRIBE events:trades", 'PUBLISH events:trades "BTC/USD 98,400"'],
    run: 'PUBLISH events:trades "BTC/USD 98,400"',
    runLabel: "Run PUBLISH",
  },
  {
    id: "compaction",
    numeral: "IV",
    tab: "Compaction",
    title: "LSM Compaction & K-Way Merge",
    body: "Background K-Way merge consolidates immutable SSTables on disk, purging expired keys, applying tombstone deletions, and updating the FNV-1a Bloom filters.",
    commands: ["COMPACT", "INFO"],
    run: "COMPACT",
    runLabel: "Run COMPACT",
  },
];

const QUICK_COMMANDS = ['PUT vault:btc "85.42"', "GET vault:btc", 'PUTEX auth:token 30 "active"', "TTL auth:token", "KEYS", "INFO"];

export function TerminalSection() {
  const [activePlate, setActivePlate] = useState<PlateId>("ttl");

  // In-memory key-value store simulator for Sider v2
  const [store, setStore] = useState<Record<string, KVItem>>(() => ({
    "vault:btc": { val: "85.42" },
    "vault:eth": { val: "3,250.00" },
    "session:token:9a": { val: "usr_active_904", expiresAt: Date.now() + 45000 },
    "user:1001": { val: "Leonardo da Vinci" },
    "user:1002": { val: "Luca Pacioli" },
  }));

  const [history, setHistory] = useState<CommandLog[]>([
    {
      cmd: "INFO",
      output:
        "SIDER v2.0.0 (Go 1.24) — LSM-Tree Engine initialized. WAL: sider.wal active. MemTable: SkipList (size=3).",
      time: "15:00:01",
    },
    {
      cmd: "GET user:1001",
      output: '"Leonardo da Vinci" (0.11ms, MemTable hit)',
      time: "15:00:05",
    },
    {
      cmd: "TTL session:token:9a",
      output: "45 (survives node crash & compaction)",
      time: "15:00:08",
    },
  ]);

  const [inputVal, setInputVal] = useState("");
  const outputRef = useRef<HTMLDivElement>(null);

  // Keep the newest output in view by scrolling the console pane only, never the page
  useEffect(() => {
    const el = outputRef.current;
    if (el) el.scrollTo({ top: el.scrollHeight, behavior: "smooth" });
  }, [history]);

  const executeCommand = (raw: string) => {
    const trimmed = raw.trim();
    if (!trimmed) return;

    const parts = trimmed.split(/\s+/);
    const op = parts[0].toUpperCase();
    const timeStr = new Date().toTimeString().split(" ")[0];
    const now = Date.now();

    let output = "";

    switch (op) {
      case "HELP":
        output =
          "COMMANDS: PUT <key> <val> | GET <key> | PUTEX <key> <sec> <val> | TTL <key> | CLEAR <prefix> | KEYS | PUBLISH <chan> <msg> | COMPACT | INFO | HELP";
        break;

      case "INFO":
        output = `SIDER v2.0.0 Engine: Go 1.24\nWAL Persistence: synchronous binary\nMemTable: Concurrent SkipList (Items: ${
          Object.keys(store).length
        })\nSSTables: 4 L0 files, FNV-1a Bloom index active (91.4% skip ratio)`;
        break;

      case "PUT": {
        if (parts.length < 3) {
          output = "ERR: syntax error, expected: PUT <key> <value>";
        } else {
          const key = parts[1];
          const val = parts.slice(2).join(" ").replace(/^["']|["']$/g, "");
          setStore((prev) => ({ ...prev, [key]: { val } }));
          output = "OK (appended to WAL & SkipList in 0.14ms)";
        }
        break;
      }

      case "PUTEX": {
        if (parts.length < 4) {
          output = "ERR: syntax error, expected: PUTEX <key> <seconds> <value>";
        } else {
          const key = parts[1];
          const seconds = parseInt(parts[2], 10);
          if (isNaN(seconds) || seconds <= 0) {
            output = "ERR: seconds must be positive integer";
          } else {
            const val = parts.slice(3).join(" ").replace(/^["']|["']$/g, "");
            setStore((prev) => ({
              ...prev,
              [key]: { val, expiresAt: now + seconds * 1000 },
            }));
            output = `OK (expires in ${seconds}s, binary TTL written to WAL)`;
          }
        }
        break;
      }

      case "GET": {
        if (parts.length < 2) {
          output = "ERR: syntax error, expected: GET <key>";
        } else {
          const key = parts[1];
          const item = store[key];
          if (!item) {
            output = "(nil) [Bloom filter bypassed disk lookup]";
          } else if (item.expiresAt && item.expiresAt <= now) {
            output = "(nil) [key expired and evicted]";
          } else {
            output = `"${item.val}" (0.12ms)`;
          }
        }
        break;
      }

      case "TTL": {
        if (parts.length < 2) {
          output = "ERR: syntax error, expected: TTL <key>";
        } else {
          const key = parts[1];
          const item = store[key];
          if (!item || (item.expiresAt && item.expiresAt <= now)) {
            output = "(integer) -2 [key does not exist]";
          } else if (!item.expiresAt) {
            output = "(integer) -1 [persistent key, no TTL assigned]";
          } else {
            const rem = Math.max(0, Math.round((item.expiresAt - now) / 1000));
            output = `(integer) ${rem} seconds remaining`;
          }
        }
        break;
      }

      case "CLEAR": {
        if (parts.length < 2) {
          output = "ERR: syntax error, expected: CLEAR <prefix>";
        } else {
          const prefix = parts[1];
          let count = 0;
          const nextStore: Record<string, KVItem> = {};
          for (const [k, v] of Object.entries(store)) {
            if (k.startsWith(prefix)) {
              count++;
            } else {
              nextStore[k] = v;
            }
          }
          setStore(nextStore);
          output = `OK [evicted ${count} keys matching prefix '${prefix}']`;
        }
        break;
      }

      case "KEYS": {
        const validKeys = Object.entries(store)
          .filter(([, v]) => !v.expiresAt || v.expiresAt > now)
          .map(([k]) => k);
        output = validKeys.length ? validKeys.join("\n") : "(empty set)";
        break;
      }

      case "PUBLISH": {
        if (parts.length < 3) {
          output = "ERR: syntax error, expected: PUBLISH <channel> <message>";
        } else {
          const chan = parts[1];
          const msg = parts.slice(2).join(" ");
          output = `(integer) 3 subscribers received broadcast on [${chan}]: "${msg}"`;
        }
        break;
      }

      case "COMPACT": {
        output =
          "OK [K-Way merge completed: tombstones evicted, duplicate SSTable keys consolidated]";
        break;
      }

      default:
        output = `ERR: unknown command '${op}'. Type HELP for reference.`;
    }

    setHistory((prev) => [...prev, { cmd: raw, output, time: timeStr }]);
    setInputVal("");
  };

  const handleFormSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    executeCommand(inputVal);
  };

  const plate = PLATES.find((p) => p.id === activePlate)!;

  return (
    <section
      id="interactive-terminal"
      className="relative z-10 w-full bg-[#c4c3b6] text-[#000000] px-5 sm:px-12 py-24 sm:py-32 select-none scroll-mt-20"
    >
      <SectionHeader
        folio="03"
        label="Interactive Protocol"
        title="COMMAND FOLIO"
        lede="Four signature capabilities of the Sider wire protocol. Read the plate, then run it against an in-browser simulation of the engine."
      />

      {/* Main Grid: Exhibition Wall Plaques (Left) and Interactive Terminal Console (Right) */}
      <div className="w-full max-w-7xl mx-auto grid grid-cols-1 lg:grid-cols-12 gap-6 lg:gap-8 items-stretch">
        <div className="lg:col-span-5 flex flex-col gap-4 min-w-0">
          {/* Plate Tabs: segmented control */}
          <div className="flex p-1 rounded-full bg-black/[0.06] border border-black/10 overflow-x-auto no-scrollbar">
            {PLATES.map((p) => (
              <button
                key={p.id}
                onClick={() => setActivePlate(p.id)}
                className={`flex-1 whitespace-nowrap text-[12px] px-3 py-2 rounded-full transition-colors ${
                  activePlate === p.id ? "bg-[#000000] text-[#ffffff]" : "text-[#595855] hover:text-[#000000]"
                }`}
              >
                <span className="font-davinci italic mr-1.5 opacity-70">{p.numeral}.</span>
                {p.tab}
              </button>
            ))}
          </div>

          {/* Exhibition Plaque Body */}
          <div key={plate.id} className="flex-1 bg-[#e7e5e4] p-6 sm:p-7 rounded-[12px] border border-[#dfdcd5] select-text flex flex-col">
            <div className="text-[10px] uppercase tracking-[0.14em] text-[#595855] mb-2 font-medium">
              Specification Plate No. 0{PLATES.indexOf(plate) + 1}
            </div>
            <h3 className="font-davinci text-[24px] sm:text-[28px] leading-[1.2] tracking-[-0.13px] font-normal text-[#000000] mb-3 text-balance">
              {plate.title}
            </h3>
            <p className="text-[15px] leading-[1.6] text-[#595855] mb-5 text-pretty">{plate.body}</p>
            <div className="font-mono text-[12px] text-[#000000] bg-[#dfdcd5]/70 border border-black/5 p-3.5 rounded-[8px] mb-6 space-y-1.5 overflow-x-auto">
              {plate.commands.map((c) => (
                <div key={c} className="whitespace-nowrap">
                  <span className="text-[#808080] mr-2">&gt;</span>
                  {c}
                </div>
              ))}
            </div>
            <button
              onClick={() => executeCommand(plate.run)}
              className="mt-auto self-start inline-flex items-center gap-2 bg-[#000000] text-[#ffffff] px-5 py-2.5 rounded-full text-[12px] font-medium hover:bg-[#1f1f1f] transition-colors"
            >
              {plate.runLabel} in console <span aria-hidden="true">&rarr;</span>
            </button>
          </div>
        </div>

        {/* Right Column: Interactive Live Sider CLI Terminal */}
        <div className="lg:col-span-7 min-w-0 bg-[#0a0a0a] text-[#ffffff] rounded-[12px] border border-black flex flex-col h-[460px] sm:h-[520px] lg:h-auto lg:min-h-[520px] select-text overflow-hidden">
          {/* Terminal Title Bar */}
          <div className="flex items-center justify-between gap-3 px-4 sm:px-5 py-3 border-b border-white/10 bg-[#141414] shrink-0">
            <div className="flex items-center gap-3 min-w-0">
              <div className="flex gap-1.5 shrink-0" aria-hidden="true">
                <span className="w-2.5 h-2.5 rounded-full bg-[#3a3a3a]" />
                <span className="w-2.5 h-2.5 rounded-full bg-[#3a3a3a]" />
                <span className="w-2.5 h-2.5 rounded-full bg-[#3a3a3a]" />
              </div>
              <span className="font-mono text-[11px] sm:text-[12px] text-[#a7a9ac] truncate">
                sider-cli &mdash; tcp://127.0.0.1:4000
              </span>
            </div>
            <span className="shrink-0 inline-flex items-center gap-1.5 font-mono text-[10px] uppercase tracking-wider text-[#19a05f] border border-[#19a05f]/30 bg-[#19a05f]/10 rounded-full px-2 py-0.5">
              <span className="w-1.5 h-1.5 rounded-full bg-[#19a05f]" />
              WAL sync
            </span>
          </div>

          {/* Terminal Output Area */}
          <div ref={outputRef} className="flex-1 overflow-y-auto px-4 sm:px-5 py-4 space-y-3.5 font-mono text-[12px] sm:text-[13px]">
            {history.map((h, i) => (
              <div key={i} className="space-y-1">
                <div className="flex items-baseline gap-2">
                  <span className="text-[#7084ff] font-semibold shrink-0">sider&gt;</span>
                  <span className="text-[#ffffff] break-all">{h.cmd}</span>
                  <span className="text-[10px] text-[#595855] ml-auto shrink-0">{h.time}</span>
                </div>
                <div
                  className={`whitespace-pre-wrap break-words pl-4 sm:pl-[3.6rem] leading-relaxed ${
                    h.output.startsWith("ERR") ? "text-[#f87171]" : "text-[#c9c7c0]"
                  }`}
                >
                  {h.output}
                </div>
              </div>
            ))}
          </div>

          {/* Terminal Input Line (NO autoFocus so page does not auto-scroll on mount) */}
          <form
            onSubmit={handleFormSubmit}
            className="px-4 sm:px-5 py-3 border-t border-white/10 bg-[#0f0f0f] flex items-center gap-2 shrink-0"
          >
            <span className="font-mono text-[#7084ff] font-semibold text-[13px]">sider&gt;</span>
            <input
              type="text"
              value={inputVal}
              onChange={(e) => setInputVal(e.target.value)}
              placeholder="Type HELP, or try PUTEX session 60 auth"
              aria-label="Sider command"
              className="flex-1 min-w-0 bg-transparent border-none text-[#ffffff] font-mono text-[13px] outline-none placeholder:text-[#595855]"
            />
            <button
              type="submit"
              className="shrink-0 text-[11px] font-medium bg-[#ffffff] text-[#000000] hover:bg-[#dfdcd5] px-3.5 py-1.5 rounded-full transition-colors"
            >
              Run &#8629;
            </button>
          </form>
        </div>
      </div>

      {/* Quick Command Suggestions */}
      <div className="w-full max-w-7xl mx-auto mt-5 flex flex-wrap items-center gap-2">
        <span className="text-[11px] uppercase tracking-[0.1em] text-[#595855] mr-1">Quick run</span>
        {QUICK_COMMANDS.map((cmd) => (
          <button
            key={cmd}
            onClick={() => executeCommand(cmd)}
            className="text-[11px] font-mono bg-[#e7e5e4]/70 hover:bg-[#000000] hover:text-[#ffffff] text-[#000000] px-3 py-1 rounded-full border border-black/10 transition-colors"
          >
            {cmd}
          </button>
        ))}
      </div>

      {/* Cloud Alpha Promotion Banner */}
      <CloudCallout cta="Test Cloud Alpha" className="max-w-7xl mt-12">
        Looking for managed instances? <strong className="text-[#ffffff] font-medium">Sider Cloud Public Alpha</strong> is
        live on bare-metal region <RegionChip>ind-tbn-1</RegionChip> with sub-millisecond SkipList latency.
      </CloudCallout>
    </section>
  );
}
