"use client";

import React, { useState, useRef, useEffect } from "react";
import { SectionHeader } from "./SectionHeader";
import { CloudCallout } from "./CloudCallout";
import { simulate, type Store } from "@/lib/line-simulator";
import { prefersReducedMotion } from "@/lib/motion";

interface CommandLog {
  cmd: string;
  output: string;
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
    title: "Expiry That Survives a Restart",
    body: "Every expiring key carries its absolute deadline, in Unix nanoseconds, in the write-ahead log and in every SSTable. A key that was due to expire during a crash is gone when the server comes back, and compaction reclaims its space.",
    commands: ["PUTEX session:token 3600 auth_hash", "TTL session:token", "EXPIRE session:token 7200"],
    run: "PUTEX session:token 3600 auth_hash",
    runLabel: "Run PUTEX",
  },
  {
    id: "clear",
    numeral: "II",
    tab: "Clear",
    title: "Clear a Whole Prefix",
    body: "Evict a tenant, a session group or a cache region with one command. CLEAR deletes every key that is live under the prefix when it runs, replies with how many there were, and returns only when all the deletions are durable.",
    commands: ["CLEAR user:", "GET user:1001"],
    run: "CLEAR user:",
    runLabel: "Run CLEAR",
  },
  {
    id: "pubsub",
    numeral: "III",
    tab: "Pub/Sub",
    title: "Pub/Sub on the Same Port",
    body: "Any connection can publish and subscribe, over the line protocol or with a Redis client. Messages live in memory and are delivered at most once: a subscriber that was away has missed them and should reload its state.",
    commands: ["SUBSCRIBE events:trades", "PUBLISH events:trades BTC/USD 98400"],
    run: "PUBLISH events:trades BTC/USD 98400",
    runLabel: "Run PUBLISH",
  },
  {
    id: "compaction",
    numeral: "IV",
    tab: "Compaction",
    title: "Compaction in the Background",
    body: "SSTables of similar size are merged without blocking reads or writes. Deleted and expired keys are dropped once a merge reaches the oldest table. Compaction starts by itself; COMPACT asks for it now.",
    commands: ["COMPACT", "INFO"],
    run: "COMPACT",
    runLabel: "Run COMPACT",
  },
];

const QUICK_COMMANDS = ["PUT vault:btc 85.42", "GET vault:btc", "PUTEX auth:token 30 active", "TTL auth:token", "INFO"];

export function TerminalSection() {
  const [activePlate, setActivePlate] = useState<PlateId>("ttl");

  const [store, setStore] = useState<Store>(() => ({
    "vault:btc": { val: "85.42" },
    "vault:eth": { val: "3250.00" },
    "session:token:9a": { val: "usr_active_904", expiresAt: Date.now() + 45000 },
    "user:1001": { val: "Leonardo da Vinci" },
    "user:1002": { val: "Luca Pacioli" },
  }));

  const [history, setHistory] = useState<CommandLog[]>([
    { cmd: "PING", output: "PONG" },
    { cmd: "GET user:1001", output: "Leonardo da Vinci" },
    { cmd: "TTL vault:btc", output: "-1" },
  ]);

  const [inputVal, setInputVal] = useState("");
  const outputRef = useRef<HTMLDivElement>(null);

  // Keep the newest output in view by scrolling the console pane only, never the page
  useEffect(() => {
    const el = outputRef.current;
    if (el) el.scrollTo({ top: el.scrollHeight, behavior: prefersReducedMotion() ? "auto" : "smooth" });
  }, [history]);

  const executeCommand = (raw: string) => {
    if (!raw.trim()) return;
    const result = simulate(store, raw, Date.now());
    setStore(result.store);
    setHistory((prev) => [...prev, { cmd: raw, output: result.output }]);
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
        lede="Four capabilities of the Sider line protocol. Read the plate, then run it in the console. The console is a simulation in your browser, with the same replies as the server; it is not connected to a database."
      />

      {/* Main Grid: Exhibition Wall Plaques (Left) and Interactive Terminal Console (Right) */}
      <div className="w-full max-w-7xl mx-auto grid grid-cols-1 lg:grid-cols-12 gap-6 lg:gap-8 items-stretch">
        <div className="lg:col-span-5 flex flex-col gap-4 min-w-0">
          {/* Plate Tabs: segmented control */}
          <div className="flex p-1 rounded-full bg-black/[0.06] border border-black/10 overflow-x-auto no-scrollbar">
            {PLATES.map((p) => (
              <button
                key={p.id}
                type="button"
                aria-pressed={activePlate === p.id}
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
              {plate.runLabel} in simulation <span aria-hidden="true">&rarr;</span>
            </button>
          </div>
        </div>

        {/* Right Column: Browser simulation of the line protocol */}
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
                sider &mdash; simulated in this page
              </span>
            </div>
            <span className="shrink-0 font-mono text-[10px] uppercase tracking-wider text-[#eab308] border border-[#eab308]/30 bg-[#eab308]/10 rounded-full px-2 py-0.5">
              Simulation
            </span>
          </div>

          {/* Terminal Output Area */}
          <div ref={outputRef} role="log" aria-label="Simulated output" tabIndex={0} className="flex-1 overflow-y-auto px-4 sm:px-5 py-4 space-y-3.5 font-mono text-[12px] sm:text-[13px]">
            {history.map((h, i) => (
              <div key={i} className="space-y-1">
                <div className="flex items-baseline gap-2">
                  <span className="text-[#7084ff] font-semibold shrink-0">sider&gt;</span>
                  <span className="text-[#ffffff] break-all">{h.cmd}</span>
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
              aria-label="Simulated Sider command"
              className="flex-1 min-w-0 bg-transparent border-none text-[#ffffff] font-mono text-[13px] outline-none placeholder:text-[#8a8884]"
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
      <CloudCallout cta="See Sider Cloud" className="max-w-7xl mt-12">
        Would you rather not run a server? <strong className="text-[#ffffff] font-medium">Sider Cloud</strong> is a public
        alpha that gives each database its own engine process, log and token.
      </CloudCallout>
    </section>
  );
}
