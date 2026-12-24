"use client";

import React, { useState } from "react";
import { BUILD_FROM_SOURCE, DOCKER, go, java, python, redisCli } from "@/data/snippets";
import { ArchitectureVisualizer } from "./ArchitectureVisualizer";
import { CodeBlock } from "./CodeBlock";
import { SectionHeader } from "./SectionHeader";

const TIERS = [
  {
    tier: "Tier 01 · Memory",
    title: "Skip List MemTable",
    body: "A sorted, multi-level linked list in RAM that holds the newest writes. Search and insertion take O(log n) steps on average, and readers never wait for the writer.",
    spec: "One writer, any number of readers",
  },
  {
    tier: "Tier 02 · Logging",
    title: "Write-Ahead Log",
    body: "Every write is appended to the log and synced to disk before it is acknowledged. After a crash the log is replayed. Concurrent writers share one sync.",
    spec: "CRC32C on every record",
  },
  {
    tier: "Tier 03 · Persistence",
    title: "Bloom SSTables",
    body: "Immutable sorted files made of small checksummed blocks. A Bloom filter in memory rules most tables out, and an index finds the one block that can hold the key.",
    spec: "16 KiB blocks · 10 filter bits per key",
  },
];

const LOCAL = { host: "localhost", port: 4000 };
const SNIPPETS = [BUILD_FROM_SOURCE, redisCli(LOCAL), go(LOCAL), python(LOCAL), java(LOCAL), DOCKER];

export function ArchitectureSection() {
  const [snippet, setSnippet] = useState(SNIPPETS[0]);

  return (
    <section
      id="architecture"
      className="relative z-10 w-full bg-[#c4c3b6] text-[#000000] px-5 sm:px-12 py-24 sm:py-32 select-none border-t border-[#dfdcd5] scroll-mt-20"
    >
      <SectionHeader
        folio="05"
        label="System Architecture"
        title="ANATOMY OF SIDER"
        lede="An interactive diagram of the log-structured merge pipeline. Follow writes, reads, compaction and pub/sub through memory and disk."
      />

      {/* 3D diagram */}
      <div className="w-full max-w-6xl mx-auto mb-16 sm:mb-20">
        <ArchitectureVisualizer />
      </div>

      {/* Grid of 3 Architectural Folio Cards */}
      <div className="w-full max-w-6xl mx-auto grid grid-cols-1 md:grid-cols-3 gap-4 sm:gap-6 mb-16">
        {TIERS.map((t) => (
          <div
            key={t.title}
            className="group bg-[#e7e5e4] p-6 rounded-[12px] border border-[#dfdcd5] flex flex-col transition-colors hover:border-black/30"
          >
            <div className="text-[10px] uppercase tracking-[0.14em] text-[#595855] mb-3 font-medium">{t.tier}</div>
            <h3 className="font-davinci text-[26px] leading-[1.2] tracking-[-0.13px] font-normal mb-3">{t.title}</h3>
            <p className="text-[15px] leading-[1.6] text-[#595855] text-pretty">{t.body}</p>
            <div className="mt-auto pt-6">
              <div className="pt-3 border-t border-black/10 text-[11px] font-mono uppercase text-[#595855]">{t.spec}</div>
            </div>
          </div>
        ))}
      </div>

      {/* Driver Integration Folio Plate */}
      <div className="w-full max-w-4xl mx-auto bg-[#e7e5e4] rounded-[12px] border border-[#dfdcd5] overflow-hidden">
        <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-3 px-5 sm:px-6 py-4 border-b border-[#dfdcd5]">
          <h3 className="text-[11px] uppercase tracking-[0.12em] font-medium">Run it and connect</h3>
          <div className="flex p-1 rounded-full bg-black/[0.06] border border-black/10 overflow-x-auto no-scrollbar self-start sm:self-auto">
            {SNIPPETS.map((s) => (
              <button
                key={s.id}
                type="button"
                aria-pressed={snippet === s}
                onClick={() => setSnippet(s)}
                className={`whitespace-nowrap text-[12px] px-3 py-1.5 rounded-full transition-colors ${
                  snippet === s ? "bg-[#000000] text-[#ffffff]" : "text-[#595855] hover:text-[#000000]"
                }`}
              >
                {s.label}
              </button>
            ))}
          </div>
        </div>

        <CodeBlock code={snippet.code} className="bg-[#0a0a0a]" />
      </div>
    </section>
  );
}
