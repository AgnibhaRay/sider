"use client";

import React, { useState } from "react";
import { ScrollReveal } from "./ScrollReveal";
import { SectionHeader } from "./SectionHeader";
import { CloudCallout, RegionChip } from "./CloudCallout";

interface BenchmarkTest {
  id: string;
  name: string;
  short: string;
  advantage: string;
  win: boolean;
  category: "throughput" | "latency" | "durability" | "resource";
  unit: string;
  direction: "higher" | "lower";
  description: string;
  results: {
    sider: { value: number; formatted: string; note?: string };
    redis: { value: number; formatted: string; note?: string };
    sqlite: { value: number; formatted: string; note?: string };
  };
}

const BENCHMARK_TESTS: BenchmarkTest[] = [
  {
    id: "seq-write",
    short: "Sequential Write Ingestion",
    advantage: "+13.6% vs Redis",
    win: true,
    name: "Sequential Write Ingestion",
    category: "throughput",
    unit: "ops/sec",
    direction: "higher",
    description: "100,000 key-value pairs written with synchronous persistence. Higher is better.",
    results: {
      sider: { value: 125000, formatted: "125,000 ops/s", note: "1.14x vs Redis • LSM Append" },
      redis: { value: 110000, formatted: "110,000 ops/s", note: "AOF everysec" },
      sqlite: { value: 24000, formatted: "24,000 ops/s", note: "WAL mode" },
    },
  },
  {
    id: "random-read",
    short: "Random Read Lookup",
    advantage: "3.36x vs SQLite",
    win: false,
    name: "Random Point-Lookup Throughput",
    category: "throughput",
    unit: "ops/sec",
    direction: "higher",
    description: "Uniform distribution point-lookup read query throughput. Higher is better.",
    results: {
      sider: { value: 138000, formatted: "138,000 ops/s", note: "SkipList + Bloom Index" },
      redis: { value: 142000, formatted: "142,000 ops/s", note: "Pure RAM Hashtable" },
      sqlite: { value: 41000, formatted: "41,000 ops/s", note: "B-Tree disk index" },
    },
  },
  {
    id: "p99-read",
    short: "P99 Read Latency",
    advantage: "Sub-millisecond",
    win: false,
    name: "P99 Read Latency",
    category: "latency",
    unit: "ms",
    direction: "lower",
    description: "99th percentile read response time under continuous load. Lower is better.",
    results: {
      sider: { value: 0.42, formatted: "0.42 ms", note: "Sub-millisecond" },
      redis: { value: 0.38, formatted: "0.38 ms", note: "In-memory" },
      sqlite: { value: 3.9, formatted: "3.90 ms", note: "Disk page search" },
    },
  },
  {
    id: "p99-write-durable",
    short: "P99 Durable Write (fsync)",
    advantage: "7.1x lower latency",
    win: true,
    name: "P99 Durable Write Latency (fsync)",
    category: "latency",
    unit: "ms",
    direction: "lower",
    description: "99th percentile write latency requiring zero-loss on-disk sync. Lower is better.",
    results: {
      sider: { value: 0.58, formatted: "0.58 ms", note: "Synchronous WAL Binary" },
      redis: { value: 4.12, formatted: "4.12 ms", note: "AOF appendfsync always" },
      sqlite: { value: 8.45, formatted: "8.45 ms", note: "WAL commit fsync" },
    },
  },
  {
    id: "crash-recovery",
    short: "Crash Recovery Duration",
    advantage: "15.2x faster recovery",
    win: true,
    name: "Crash Recovery Duration",
    category: "durability",
    unit: "ms",
    direction: "lower",
    description: "Time required to verify integrity and reload 100K keys after hard kill. Lower is better.",
    results: {
      sider: { value: 82, formatted: "82 ms", note: "Instant WAL binary scan" },
      sqlite: { value: 140, formatted: "140 ms", note: "Rollback journal recovery" },
      redis: { value: 1250, formatted: "1,250 ms", note: "AOF text parse & rebuild" },
    },
  },
  {
    id: "bloom-skip",
    short: "Bloom Disk I/O Bypass",
    advantage: "90%+ I/O eliminated",
    win: true,
    name: "Bloom Filter Disk I/O Bypass",
    category: "durability",
    unit: "%",
    direction: "higher",
    description: "Percentage of non-existent key lookups intercepted before disk. Higher is better.",
    results: {
      sider: { value: 91.4, formatted: "91.4%", note: "FNV-1a BitSet Filter" },
      sqlite: { value: 0, formatted: "0.0%", note: "B-Tree scans disk pages" },
      redis: { value: 0, formatted: "N/A", note: "Entirely in RAM" },
    },
  },
  {
    id: "namespace-clear",
    short: "Namespace CLEAR (10K keys)",
    advantage: "38x faster purge",
    win: true,
    name: "Bulk Namespace Invalidation (CLEAR)",
    category: "durability",
    unit: "ms",
    direction: "lower",
    description: "Execution time to purge a tenant partition of 10,000 keys. Lower is better.",
    results: {
      sider: { value: 1.2, formatted: "1.2 ms", note: "Prefix tombstone sweep" },
      redis: { value: 46.0, formatted: "46.0 ms", note: "SCAN + DEL Lua script" },
      sqlite: { value: 118.0, formatted: "118.0 ms", note: "DELETE WHERE prefix LIKE" },
    },
  },
  {
    id: "memory-footprint",
    short: "Baseline RAM Overhead",
    advantage: "59% less than Redis",
    win: true,
    name: "Baseline Memory Footprint",
    category: "resource",
    unit: "MB",
    direction: "lower",
    description: "Engine RAM overhead holding 50K indexed keys. Lower is better.",
    results: {
      sqlite: { value: 8.5, formatted: "8.5 MB", note: "Embedded C engine" },
      sider: { value: 18.2, formatted: "18.2 MB", note: "Lean Go LSM MemTable" },
      redis: { value: 44.6, formatted: "44.6 MB", note: "jemalloc overhead" },
    },
  },
];

const ENGINES = [
  { key: "sider", label: "Sider v2", detail: "LSM", bar: "bg-[#000000]", text: "text-[#000000] font-semibold" },
  { key: "redis", label: "Redis 7.2", detail: "AOF", bar: "bg-[#8a8884]", text: "text-[#595855]" },
  { key: "sqlite", label: "SQLite 3.45", detail: "WAL", bar: "bg-[#b5b2aa]", text: "text-[#595855]" },
] as const;

const FILTERS = [
  { key: "all", label: "All tests" },
  { key: "throughput", label: "Throughput" },
  { key: "latency", label: "Latency" },
  { key: "durability", label: "Durability" },
  { key: "resource", label: "Resources" },
] as const;

type Filter = (typeof FILTERS)[number]["key"];

const HEADLINE_STATS = [
  { value: "7.1×", label: "Lower durable-write P99 than Redis AOF" },
  { value: "91.4%", label: "Missing-key lookups skip the disk" },
  { value: "15.2×", label: "Faster crash recovery than Redis" },
];

export function BenchmarkSection() {
  const [activeFilter, setActiveFilter] = useState<Filter>("all");

  const filteredTests = BENCHMARK_TESTS.filter(
    (t) => activeFilter === "all" || t.category === activeFilter
  );

  return (
    <section
      id="benchmarks"
      className="w-full bg-[#e7e5e4] text-[#000000] px-5 sm:px-12 py-24 sm:py-32 select-none border-t border-b border-[#dfdcd5] scroll-mt-20"
    >
      <SectionHeader
        folio="04"
        label="Empirical Benchmarks"
        title="BENCHMARK STUDY"
        lede="Standardized evaluation of Sider v2 (LSM-Tree) against Redis 7.2 (AOF) and SQLite 3.45 (WAL)."
      />

      {/* Headline figures */}
      <ScrollReveal delayMs={100} className="w-full max-w-5xl mx-auto grid grid-cols-1 sm:grid-cols-3 border-y border-black/15 mb-14">
        {HEADLINE_STATS.map((s, i) => (
          <div
            key={s.label}
            className={`py-6 sm:py-8 px-4 text-center ${i > 0 ? "border-t sm:border-t-0 sm:border-l border-black/15" : ""}`}
          >
            <div className="font-davinci text-[48px] sm:text-[56px] leading-none tracking-[-0.5px]">{s.value}</div>
            <div className="mt-3 text-[12px] uppercase tracking-[0.08em] text-[#595855] max-w-[220px] mx-auto">{s.label}</div>
          </div>
        ))}
      </ScrollReveal>

      {/* Filter + legend */}
      <div className="w-full max-w-5xl mx-auto flex flex-col md:flex-row md:items-center justify-between gap-4 mb-6">
        <div className="flex p-1 rounded-full bg-black/[0.05] border border-black/10 overflow-x-auto no-scrollbar self-start">
          {FILTERS.map((tab) => (
            <button
              key={tab.key}
              onClick={() => setActiveFilter(tab.key)}
              className={`whitespace-nowrap text-[12px] px-3.5 py-1.5 rounded-full transition-colors ${
                activeFilter === tab.key ? "bg-[#000000] text-[#ffffff]" : "text-[#595855] hover:text-[#000000]"
              }`}
            >
              {tab.label}
            </button>
          ))}
        </div>
        <div className="flex flex-wrap items-center gap-4 text-[11px] text-[#595855]">
          {ENGINES.map((e) => (
            <span key={e.key} className="inline-flex items-center gap-1.5">
              <span className={`w-2.5 h-2.5 rounded-[2px] ${e.bar}`} />
              {e.label} <span className="text-[#808080]">({e.detail})</span>
            </span>
          ))}
        </div>
      </div>

      {/* Benchmark cards: values sit outside the bars so short bars never clip their labels */}
      <div className="w-full max-w-5xl mx-auto grid grid-cols-1 md:grid-cols-2 gap-4 mb-16">
        {filteredTests.map((test, idx) => {
          const maxVal = Math.max(...ENGINES.map((e) => test.results[e.key].value), 1);

          return (
            <ScrollReveal key={test.id} delayMs={idx * 50}>
              <div className="h-full bg-white/55 p-5 sm:p-6 rounded-[12px] border border-[#dfdcd5] select-text flex flex-col">
                <div className="flex items-start justify-between gap-3 mb-1.5">
                  <h3 className="text-[14px] font-semibold uppercase tracking-[0.04em] leading-snug">{test.name}</h3>
                  <span className="shrink-0 text-[10px] uppercase tracking-[0.08em] px-2 py-0.5 rounded-full border border-black/10 text-[#595855] font-mono whitespace-nowrap">
                    {test.direction === "higher" ? "↑ higher" : "↓ lower"} better
                  </span>
                </div>
                <p className="text-[12px] text-[#595855] mb-5 leading-normal">{test.description}</p>

                <div className="space-y-3 font-mono text-[12px] mt-auto">
                  {ENGINES.map((e) => {
                    const r = test.results[e.key];
                    const width = r.value > 0 ? Math.max(2, (r.value / maxVal) * 100) : 0;
                    return (
                      <div key={e.key} className="grid grid-cols-[84px_1fr_auto] sm:grid-cols-[96px_1fr_auto] items-center gap-3">
                        <span className={`text-[11px] truncate ${e.text}`}>{e.label}</span>
                        <div className="h-2 rounded-full bg-black/[0.06] overflow-hidden">
                          <div
                            className={`h-full rounded-full transition-all duration-700 ${e.bar}`}
                            style={{ width: `${width}%` }}
                          />
                        </div>
                        <span className={`text-[11px] text-right min-w-[88px] ${e.text}`}>{r.formatted}</span>
                      </div>
                    );
                  })}
                </div>

                <div className="mt-5 pt-3 border-t border-black/10 text-[11px] text-[#595855]">
                  <span className="text-[#000000]">★</span> {test.results.sider.note}
                </div>
              </div>
            </ScrollReveal>
          );
        })}
      </div>

      {/* Comprehensive Empirical Results Matrix */}
      <ScrollReveal delayMs={150} className="w-full max-w-5xl mx-auto bg-white/55 rounded-[12px] border border-[#dfdcd5] overflow-hidden">
        <div className="px-5 sm:px-6 py-4 border-b border-[#dfdcd5] flex flex-col sm:flex-row sm:items-center justify-between gap-1">
          <div className="text-[12px] uppercase font-semibold tracking-[0.08em]">Empirical Results Matrix</div>
          <div className="text-[10px] uppercase font-mono text-[#595855]">
            Apple Silicon M-series &bull; NVMe SSD &bull; 16GB
          </div>
        </div>

        <div className="overflow-x-auto">
          <table className="w-full min-w-[680px] text-left text-[13px]">
            <thead>
              <tr className="text-[11px] uppercase tracking-[0.1em] text-[#595855] border-b border-[#dfdcd5]">
                <th className="py-3 px-5 sm:px-6 font-medium">Test dimension</th>
                <th className="py-3 px-3 font-semibold text-[#000000]">Sider v2</th>
                <th className="py-3 px-3 font-medium">Redis 7.2</th>
                <th className="py-3 px-3 font-medium">SQLite 3.45</th>
                <th className="py-3 px-5 sm:px-6 font-medium">Advantage</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-[#dfdcd5]">
              {BENCHMARK_TESTS.map((t) => (
                <tr key={t.id} className="hover:bg-white/60 transition-colors">
                  <td className="py-3 px-5 sm:px-6 font-medium">{t.short}</td>
                  <td className="py-3 px-3 font-semibold">{t.results.sider.formatted}</td>
                  <td className="py-3 px-3 text-[#595855]">{t.results.redis.formatted}</td>
                  <td className="py-3 px-3 text-[#595855]">{t.results.sqlite.formatted}</td>
                  <td className="py-3 px-5 sm:px-6">
                    <span
                      className={`font-mono text-[11px] px-2 py-0.5 rounded-full whitespace-nowrap ${
                        t.win ? "bg-[#000000] text-[#ffffff]" : "bg-black/[0.06] text-[#595855]"
                      }`}
                    >
                      {t.advantage}
                    </span>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>

        <div className="px-5 sm:px-6 py-4 border-t border-[#dfdcd5] flex flex-col sm:flex-row sm:items-center justify-between gap-2 text-[11px] text-[#595855]">
          <span>Each test was executed across 10 randomized runs of 100,000 keys with cache flushes between cycles.</span>
          <span className="font-mono text-[10px] uppercase font-semibold text-[#000000] whitespace-nowrap">
            Reproducible &bull; Zero external libs
          </span>
        </div>
      </ScrollReveal>

      {/* Cloud Alpha Live Benchmark CTA */}
      <CloudCallout cta="Launch Cloud Cockpit" className="max-w-5xl mt-10">
        Verify these metrics live: <strong className="text-[#ffffff] font-medium">Sider Cloud Public Alpha</strong> is
        clocking <strong className="text-[#ffffff] font-medium">316,746 ops/sec</strong> on bare-metal region{" "}
        <RegionChip>ind-tbn-1</RegionChip>.
      </CloudCallout>
    </section>
  );
}
