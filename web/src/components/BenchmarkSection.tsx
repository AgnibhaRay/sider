import React from "react";
import { benchmarks, type BenchmarkResult, type BenchmarkRun } from "@/data/benchmarks";
import { REPO_URL } from "@/lib/site";
import { ScrollReveal } from "./ScrollReveal";
import { SectionHeader } from "./SectionHeader";

/* Shown until a run is published; a published run brings its own commands. */
const HOW_TO_RUN = `git clone ${REPO_URL} && cd sider
go build -o sider main.go
go build -o sider-bench ./cmd/sider-bench

# In one terminal: Sider with its default, fsync before every reply
./sider

# In another: the same load against Sider, and against Redis if it runs here
./sider-bench --target sider=127.0.0.1:4000 --target redis=127.0.0.1:6379`;

const PRINCIPLES = [
  { title: "Same durability", body: "Sider syncs before it replies. The fair Redis setting is appendfsync always." },
  { title: "Same client", body: "sider-bench speaks RESP2 to both servers with the same code, connections and key sequence." },
  { title: "Same machine", body: "Disks differ by orders of magnitude in fsync speed, so only compare runs from one machine." },
];

const format = (value: number, unit: string) =>
  `${value.toLocaleString("en-US", { maximumFractionDigits: value < 100 ? 2 : 0 })} ${unit}`;

export function BenchmarkSection({ run = benchmarks }: { run?: BenchmarkRun }) {
  const measured = run.results.length > 0;

  return (
    <section
      id="benchmarks"
      className="w-full bg-[#e7e5e4] text-[#000000] px-5 sm:px-12 py-24 sm:py-32 border-t border-b border-[#dfdcd5] scroll-mt-20"
    >
      <SectionHeader
        folio="04"
        label="Benchmarks"
        title="BENCHMARK STUDY"
        lede={
          measured
            ? `Sider ${run.siderVersion} on ${run.machine}, measured on ${run.measuredAt}.`
            : "No results are published yet. Run the study on your own hardware; it takes one to a few minutes per server, depending on how fast the disk syncs."
        }
      />

      {measured ? <Results run={run} /> : <Principles />}

      <ScrollReveal delayMs={150} className="w-full max-w-5xl mx-auto bg-white/55 rounded-[12px] border border-[#dfdcd5] overflow-hidden">
        <div className="px-5 sm:px-6 py-4 border-b border-[#dfdcd5]">
          <h3 className="text-[12px] uppercase font-semibold tracking-[0.08em]">How to reproduce</h3>
          {measured && <p className="mt-2 text-[13px] text-[#595855] leading-relaxed">{run.method}</p>}
        </div>
        <pre
          tabIndex={0}
          className="bg-[#0a0a0a] text-[#ffffff] p-5 sm:p-6 font-mono text-[12px] sm:text-[13px] leading-relaxed overflow-x-auto"
        >
          <code>{run.reproduce || HOW_TO_RUN}</code>
        </pre>
      </ScrollReveal>
    </section>
  );
}

function Principles() {
  return (
    <ScrollReveal
      delayMs={100}
      className="w-full max-w-5xl mx-auto grid grid-cols-1 sm:grid-cols-3 border-y border-black/15 mb-14"
    >
      {PRINCIPLES.map((p, i) => (
        <div
          key={p.title}
          className={`py-6 sm:py-8 px-5 text-center ${i > 0 ? "border-t sm:border-t-0 sm:border-l border-black/15" : ""}`}
        >
          <h3 className="font-davinci text-[26px] sm:text-[30px] leading-none tracking-[-0.3px]">{p.title}</h3>
          <p className="mt-3 text-[13px] leading-relaxed text-[#595855] max-w-[260px] mx-auto">{p.body}</p>
        </div>
      ))}
    </ScrollReveal>
  );
}

function Results({ run }: { run: BenchmarkRun }) {
  return (
    <>
      <div className="w-full max-w-5xl mx-auto grid grid-cols-1 md:grid-cols-2 gap-4 mb-4">
        {run.results.map((r, i) => (
          <ScrollReveal key={r.id} delayMs={(i % 4) * 50}>
            <ResultCard result={r} />
          </ScrollReveal>
        ))}
      </div>
      <dl className="w-full max-w-5xl mx-auto flex flex-wrap gap-x-6 gap-y-1 mb-14 text-[12px] text-[#595855]">
        {[
          ["Machine", run.machine],
          ["System", run.os],
          ["Sider", run.siderVersion],
          ["Commit", run.commit],
          ["Date", run.measuredAt],
        ].map(([label, value]) => (
          <div key={label} className="flex gap-1.5">
            <dt>{label}</dt>
            <dd className="text-[#000000] font-mono">{value}</dd>
          </div>
        ))}
      </dl>
    </>
  );
}

function ResultCard({ result: r }: { result: BenchmarkResult }) {
  const max = Math.max(r.sider, r.redis ?? 0);
  const rows = [
    { name: "Sider", value: r.sider, bar: "bg-[#000000]", text: "text-[#000000] font-semibold" },
    { name: "Redis", value: r.redis, bar: "bg-[#8a8884]", text: "text-[#595855]" },
  ];

  return (
    <div className="h-full bg-white/55 p-5 sm:p-6 rounded-[12px] border border-[#dfdcd5] flex flex-col">
      <div className="flex items-start justify-between gap-3 mb-1.5">
        <h3 className="text-[14px] font-semibold uppercase tracking-[0.04em] leading-snug">{r.label}</h3>
        <span className="shrink-0 text-[10px] uppercase tracking-[0.08em] px-2 py-0.5 rounded-full border border-black/10 text-[#595855] font-mono whitespace-nowrap">
          {r.direction} is better
        </span>
      </div>
      <p className="text-[12px] text-[#595855] mb-5 leading-normal">{r.config}</p>
      <dl className="space-y-3 font-mono text-[11px] mt-auto">
        {rows.map((row) => (
          <div key={row.name} className={`grid grid-cols-[52px_1fr_auto] items-center gap-3 ${row.text}`}>
            <dt>{row.name}</dt>
            <dd className="contents">
              <span className="h-2 rounded-full bg-black/[0.06] overflow-hidden" aria-hidden="true">
                <span
                  className={`block h-full rounded-full ${row.bar}`}
                  style={{ width: row.value && max > 0 ? `${Math.max(1, (row.value / max) * 100)}%` : 0 }}
                />
              </span>
              <span className="text-right min-w-[88px]">
                {row.value === null ? "not measured" : format(row.value, r.unit)}
              </span>
            </dd>
          </div>
        ))}
      </dl>
    </div>
  );
}
