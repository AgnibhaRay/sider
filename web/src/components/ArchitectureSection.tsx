"use client";

import React, { useState } from "react";
import { ThreeArchitectureVisualizer } from "./ThreeArchitectureVisualizer";
import { SectionHeader } from "./SectionHeader";

const TIERS = [
  {
    tier: "Tier 01 · Memory",
    title: "SkipList MemTable",
    body: "Probabilistic multi-level linked list maintaining sorted keys in RAM. Provides O(log N) search and insertion without lock contention or expensive tree rebalancing.",
    spec: "Concurrency: mutex-protected",
  },
  {
    tier: "Tier 02 · Logging",
    title: "Binary Write-Ahead Log",
    body: "Append-only binary log with 8-byte TTL timestamps and CRC integrity checks. Instant crash recovery replays committed transactions into RAM in sub-100ms.",
    spec: "Integrity: zero-loss replay",
  },
  {
    tier: "Tier 03 · Persistence",
    title: "Bloom SSTables",
    body: "Immutable disk tables with sparse index blocks and FNV-1a BitSets. Reads query the Bloom filter first, bypassing physical disk I/O when a key does not exist.",
    spec: "Efficiency: 90%+ disk skip",
  },
];

const DRIVERS = {
  cli: {
    label: "Sider CLI",
    code: `# 1. Compile Sider single static binary
$ go build -o sider main.go

# 2. Start the database engine on :4000
$ ./sider --port 4000

# 3. Connect interactive Sider CLI
$ sider-cli --host 127.0.0.1 --port 4000`,
  },
  java: {
    label: "Java",
    code: `// Production Java / Spring Boot Driver
try (SiderClient client = new SiderClient("localhost", 4000)) {
  client.putex("session:user:42", 3600, "auth_token_99");
  long ttl = client.ttl("session:user:42");
  System.out.println("Session remaining seconds: " + ttl);
  client.publish("audit:channel", "User 42 logged in");
}`,
  },
  python: {
    label: "Python",
    code: `# Production Python Driver (py-driver.py)
import sider

client = sider.Client(host="127.0.0.1", port=4000)
client.put("price:btc", "98450.20")
val = client.get("price:btc")
print(f"BTC Price: {val}")`,
  },
  docker: {
    label: "Docker",
    code: `# Pull and run Sider v2 with persistent data mount
$ docker run -d -p 4000:4000 -v $(pwd)/data:/root/data --name sider-db sider:latest

# Verify health & interactive netcat connection
$ nc localhost 4000`,
  },
};

type DriverId = keyof typeof DRIVERS;

const isComment = (line: string) => line.startsWith("#") || line.startsWith("//");

export function ArchitectureSection() {
  const [activeDriver, setActiveDriver] = useState<DriverId>("cli");
  const [copied, setCopied] = useState(false);

  const code = DRIVERS[activeDriver].code;

  const handleCopy = async () => {
    // Copy runnable lines only: drop comments and the shell prompt
    const runnable = code
      .split("\n")
      .filter((l) => !isComment(l))
      .map((l) => l.replace(/^\$ /, ""))
      .join("\n")
      .trim();
    try {
      await navigator.clipboard.writeText(runnable);
      setCopied(true);
      setTimeout(() => setCopied(false), 1600);
    } catch {
      // Clipboard unavailable (insecure context); leave the button as-is
    }
  };

  return (
    <section
      id="architecture"
      className="relative z-10 w-full bg-[#c4c3b6] text-[#000000] px-5 sm:px-12 py-24 sm:py-32 select-none border-t border-[#dfdcd5] scroll-mt-20"
    >
      <SectionHeader
        folio="05"
        label="System Architecture"
        title="ANATOMY OF SIDER"
        lede="Interactive 3D exploration of the Log-Structured Merge pipeline. Inspect live write, read, compaction, and pub/sub flows across memory and persistent disk tiers."
      />

      {/* 3D Interactive Three.js Architecture Visualizer */}
      <div className="w-full max-w-6xl mx-auto mb-16 sm:mb-20">
        <ThreeArchitectureVisualizer />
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
          <div className="text-[11px] uppercase tracking-[0.12em] font-medium">Client Drivers &amp; Deployment</div>
          <div className="flex p-1 rounded-full bg-black/[0.06] border border-black/10 overflow-x-auto no-scrollbar self-start sm:self-auto">
            {(Object.keys(DRIVERS) as DriverId[]).map((id) => (
              <button
                key={id}
                onClick={() => setActiveDriver(id)}
                className={`whitespace-nowrap text-[12px] px-3 py-1.5 rounded-full transition-colors ${
                  activeDriver === id ? "bg-[#000000] text-[#ffffff]" : "text-[#595855] hover:text-[#000000]"
                }`}
              >
                {DRIVERS[id].label}
              </button>
            ))}
          </div>
        </div>

        {/* Code Frame */}
        <div className="relative bg-[#0a0a0a] text-[#ffffff]">
          <button
            onClick={handleCopy}
            className="absolute top-3 right-3 text-[11px] font-mono px-2.5 py-1 rounded-full border border-white/15 text-[#a7a9ac] hover:text-[#ffffff] hover:border-white/40 transition-colors bg-[#0a0a0a]"
          >
            {copied ? "Copied ✓" : "Copy"}
          </button>
          <pre className="p-5 sm:p-6 pr-20 font-mono text-[12px] sm:text-[13px] leading-relaxed overflow-x-auto select-text">
            {code.split("\n").map((line, i) => (
              <div key={i} className="min-h-[1.6em]">
                {isComment(line) ? (
                  <span className="text-[#6d6c68]">{line}</span>
                ) : line.startsWith("$ ") ? (
                  <>
                    <span className="text-[#7084ff]">$ </span>
                    {line.slice(2)}
                  </>
                ) : (
                  line
                )}
              </div>
            ))}
          </pre>
        </div>
      </div>
    </section>
  );
}
