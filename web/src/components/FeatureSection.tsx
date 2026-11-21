"use client";

import React, { useState } from "react";
import { HexagonGroup } from "./Hexagon";
import { ThreeDarkCanvas } from "./ThreeDarkCanvas";
import { ScrollReveal } from "./ScrollReveal";
import { SectionHeader } from "./SectionHeader";

const FEATURES = [
  {
    title: "MemTable & WAL Durability",
    image: "/paintings/hare.jpg",
    alt: "Jan Fyt — Hare study representing MemTable durability",
    spec: "sider.wal · fsync",
    body: "Sequential append writes land in memory and disk synchronously. Crashes recover instantaneously by replaying the Write-Ahead Log without data loss.",
  },
  {
    title: "Bloom Filter Indexing",
    image: "/paintings/amphora.jpg",
    alt: "Orsola Caccia — Amphora study representing SSTable Bloom indexing",
    spec: "FNV-1a · 91.4% skip",
    body: "Every SSTable is indexed by an FNV-1a BitSet Bloom filter. Non-existent keys are caught before touching disk, eliminating 90%+ of random disk penalties.",
  },
  {
    title: "Streaming Pub/Sub Broker",
    image: "/paintings/butterfly.jpg",
    alt: "Joris Hoefnagel — Butterfly study representing real-time message fan-out",
    spec: "TCP :4000 · fan-out",
    body: "Multiplexed non-blocking TCP broker with broadcast channel fan-out. Stream notifications, invalidations, and events without Redis or Kafka overhead.",
  },
];

export function FeatureSection() {
  const [activeDots, setActiveDots] = useState<number[]>([0, 1, 2]);

  const toggleDot = (colIndex: number) => {
    setActiveDots((prev) => prev.map((d, i) => (i === colIndex ? (d + 1) % 3 : d)));
  };

  return (
    <section
      id="engine"
      className="relative z-10 w-full bg-[#000000] text-[#ffffff] px-6 sm:px-12 py-24 sm:py-32 select-none overflow-hidden scroll-mt-20"
    >
      {/* Three.js Constellation of LSM Nodes */}
      <ThreeDarkCanvas />

      <div className="relative z-10 w-full max-w-7xl mx-auto">
        <SectionHeader folio="02" label="Engine Architecture" title="SIDER V2 EXPLAINED" tone="dark" />

        {/* 3-Column Grid: Davinci caption, circular painting crop, hexagon indicator, technical copy */}
        <div className="w-full max-w-6xl mx-auto grid grid-cols-1 md:grid-cols-3 gap-16 md:gap-[28px]">
          {FEATURES.map((f, i) => (
            <ScrollReveal key={f.title} delayMs={(i + 1) * 100}>
              <div
                className="flex flex-col items-center text-center cursor-pointer group"
                onClick={() => toggleDot(i)}
              >
                <h3 className="font-davinci text-[#ffffff] text-[22px] leading-[1.33] tracking-[-0.11px] font-normal mb-6 transition-transform group-hover:-translate-y-1">
                  {f.title}
                </h3>

                {/* Circular crop of classical painting with a hairline orbit ring */}
                <div className="relative mb-6 p-2 rounded-full border border-white/15 transition-colors group-hover:border-white/40">
                  <div className="w-[184px] h-[184px] sm:w-[200px] sm:h-[200px] rounded-full overflow-hidden bg-[#808080]">
                    <img
                      src={f.image}
                      alt={f.alt}
                      className="w-full h-full object-cover group-hover:scale-110 transition-transform duration-700"
                    />
                  </div>
                </div>

                <div className="mb-5">
                  <HexagonGroup stroke="#ffffff" activeIndex={activeDots[i]} count={3} size={12} />
                </div>

                <p className="text-[#dfdcd5] text-[15px] leading-[1.6] max-w-[310px] text-pretty">{f.body}</p>

                <div className="mt-5 font-mono text-[10px] uppercase tracking-[0.12em] text-[#808080] border border-white/10 rounded-full px-3 py-1">
                  {f.spec}
                </div>
              </div>
            </ScrollReveal>
          ))}
        </div>
      </div>
    </section>
  );
}
