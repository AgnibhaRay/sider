import React from "react";
import Image from "next/image";
import { HexagonGroup } from "./Hexagon";
import { ConstellationBackdrop } from "./ConstellationBackdrop";
import { ScrollReveal } from "./ScrollReveal";
import { SectionHeader } from "./SectionHeader";

const FEATURES = [
  {
    title: "MemTable & WAL Durability",
    image: "/paintings/hare.jpg",
    alt: "Still life with a hare, by Jan Fyt",
    spec: "CRC32C · group commit",
    body: "Every write is appended to a checksummed log and fsynced before it is acknowledged. Concurrent writers share one fsync. After a crash the log is replayed into memory.",
  },
  {
    title: "Bloom-Filtered Reads",
    image: "/paintings/amphora.jpg",
    alt: "Flowers in an amphora, by Orsola Caccia",
    spec: "10 bits per key",
    body: "Every SSTable keeps a Bloom filter in memory. When the filter rules a key out, that table is never read, so most lookups of missing keys need no disk access.",
  },
  {
    title: "Streaming Pub/Sub Broker",
    image: "/paintings/butterfly.jpg",
    alt: "Flowers with a butterfly, by Joris Hoefnagel",
    spec: "TCP :4000 · at most once",
    body: "Publish and subscribe on the same port as your data. Delivery is in memory and at most once, and a subscriber that falls too far behind is disconnected instead of slowing publishers.",
  },
];

export function FeatureSection() {
  return (
    <section
      id="engine"
      className="relative z-10 w-full bg-[#000000] text-[#ffffff] px-6 sm:px-12 py-24 sm:py-32 select-none overflow-hidden scroll-mt-20"
    >
      {/* Three.js Constellation of LSM Nodes */}
      <ConstellationBackdrop />

      <div className="relative z-10 w-full max-w-7xl mx-auto">
        <SectionHeader folio="02" label="Engine Architecture" title="SIDER V2 EXPLAINED" tone="dark" />

        {/* 3-Column Grid: Davinci caption, circular painting crop, hexagon indicator, technical copy */}
        <div className="w-full max-w-6xl mx-auto grid grid-cols-1 md:grid-cols-3 gap-16 md:gap-[28px]">
          {FEATURES.map((f, i) => (
            <ScrollReveal key={f.title} delayMs={(i + 1) * 100}>
              <div className="flex flex-col items-center text-center group">
                <h3 className="font-davinci text-[#ffffff] text-[22px] leading-[1.33] tracking-[-0.11px] font-normal mb-6 transition-transform group-hover:-translate-y-1">
                  {f.title}
                </h3>

                {/* Circular crop of classical painting with a hairline orbit ring */}
                <div className="relative mb-6 p-2 rounded-full border border-white/15 transition-colors group-hover:border-white/40">
                  <div className="w-[184px] h-[184px] sm:w-[200px] sm:h-[200px] rounded-full overflow-hidden bg-[#808080]">
                    <Image
                      src={f.image}
                      alt={f.alt}
                      width={400}
                      height={400}
                      className="w-full h-full object-cover group-hover:scale-110 transition-transform duration-700"
                    />
                  </div>
                </div>

                <div className="mb-5">
                  <HexagonGroup stroke="#ffffff" activeIndex={i} count={3} size={12} />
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
