"use client";

import React, { useState } from "react";
import Image from "next/image";
import { prefersReducedMotion } from "@/lib/motion";

const SPECS = [
  { label: "Write-ahead log", value: "CRC32C, one fsync per group" },
  { label: "SSTables", value: "16 KiB checksummed blocks" },
  { label: "Bloom filter", value: "10 bits per key, in memory" },
  { label: "Compaction", value: "Size-tiered, in background" },
];

export function PaintingSection() {
  const [tiltStyle, setTiltStyle] = useState<React.CSSProperties>({});

  const handleMouseMove = (e: React.MouseEvent<HTMLDivElement>) => {
    if (prefersReducedMotion()) return;
    const rect = e.currentTarget.getBoundingClientRect();
    const rotX = ((e.clientY - rect.top) / rect.height - 0.5) * -16;
    const rotY = ((e.clientX - rect.left) / rect.width - 0.5) * 16;
    setTiltStyle({
      transform: `perspective(1000px) rotateX(${rotX.toFixed(2)}deg) rotateY(${rotY.toFixed(2)}deg)`,
      transition: "transform 0.08s ease-out",
    });
  };

  const handleMouseLeave = () => {
    setTiltStyle({
      transform: "perspective(1000px) rotateX(0deg) rotateY(0deg)",
      transition: "transform 0.6s ease-out",
    });
  };

  return (
    <section className="relative z-10 w-full min-h-screen overflow-hidden flex items-center justify-center bg-[#000000]">
      {/* Full-bleed painting: edge to edge, no overlay. It scrolls up over the hero. */}
      <Image
        src="/paintings/landscape.jpg"
        alt="Heroic Landscape with Rainbow, an oil painting by Joseph Anton Koch"
        fill
        sizes="100vw"
        className="object-cover object-[center_42%]"
      />

      {/* Museum wall plaque crediting the painting */}
      <div className="absolute right-4 bottom-4 sm:right-8 sm:bottom-8 z-10 text-right bg-[#000000]/75 backdrop-blur-sm px-3 py-2 text-[#dfdcd5] select-none">
        <div className="text-[9px] uppercase tracking-[0.14em] text-[#a8a6a0]">Plate I</div>
        <div className="font-davinci italic text-[13px] leading-tight text-[#ffffff]">Heroic Landscape with Rainbow</div>
        <div className="text-[10px] tracking-[0.04em]">Joseph Anton Koch</div>
      </div>

      {/* Dark card with notched corners and a 3D tilt */}
      <div
        onMouseMove={handleMouseMove}
        onMouseLeave={handleMouseLeave}
        style={tiltStyle}
        className="relative z-10 w-[90vw] max-w-[420px] aspect-square bg-[#000000] p-7 flex flex-col justify-between select-none notched-product-card"
      >
        <div>
          <div className="flex items-center justify-between border-b border-[#595855]/60 pb-3 mb-4 uppercase">
            <span className="text-[#ffffff] text-[12px] font-medium tracking-[0.06em]">Engine specification</span>
            <span className="text-[#808080] text-[10px] tracking-[0.04em]">TCP :4000</span>
          </div>

          <h2 className="font-davinci text-[#ffffff] text-[22px] leading-[1.33] tracking-[-0.11px] font-normal mb-3">
            LSM MemTable &amp; Durability
          </h2>

          <p className="text-[#dfdcd5] text-[13px] leading-[1.5] mb-5">
            A skip list in memory, a write-ahead log that is synced before every reply, and immutable
            Bloom-filtered SSTables on disk.
          </p>

          <dl className="space-y-2 border-t border-[#595855]/40 pt-3">
            {SPECS.map((s) => (
              <div key={s.label} className="flex items-center justify-between gap-3 text-[11px]">
                <dt className="text-[#808080] uppercase tracking-wider">{s.label}</dt>
                <dd className="text-[#ffffff] font-medium text-right">{s.value}</dd>
              </div>
            ))}
          </dl>
        </div>

        <div className="flex items-center justify-between pt-3 border-t border-[#595855]/40 text-[#ffffff] uppercase">
          <span className="text-[9px] tracking-[0.14em]" aria-hidden="true">
            Scroll
          </span>
          <a
            href="#architecture"
            className="text-[10px] tracking-[0.08em] underline hover:text-[#c4c3b6] transition-colors"
          >
            See the anatomy &rarr;
          </a>
        </div>
      </div>
    </section>
  );
}
