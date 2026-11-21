"use client";

import React from "react";
import { ScrollReveal } from "./ScrollReveal";

interface SectionHeaderProps {
  folio: string;
  label: string;
  title: React.ReactNode;
  lede?: React.ReactNode;
  tone?: "light" | "dark";
}

/* Shared folio header: corner labels joined by a hairline, monumental Davinci title, optional lede */
export function SectionHeader({ folio, label, title, lede, tone = "light" }: SectionHeaderProps) {
  const dark = tone === "dark";

  return (
    <div className="w-full max-w-7xl mx-auto mb-14 sm:mb-20">
      <div
        className={`flex items-center gap-4 text-[11px] sm:text-[12px] uppercase tracking-[0.12em] mb-12 sm:mb-16 ${
          dark ? "text-[#808080]" : "text-[#595855]"
        }`}
      >
        <span className="whitespace-nowrap">Folio No. {folio}</span>
        <span className={`h-px flex-1 ${dark ? "bg-white/15" : "bg-black/15"}`} />
        <span className="whitespace-nowrap">{label}</span>
      </div>

      <ScrollReveal className="text-center">
        <h2
          className={`font-davinci text-[44px] sm:text-[72px] md:text-[94px] font-medium leading-[0.9] tracking-[-0.85px] text-balance ${
            dark ? "text-[#ffffff]" : "text-[#000000]"
          }`}
        >
          {title}
        </h2>
        {lede && (
          <p
            className={`mt-6 text-[15px] sm:text-[17px] leading-relaxed max-w-2xl mx-auto text-balance ${
              dark ? "text-[#a8a6a0]" : "text-[#595855]"
            }`}
          >
            {lede}
          </p>
        )}
      </ScrollReveal>
    </div>
  );
}
