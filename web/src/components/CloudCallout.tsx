"use client";

import React from "react";

interface CloudCalloutProps {
  children: React.ReactNode;
  cta: string;
  href?: string;
  className?: string;
}

/* Ink banner promoting Sider Cloud, shared by the CLI and benchmark folios */
export function CloudCallout({
  children,
  cta,
  href = "https://sider-cloud.vercel.app",
  className = "",
}: CloudCalloutProps) {
  return (
    <div
      className={`w-full mx-auto rounded-[14px] bg-[#000000] text-[#ffffff] border border-white/10 p-5 sm:p-6 flex flex-col sm:flex-row items-start sm:items-center justify-between gap-4 ${className}`}
    >
      <div className="flex items-start sm:items-center gap-3">
        <span className="relative flex w-2 h-2 mt-1.5 sm:mt-0 shrink-0" aria-hidden="true">
          <span className="absolute inset-0 rounded-full bg-[#405bff] animate-ping opacity-60" />
          <span className="relative w-2 h-2 rounded-full bg-[#405bff]" />
        </span>
        <p className="text-[13px] sm:text-[14px] leading-relaxed text-[#dfdcd5] text-pretty">{children}</p>
      </div>
      <a
        href={href}
        className="w-full sm:w-auto shrink-0 inline-flex items-center justify-center gap-2 px-5 py-2.5 rounded-full bg-[#405bff] hover:bg-[#344bd6] text-[#ffffff] text-[12px] font-medium transition-colors whitespace-nowrap"
      >
        {cta}
        <span aria-hidden="true">&rarr;</span>
      </a>
    </div>
  );
}

export function RegionChip({ children }: { children: React.ReactNode }) {
  return (
    <code className="font-mono text-[12px] text-[#a3b1ff] bg-white/10 px-1.5 py-0.5 rounded-[4px]">
      {children}
    </code>
  );
}
