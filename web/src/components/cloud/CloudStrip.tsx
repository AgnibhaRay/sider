import React from "react";

/* The thin blue strip at the top of every Cloud page. */
export function CloudStrip({ badge, children }: { badge: string; children: React.ReactNode }) {
  return (
    <div className="w-full min-h-10 py-1.5 px-3 text-white text-[11px] sm:text-[12px] font-medium flex items-center justify-center gap-2 border-b border-[#414042]/50 z-50 sticky top-0 bg-[#0e0e0e] bg-[linear-gradient(179deg,rgba(64,91,255,0.25)_1.06%,rgba(112,132,255,0.06)_123.42%)]">
      <span className="font-mono text-[#8c9cff] uppercase font-bold tracking-wider text-[9px] sm:text-[10px] px-2 py-0.5 rounded-[30px] bg-[#405bff]/20 border border-[#405bff]/40 shrink-0">
        {badge}
      </span>
      <span className="text-[#d1d3d4] text-center">{children}</span>
    </div>
  );
}
