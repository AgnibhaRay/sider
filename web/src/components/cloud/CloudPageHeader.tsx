import React from "react";
import Link from "next/link";
import { SiderLogo } from "../SiderLogo";

interface CloudPageHeaderProps {
  badge: string;
  className?: string;
  children: React.ReactNode;
}

/* The header pill of the Cloud pages other than the landing page. */
export function CloudPageHeader({ badge, className = "max-w-[1200px]", children }: CloudPageHeaderProps) {
  return (
    <div className={`w-full mx-auto pt-6 px-3 sm:px-4 ${className}`}>
      <header className="w-full bg-[#191919] border border-white/10 rounded-[60px] px-4 sm:px-6 h-14 flex items-center justify-between gap-3">
        <Link href="/cloud" className="flex items-center gap-2 sm:gap-3 shrink-0">
          <SiderLogo size={24} inverted />
          <span className="text-[15px] font-medium text-white tracking-[-0.02em]">Sider Cloud</span>
          <span className="hidden sm:inline text-[10px] font-mono uppercase bg-[#405bff]/20 text-[#8c9cff] border border-[#405bff]/40 px-2 py-0.5 rounded-[30px]">
            {badge}
          </span>
        </Link>
        <div className="flex items-center gap-3 sm:gap-4 text-[13px] text-[#d1d3d4]">{children}</div>
      </header>
    </div>
  );
}
