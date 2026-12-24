"use client";

import React, { useState } from "react";
import Link from "next/link";
import { UserButton } from "@clerk/nextjs";
import { SITES } from "@/lib/site";
import { useAccount } from "@/lib/use-account";
import { SiderLogo } from "../SiderLogo";

const LINKS = [
  { href: "#build", label: "Blueprints" },
  { href: "#docs", label: "Documentation" },
  { href: "#start", label: "Get started" },
  { href: "#specs", label: "Where it runs" },
  { href: "#quickstart", label: "Clients" },
];

export function CloudNav() {
  const { isLoaded, isSignedIn, user } = useAccount();
  const [menuOpen, setMenuOpen] = useState(false);

  return (
    <div className="w-full max-w-[1240px] mx-auto pt-3 sm:pt-6 px-3 sm:px-4 sticky top-12 z-40">
      <header className="w-full bg-[#191919] border border-white/10 rounded-[60px] px-3.5 sm:px-6 h-13 sm:h-14 flex items-center justify-between gap-2 sm:gap-3 backdrop-blur-md">
        <Link href="/cloud" className="flex items-center gap-2 sm:gap-2.5 shrink-0 whitespace-nowrap">
          <SiderLogo size={22} inverted />
          <span className="text-[14px] sm:text-[15px] font-medium text-white tracking-[-0.02em]">Sider Cloud</span>
          <span className="text-[10px] font-mono uppercase bg-[#405bff]/20 text-[#8c9cff] border border-[#405bff]/40 px-2 py-0.5 rounded-[30px] hidden sm:inline-block">
            Alpha
          </span>
        </Link>

        <nav aria-label="Main" className="hidden lg:flex items-center gap-5 text-[13px] text-[#d1d3d4] font-medium shrink-0">
          {LINKS.map((link) => (
            <a key={link.href} href={link.href} className="hover:text-white transition-colors whitespace-nowrap">
              {link.label}
            </a>
          ))}
          <a
            href={SITES.db.url}
            className="text-[#a7a9ac] hover:text-white transition-colors whitespace-nowrap text-[12px] px-2 py-1 rounded-[20px] bg-white/5 border border-white/10"
          >
            SiderDB
          </a>
        </nav>

        <div className="flex items-center gap-2 sm:gap-3 shrink-0 whitespace-nowrap">
          {isLoaded && isSignedIn && (
            <div className="flex items-center gap-2">
              <span className="text-[11px] font-mono text-[#a7a9ac] hidden xl:inline max-w-[140px] truncate">
                {user.primaryEmailAddress?.emailAddress}
              </span>
              <UserButton />
            </div>
          )}
          {isLoaded && !isSignedIn && (
            <>
              <Link
                href="/sign-in"
                className="px-2.5 sm:px-3 py-1 text-[12px] sm:text-[13px] font-medium text-[#d1d3d4] hover:text-white transition-colors"
              >
                Sign in
              </Link>
              <Link
                href="/sign-up"
                className="px-3 sm:px-4 py-1.5 rounded-[30px] border border-[#414042] bg-[#191919] hover:bg-[#2c2c2c] text-[12px] sm:text-[13px] font-medium text-white transition-colors hidden md:inline-block"
              >
                Sign up
              </Link>
            </>
          )}
          <Link
            href="/console"
            className="px-3.5 sm:px-5 py-1.5 rounded-[30px] bg-[#405bff] hover:bg-[#344bd6] text-white text-[12px] sm:text-[13px] font-medium transition-all shrink-0"
          >
            Console
          </Link>
          <button
            type="button"
            onClick={() => setMenuOpen((open) => !open)}
            className="lg:hidden p-2 rounded-full bg-[#0e0e0e] border border-[#414042] text-[#d1d3d4] hover:text-white transition-colors shrink-0"
            aria-label="Navigation menu"
            aria-expanded={menuOpen}
            aria-controls="cloud-menu"
          >
            <svg width="16" height="16" viewBox="0 0 16 16" stroke="currentColor" strokeWidth="1.5" aria-hidden="true">
              <path d={menuOpen ? "M3 3l10 10M13 3L3 13" : "M2 4h12M2 8h12M2 12h12"} />
            </svg>
          </button>
        </div>
      </header>

      {menuOpen && (
        <nav
          id="cloud-menu"
          aria-label="Main"
          className="lg:hidden mt-2 p-3 sm:p-4 rounded-[24px] bg-[#191919]/95 backdrop-blur-xl border border-[#405bff]/40 flex flex-col gap-1 font-medium text-[14px] text-white"
        >
          {LINKS.map((link) => (
            <a
              key={link.href}
              href={link.href}
              onClick={() => setMenuOpen(false)}
              className="p-3 rounded-[16px] hover:bg-[#252525]"
            >
              {link.label}
            </a>
          ))}
          <a href={SITES.db.url} className="p-3 rounded-[16px] bg-[#0e0e0e] border border-white/10 text-[#d1d3d4]">
            SiderDB, the engine
          </a>
        </nav>
      )}
    </div>
  );
}
