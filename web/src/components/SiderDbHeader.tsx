"use client";

import React, { useState, useEffect } from "react";
import { SiderLogo } from "./SiderLogo";

const NAV_LINKS = [
  { id: "engine", label: "Engine" },
  { id: "interactive-terminal", label: "Live CLI" },
  { id: "benchmarks", label: "Benchmarks" },
  { id: "architecture", label: "Architecture" },
];

export function SiderDbHeader() {
  const [isFloating, setIsFloating] = useState(false);
  const [activeId, setActiveId] = useState<string | null>(null);

  useEffect(() => {
    const handleScroll = () => {
      // Transition to floating pill once scrolled past the SIDER hero section
      setIsFloating(window.scrollY > window.innerHeight * 0.75);

      // Highlight the folio currently under the header
      let current: string | null = null;
      for (const { id } of NAV_LINKS) {
        const el = document.getElementById(id);
        if (el && el.getBoundingClientRect().top <= 140) current = id;
      }
      setActiveId(current);
    };

    window.addEventListener("scroll", handleScroll, { passive: true });
    handleScroll();
    return () => window.removeEventListener("scroll", handleScroll);
  }, []);

  return (
    <header
      className={`fixed z-50 transition-all duration-300 select-none flex items-center justify-between gap-3 ${
        isFloating
          ? "top-3 sm:top-4 left-1/2 -translate-x-1/2 w-[calc(100%-24px)] sm:w-[92%] max-w-[1100px] h-14 bg-[#141414]/85 border border-white/10 rounded-full pl-4 pr-2 sm:pl-6 sm:pr-2.5 backdrop-blur-md text-[#ffffff]"
          : "top-0 left-0 w-full h-14 bg-[#c4c3b6]/95 backdrop-blur-sm px-4 sm:px-10 border-b border-black/10 text-[#000000]"
      }`}
    >
      {/* Brand Identity — Bespoke Sider SVG Logo */}
      <a href="#top" className="flex items-center gap-2.5 shrink-0" aria-label="Sider Home">
        <SiderLogo size={isFloating ? 26 : 30} inverted={isFloating} />
        <span className="text-[13px] uppercase font-medium tracking-[0.12em]">Sider</span>
        {isFloating && (
          <span className="hidden lg:inline-block text-[9px] font-mono uppercase bg-[#405bff]/20 text-[#a3b1ff] border border-[#405bff]/40 px-2 py-0.5 rounded-full ml-1">
            ind-tbn-1
          </span>
        )}
      </a>

      {/* Folio Navigation */}
      <nav className="hidden md:flex items-center gap-1" aria-label="Sections">
        {NAV_LINKS.map(({ id, label }) => {
          const active = activeId === id;
          return (
            <a
              key={id}
              href={`#${id}`}
              className={`px-3 py-1.5 rounded-full text-[12px] transition-colors ${
                isFloating
                  ? active
                    ? "bg-white/10 text-[#ffffff]"
                    : "text-[#a7a9ac] hover:text-[#ffffff]"
                  : active
                  ? "bg-black/10 text-[#000000]"
                  : "text-[#595855] hover:text-[#000000]"
              }`}
            >
              {label}
            </a>
          );
        })}
      </nav>

      {/* GitHub + Sider Cloud CTA */}
      <div className="flex items-center gap-1.5 sm:gap-3 shrink-0">
        <a
          href="https://github.com/AgnibhaRay/sider"
          target="_blank"
          rel="noopener noreferrer"
          className={`flex items-center gap-1.5 px-2 py-1.5 text-[12px] transition-colors ${
            isFloating ? "text-[#a7a9ac] hover:text-[#ffffff]" : "text-[#595855] hover:text-[#000000]"
          }`}
          aria-label="GitHub Repository"
        >
          <svg width="16" height="16" viewBox="0 0 24 24" fill="currentColor" aria-hidden="true">
            <path
              fillRule="evenodd"
              clipRule="evenodd"
              d="M12 2C6.477 2 2 6.484 2 12.017c0 4.425 2.865 8.18 6.839 9.504.5.092.682-.217.682-.483 0-.237-.008-.868-.013-1.703-2.782.605-3.369-1.343-3.369-1.343-.454-1.158-1.11-1.466-1.11-1.466-.908-.62.069-.608.069-.608 1.003.07 1.53 1.032 1.53 1.032.892 1.53 2.341 1.088 2.91.832.092-.647.35-1.088.636-1.338-2.22-.253-4.555-1.113-4.555-4.951 0-1.093.39-1.988 1.029-2.688-.103-.253-.446-1.272.098-2.65 0 0 .84-.27 2.75 1.026A9.564 9.564 0 0112 6.844c.85.004 1.705.115 2.504.337 1.909-1.296 2.747-1.027 2.747-1.027.546 1.379.202 2.398.1 2.651.64.7 1.028 1.595 1.028 2.688 0 3.848-2.339 4.695-4.566 4.943.359.309.678.92.678 1.855 0 1.338-.012 2.419-.012 2.747 0 .268.18.58.688.482A10.019 10.019 0 0022 12.017C22 6.484 17.522 2 12 2z"
            />
          </svg>
          <span className="hidden sm:inline">GitHub</span>
        </a>

        <a
          href="https://sider-cloud.vercel.app"
          className={`inline-flex items-center gap-2 px-3.5 sm:px-4 py-2 rounded-full text-[12px] font-medium whitespace-nowrap transition-colors ${
            isFloating
              ? "bg-[#405bff] text-[#ffffff] hover:bg-[#344bd6]"
              : "bg-[#000000] text-[#ffffff] hover:bg-[#1f1f1f]"
          }`}
        >
          <span className={`w-1.5 h-1.5 rounded-full animate-pulse ${isFloating ? "bg-white" : "bg-[#405bff]"}`} />
          <span className="sm:hidden">Cloud</span>
          <span className="hidden sm:inline">Sider Cloud Alpha</span>
          <span aria-hidden="true" className="opacity-70">&rarr;</span>
        </a>
      </div>
    </header>
  );
}
