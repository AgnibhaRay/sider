"use client";

import React, { useEffect } from "react";
import { SiderDbHeader } from "./SiderDbHeader";
import { ScrollProgress } from "./ScrollProgress";
import { CustomCursor } from "./CustomCursor";
import { HeroSection } from "./HeroSection";
import { PaintingSection } from "./PaintingSection";
import { FeatureSection } from "./FeatureSection";
import { TerminalSection } from "./TerminalSection";
import { BenchmarkSection } from "./BenchmarkSection";
import { ArchitectureSection } from "./ArchitectureSection";
import { SiderDbFooter } from "./SiderDbFooter";

export function SiderDbLanding() {
  useEffect(() => {
    // Ensure the page always starts at top on initial load
    if (typeof window !== "undefined" && !window.location.hash) {
      window.scrollTo(0, 0);
    }
  }, []);

  return (
    <main className="min-h-screen bg-[#c4c3b6] text-[#000000] flex flex-col relative overflow-x-clip">
      {/* Bespoke Renaissance Caliper Custom Cursor */}
      <CustomCursor />

      {/* Delicate Scroll Progress Hairline Indicator */}
      <ScrollProgress />

      {/* Adaptive Header: Fixed at top on SIDER hero, transforms to floating pill when SIDER page ends */}
      <SiderDbHeader />

      {/* Hero & Painting Curtain Stage: Hero stays fixed in place, Painting scrolls up and covers it */}
      <div className="relative w-full pt-14">
        <div className="sticky top-14 w-full h-[calc(100vh-3.5rem)] overflow-hidden z-0 bg-[#c4c3b6]">
          <HeroSection />
        </div>
        <div className="relative z-10 w-full bg-[#000000]">
          <PaintingSection />
        </div>
      </div>

      {/* Pitch-Black Feature Section (Ink Room): Three.js circular glowing node constellation */}
      <div className="relative z-20 w-full bg-[#000000]">
        <FeatureSection />
      </div>

      {/* Interactive Sider Command Folio & Live CLI Playground */}
      <div className="relative z-20 w-full bg-[#c4c3b6]">
        <TerminalSection />
      </div>

      {/* Empirical Benchmark Study */}
      <div className="relative z-20 w-full bg-[#e7e5e4]">
        <BenchmarkSection />
      </div>

      {/* Architectural Folio & Driver Integrations */}
      <div className="relative z-20 w-full bg-[#c4c3b6]">
        <ArchitectureSection />
      </div>

      {/* SiderDB Footer with Agnibha Ray socials and Sider Cloud promotion */}
      <div className="relative z-20 w-full bg-[#141414]">
        <SiderDbFooter />
      </div>
    </main>
  );
}
