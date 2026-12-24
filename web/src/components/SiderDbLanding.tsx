import React from "react";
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
  return (
    <div className="min-h-screen bg-[#c4c3b6] text-[#000000] flex flex-col relative overflow-x-clip">
      {/* Bespoke Renaissance Caliper Custom Cursor */}
      <CustomCursor />

      {/* Delicate Scroll Progress Hairline Indicator */}
      <ScrollProgress />

      {/* Adaptive Header: Fixed at top on SIDER hero, transforms to floating pill when SIDER page ends */}
      <SiderDbHeader />

      <main>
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

        {/* Command folio with a browser simulation of the line protocol */}
        <div className="relative z-20 w-full bg-[#c4c3b6]">
          <TerminalSection />
        </div>

        <div className="relative z-20 w-full bg-[#e7e5e4]">
          <BenchmarkSection />
        </div>

        {/* Architectural Folio & Driver Integrations */}
        <div className="relative z-20 w-full bg-[#c4c3b6]">
          <ArchitectureSection />
        </div>
      </main>

      <div className="relative z-20 w-full bg-[#141414]">
        <SiderDbFooter />
      </div>
    </div>
  );
}
