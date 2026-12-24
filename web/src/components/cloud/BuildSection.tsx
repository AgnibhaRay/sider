"use client";

import React, { useRef, useState } from "react";
import Link from "next/link";
import { BLUEPRINTS } from "@/data/blueprints";
import { CopyButton } from "../CopyButton";
import { LaserBorderCard } from "../LaserBorderCard";
import { ScrollReveal } from "../ScrollReveal";

export function BuildSection() {
  const [selected, setSelected] = useState(BLUEPRINTS[0]);
  const dialogRef = useRef<HTMLDialogElement>(null);

  return (
    <section id="build" className="w-full max-w-[1200px] mx-auto px-4 sm:px-6 py-20 scroll-mt-24">
      {/* Section Eyebrow & Title */}
      <ScrollReveal variant="drop" delayMs={50}>
        <div className="text-center mb-12">
          <div className="inline-flex items-center gap-2 px-4 py-1 rounded-[30px] bg-[#191919] border border-[#405bff]/40 text-[11px] text-[#7084ff] font-mono font-semibold uppercase tracking-wider mb-3 shadow-[0_0_20px_rgba(64,91,255,0.2)]">
            Blueprints
          </div>
          <h2 className="text-[28px] sm:text-[44px] font-medium text-white tracking-tight leading-tight px-2">
            Start from something
            <br />
            <span className="bg-gradient-to-r from-[#405bff] via-[#7084ff] to-[#00f0ff] bg-clip-text text-transparent">
              that already runs.
            </span>
          </h2>
          <p className="text-[13px] sm:text-[16px] text-[#d1d3d4] max-w-2xl mx-auto mt-3 px-2">
            Four small starters. Copy a <code className="text-[#00f0ff] font-mono px-1.5 py-0.5 rounded bg-white/5 border border-white/10">build.md</code>{" "}
            into your coding agent, or run the program in it as it is.
          </p>
        </div>
      </ScrollReveal>

      <div className="grid grid-cols-1 md:grid-cols-2 gap-6 mb-12">
        {BLUEPRINTS.map((blueprint, index) => {
          const isSelected = selected === blueprint;
          return (
            <ScrollReveal
              key={blueprint.id}
              variant={index % 2 === 0 ? "swoop-left" : "swoop-right"}
              delayMs={index * 80}
              enableTilt
              className="h-full"
            >
              <article
                className={`h-full flex flex-col rounded-[24px] sm:rounded-[28px] p-4 sm:p-6 transition-colors duration-300 border ${
                  isSelected
                    ? "bg-[#1f1f2e] border-[#405bff]"
                    : "bg-[#191919] border-[#414042] hover:border-[#7084ff]/60 hover:bg-[#1d1d1d]"
                }`}
              >
                <div className="flex items-center justify-between gap-2 mb-4 text-[10px] font-mono">
                  <span className="px-2.5 py-0.5 rounded-[30px] bg-[#405bff]/20 border border-[#405bff]/40 font-bold text-[#8c9cff] uppercase">
                    {blueprint.level}
                  </span>
                  <span className="uppercase text-[#a7a9ac] bg-[#0e0e0e] px-2.5 py-0.5 rounded-[30px] border border-white/10">
                    {blueprint.badge}
                  </span>
                </div>

                <h3 className="text-[19px] font-semibold text-white tracking-tight mb-2">{blueprint.title}</h3>
                <p className="text-[13px] text-[#a7a9ac] leading-relaxed mb-4">{blueprint.story}</p>

                <ul className="flex flex-wrap gap-1.5 mb-5">
                  {blueprint.stack.map((item) => (
                    <li
                      key={item}
                      className="px-2 py-0.5 rounded-[4px] text-[10px] font-mono bg-[#0e0e0e] text-[#d1d3d4] border border-[#414042]"
                    >
                      {item}
                    </li>
                  ))}
                </ul>

                <div className="mt-auto flex flex-col sm:flex-row items-stretch sm:items-center gap-2.5 pt-4 border-t border-[#414042]/60">
                  <CopyButton
                    text={blueprint.buildMd}
                    label="Copy build.md"
                    copiedLabel="Copied build.md"
                    className="w-full sm:flex-1 py-2.5 px-4 rounded-[30px] text-[12px] font-medium font-mono transition-all bg-[#405bff] hover:bg-[#344bd6] text-white"
                  />
                  <button
                    type="button"
                    aria-pressed={isSelected}
                    onClick={() => setSelected(blueprint)}
                    className="w-full sm:w-auto px-4 py-2.5 rounded-[30px] bg-[#0e0e0e] hover:bg-[#2c2c2c] border border-[#414042] text-[12px] text-[#d1d3d4] hover:text-white transition-colors"
                  >
                    {isSelected ? "Steps shown below" : "Show the steps"}
                  </button>
                </div>
              </article>
            </ScrollReveal>
          );
        })}
      </div>

      {/* Selected blueprint */}
      <ScrollReveal variant="swoop-up" delayMs={100}>
        <LaserBorderCard glowColor="#00f0ff">
          <div className="p-4 sm:p-8" aria-live="polite">
            <div className="flex flex-col sm:flex-row sm:items-center justify-between pb-6 border-b border-[#414042] gap-4">
              <div>
                <span className="text-[11px] font-mono text-[#00f0ff] font-semibold uppercase">{selected.level}</span>
                <h3 className="text-[22px] font-semibold text-white tracking-tight mt-1">{selected.title}</h3>
                <p className="text-[13px] text-[#a7a9ac] mt-1">{selected.tagline}</p>
              </div>
              <div className="flex flex-col sm:flex-row items-stretch sm:items-center gap-2.5 w-full sm:w-auto shrink-0">
                <button
                  type="button"
                  onClick={() => dialogRef.current?.showModal()}
                  className="px-5 py-2.5 rounded-[30px] bg-[#405bff] hover:bg-[#344bd6] text-white text-[13px] font-medium transition-all"
                >
                  Read build.md
                </button>
                <Link
                  href="/console"
                  className="px-5 py-2.5 rounded-[30px] bg-[#0e0e0e] hover:bg-[#2c2c2c] border border-[#414042] text-white text-[13px] font-medium transition-colors text-center"
                >
                  Open the console
                </Link>
              </div>
            </div>

            <ol className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4 mt-6">
              {selected.steps.map((step, i) => (
                <li key={step.title} className="p-4 rounded-[16px] bg-[#0e0e0e] border border-[#414042]/70">
                  <div className="text-[12px] font-mono font-bold text-[#8c9cff] mb-2">
                    {i + 1}. {step.title}
                  </div>
                  <p className="text-[12px] text-[#d1d3d4] leading-relaxed">{step.detail}</p>
                </li>
              ))}
            </ol>
          </div>
        </LaserBorderCard>
      </ScrollReveal>

      <dialog
        ref={dialogRef}
        aria-labelledby="blueprint-title"
        // A click on the backdrop targets the dialog itself
        onClick={(e) => e.target === e.currentTarget && e.currentTarget.close()}
        className="m-auto bg-[#191919] text-[#d1d3d4] border border-[#405bff]/60 rounded-[20px] sm:rounded-[28px] w-[min(46rem,calc(100vw-1.5rem))] max-h-[88vh] backdrop:bg-black/85 overflow-hidden"
      >
        <div className="flex flex-col max-h-[88vh]">
          <div className="p-4 sm:p-6 border-b border-[#414042] flex items-center justify-between gap-4">
            <h3 id="blueprint-title" className="text-[18px] font-semibold text-white">
              {selected.title}
            </h3>
            <form method="dialog">
              <button className="px-3 py-1.5 rounded-full bg-[#0e0e0e] border border-[#414042] text-[12px] text-[#a7a9ac] hover:text-white">
                Close
              </button>
            </form>
          </div>
          <pre
            tabIndex={0}
            className="p-4 sm:p-6 overflow-auto flex-1 font-mono text-[12px] leading-relaxed bg-[#0e0e0e] select-text [tab-size:4]"
          >
            {selected.buildMd}
          </pre>
          <div className="p-4 border-t border-[#414042] flex justify-end">
            <CopyButton
              text={selected.buildMd}
              label="Copy build.md"
              className="px-5 py-2 rounded-[30px] bg-[#405bff] hover:bg-[#344bd6] text-white text-[12px] font-medium font-mono transition-all"
            />
          </div>
        </div>
      </dialog>
    </section>
  );
}
