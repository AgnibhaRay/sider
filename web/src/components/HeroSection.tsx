import React from "react";

const HERO_STATS = [
  { value: "0", unit: "deps", label: "Go standard library" },
  { value: "fsync", unit: "", label: "Before every OK" },
  { value: "RESP2", unit: "", label: "Redis clients connect" },
];

export function HeroSection() {
  return (
    <section
      id="top"
      className="w-full h-full min-h-[calc(100vh-3.5rem)] bg-[#c4c3b6] flex flex-col justify-between overflow-hidden pt-10 sm:pt-12 select-none relative"
    >
      {/* Center Cluster */}
      <div className="flex-1 flex flex-col items-center justify-center text-center px-5 w-full max-w-5xl mx-auto z-10">
        {/* Eyebrow */}
        <div className="inline-flex items-center gap-2 mb-6 px-3 py-1 rounded-full border border-black/15 text-[11px] uppercase tracking-[0.12em] text-[#595855]">
          <span className="w-1.5 h-1.5 rounded-full bg-[#000000]" />
          SiderDB v2 &middot; <span className="hidden sm:inline">Open-source </span>LSM engine in Go
        </div>

        {/* Headline: Davinci serif with italic 'on' */}
        <h1 className="font-davinci text-[#000000] text-[40px] sm:text-[56px] md:text-[68px] leading-[0.95] tracking-[-0.6px] font-medium text-balance">
          HIGH PERSISTENCE <span className="italic font-normal">on</span> SILICON
        </h1>

        <p className="mt-5 max-w-xl text-[15px] sm:text-[16px] leading-relaxed text-[#3d3c3a] text-pretty">
          A zero-dependency key-value store with a synchronous write-ahead log, Bloom-filtered
          SSTables and a built-in pub/sub broker. One static binary.
        </p>

        {/* Stat Trio: hairline-separated figures */}
        <dl className="mt-8 grid grid-cols-3 w-full max-w-lg border-y border-black/15">
          {HERO_STATS.map((s, i) => (
            <div key={s.label} className={`flex flex-col-reverse justify-end py-3 sm:py-4 ${i > 0 ? "border-l border-black/15" : ""}`}>
              <dt className="mt-1.5 text-[10px] sm:text-[11px] uppercase tracking-[0.1em] text-[#595855]">
                {s.label}
              </dt>
              <dd className="font-davinci text-[24px] sm:text-[32px] leading-none text-[#000000]">
                {s.value}
                {s.unit && (
                  <span className="font-grotesk text-[11px] sm:text-[12px] ml-1 text-[#595855] tracking-normal">
                    {s.unit}
                  </span>
                )}
              </dd>
            </div>
          ))}
        </dl>

        {/* Action Buttons: Cloud primary, CLI simulation secondary, source tertiary */}
        <div className="mt-8 flex flex-wrap items-center justify-center gap-3">
          <a
            href="https://sider-cloud.vercel.app"
            className="inline-flex items-center gap-2 bg-[#000000] text-[#ffffff] px-5 py-2.5 rounded-full text-[13px] font-medium hover:bg-[#1f1f1f] transition-colors"
          >
            <span className="w-1.5 h-1.5 rounded-full bg-[#405bff] animate-pulse" />
            Try Sider Cloud alpha
            <span aria-hidden="true">&rarr;</span>
          </a>

          <a
            href="#interactive-terminal"
            className="inline-flex items-center gap-2 border border-[#000000] text-[#000000] px-5 py-2.5 rounded-full text-[13px] hover:bg-[#000000] hover:text-[#ffffff] transition-colors"
          >
            <span className="font-mono text-[12px]" aria-hidden="true">&gt;_</span>
            Try the CLI simulation
          </a>

          <a
            href="https://github.com/AgnibhaRay/sider"
            target="_blank"
            rel="noopener noreferrer"
            className="inline-flex items-center gap-1.5 px-3 py-2.5 text-[13px] text-[#000000] underline-offset-4 hover:underline"
          >
            <svg width="14" height="14" viewBox="0 0 24 24" fill="currentColor" aria-hidden="true">
              <path
                fillRule="evenodd"
                clipRule="evenodd"
                d="M12 2C6.477 2 2 6.484 2 12.017c0 4.425 2.865 8.18 6.839 9.504.5.092.682-.217.682-.483 0-.237-.008-.868-.013-1.703-2.782.605-3.369-1.343-3.369-1.343-.454-1.158-1.11-1.466-1.11-1.466-.908-.62.069-.608.069-.608 1.003.07 1.53 1.032 1.53 1.032.892 1.53 2.341 1.088 2.91.832.092-.647.35-1.088.636-1.338-2.22-.253-4.555-1.113-4.555-4.951 0-1.093.39-1.988 1.029-2.688-.103-.253-.446-1.272.098-2.65 0 0 .84-.27 2.75 1.026A9.564 9.564 0 0112 6.844c.85.004 1.705.115 2.504.337 1.909-1.296 2.747-1.027 2.747-1.027.546 1.379.202 2.398.1 2.651.64.7 1.028 1.595 1.028 2.688 0 3.848-2.339 4.695-4.566 4.943.359.309.678.92.678 1.855 0 1.338-.012 2.419-.012 2.747 0 .268.18.58.688.482A10.019 10.019 0 0022 12.017C22 6.484 17.522 2 12 2z"
              />
            </svg>
            View source
            <span aria-hidden="true">&#8599;</span>
          </a>
        </div>
      </div>

      {/* Monumental Hero Wordmark: Davinci serif, intentionally cropped at the bottom edge.
          Scales with both width and height so the cluster above never collides on short laptops. */}
      <div className="w-full flex justify-center items-end overflow-hidden pointer-events-none mt-6 z-10">
        <div
          className="font-davinci text-[#000000] font-medium tracking-[-3.37px] leading-[0.84] whitespace-nowrap"
          style={{
            fontSize: "clamp(110px, min(25vw, 40vh), 374px)",
            transform: "translateY(12%)",
          }}
          aria-hidden="true"
        >
          SIDER
        </div>
      </div>
    </section>
  );
}
