import React from "react";
import { go, node, python, redisCli } from "@/data/snippets";
import { LaserBorderCard } from "../LaserBorderCard";
import { ScrollReveal } from "../ScrollReveal";
import { SiderLogo } from "../SiderLogo";
import { BuildSection } from "./BuildSection";
import { CloudFooter } from "./CloudFooter";
import { CloudNav } from "./CloudNav";
import { CloudStrip } from "./CloudStrip";
import { DocsSection } from "./DocsSection";
import { KineticStreamRibbon } from "./KineticStreamRibbon";
import { SnippetTabs } from "./SnippetTabs";
import { StartCard } from "./StartCard";

const EXAMPLE = { host: "localhost", port: 4000, token: "YOUR_TOKEN" };

const ENGINE = [
  { label: "Memtable", value: "8 MiB", note: "Sorted in memory, then written out" },
  { label: "Log records", value: "CRC32C", note: "Checked when the log is replayed" },
  { label: "Bloom filter", value: "10 bits", note: "Per key, kept in memory" },
  { label: "Table blocks", value: "16 KiB", note: "Checksummed, one read per lookup" },
];

const HOST = [
  { label: "Architecture", value: "x86_64, bare metal" },
  { label: "Processor", value: "Intel i5-9600, 6 cores" },
  { label: "Memory", value: "16 GB DDR4" },
  { label: "Storage", value: "480 GB NVMe SSD" },
];

export function CloudLanding() {
  return (
    <div className="min-h-screen bg-[#0e0e0e] text-white flex flex-col font-sans antialiased relative overflow-x-clip">
      <CloudStrip badge="Alpha">
        <strong className="text-white">Sider Cloud</strong> runs on one machine and is still being tested.
      </CloudStrip>
      <CloudNav />

      <main>
        <section className="w-full max-w-[1200px] mx-auto px-4 sm:px-6 pt-16 pb-20 relative">
          <ScrollReveal variant="swoop-up" delayMs={120}>
            <div className="text-center max-w-4xl mx-auto space-y-4">
              <h1 className="text-[44px] sm:text-[70px] lg:text-[88px] font-medium tracking-tight leading-[1.0] text-white">
                Hosted key-value.
                <br />
                <span className="bg-gradient-to-r from-[#405bff] via-[#7084ff] to-[#3dd6f5] bg-clip-text text-transparent">
                  Durable before every OK.
                </span>
              </h1>
              <p className="text-[17px] sm:text-[19px] text-[#d1d3d4] max-w-2xl mx-auto leading-relaxed pt-2">
                Sider databases without a server to look after. Each one is a separate engine process with its own token.
                Connect with a Redis client, Go or Python.
              </p>
            </div>
          </ScrollReveal>

          <ScrollReveal variant="drop" delayMs={240} enableTilt>
            <div id="start" className="mt-14 max-w-2xl mx-auto scroll-mt-32 relative">
              <StartCard />
            </div>
          </ScrollReveal>
        </section>

        <KineticStreamRibbon />

        <BuildSection />

        {/* White panel */}
        <section className="w-full max-w-[1200px] mx-auto px-4 sm:px-6 py-14">
          <ScrollReveal variant="swoop-up" delayMs={80} enableTilt>
            <div className="text-center mb-8">
              <span className="text-[11px] font-semibold text-[#7084ff] uppercase tracking-wider font-mono">The engine</span>
              <h2 className="text-[30px] sm:text-[38px] font-medium text-white tracking-tight mt-1">
                What is under every database
              </h2>
              <p className="text-[14px] text-[#a7a9ac]">The defaults of the open source engine, unchanged.</p>
            </div>

            <div className="bg-white text-[#1b1b1b] rounded-[20px] sm:rounded-[24px] p-4 sm:p-8 border border-white/20">
              <div className="flex items-center gap-3 pb-6 border-b border-[#e0e1e6]">
                <SiderLogo size={28} />
                <div>
                  <h3 className="text-[16px] font-semibold">Sider storage engine</h3>
                  <p className="text-[12px] text-[#60646c]">
                    Log-structured merge tree: write-ahead log, memtable, sorted tables
                  </p>
                </div>
              </div>
              <dl className="grid grid-cols-1 sm:grid-cols-2 md:grid-cols-4 gap-4 mt-6">
                {ENGINE.map((item) => (
                  <div key={item.label} className="p-4 rounded-[12px] bg-[#f7f7f8] border border-[#e0e1e6]">
                    <dt className="text-[11px] text-[#60646c] uppercase font-semibold">{item.label}</dt>
                    <dd>
                      <span className="block text-[24px] font-semibold font-mono mt-1">{item.value}</span>
                      <span className="text-[11px] text-[#60646c]">{item.note}</span>
                    </dd>
                  </div>
                ))}
              </dl>
            </div>
          </ScrollReveal>
        </section>

        <section
          id="quickstart"
          className="w-full max-w-[1200px] mx-auto px-4 sm:px-6 py-14 border-t border-[#414042]/50 scroll-mt-32"
        >
          <ScrollReveal variant="swoop-up" delayMs={80}>
            <div className="bg-[#191919] rounded-[30px] border border-[#414042] p-6 sm:p-8">
              <span className="text-[11px] font-semibold text-[#7084ff] uppercase tracking-wider font-mono">Clients</span>
              <h2 className="text-[24px] font-medium text-white tracking-tight mt-1">Copy, paste, go.</h2>
              <p className="text-[13px] text-[#a7a9ac] mb-6">
                Replace the address and YOUR_TOKEN with the values the console shows for your database.
              </p>
              <SnippetTabs snippets={[python(EXAMPLE), node(EXAMPLE), go(EXAMPLE), redisCli(EXAMPLE)]} />
            </div>
          </ScrollReveal>
        </section>

        <DocsSection />

        <section
          id="specs"
          className="w-full max-w-[1200px] mx-auto px-4 sm:px-6 py-14 border-t border-[#414042]/50 scroll-mt-32"
        >
          <ScrollReveal variant="whoop-in" delayMs={80} enableTilt>
            <LaserBorderCard>
              <div className="p-4 sm:p-8">
                <div className="pb-6 border-b border-[#414042]">
                  <span className="text-[11px] font-semibold text-[#7084ff] uppercase tracking-wider font-mono">Host</span>
                  <h2 className="text-[26px] font-medium text-white tracking-tight mt-1">Where the alpha runs</h2>
                  <p className="text-[13px] text-[#a7a9ac] mt-1">
                    All alpha databases share this one machine. If it is down, so are they.
                  </p>
                </div>
                <dl className="grid grid-cols-2 lg:grid-cols-4 gap-6 mt-6">
                  {HOST.map((item) => (
                    <div key={item.label}>
                      <dt className="text-[11px] text-[#8a8b8f] uppercase font-semibold">{item.label}</dt>
                      <dd className="font-mono text-white text-[14px] font-medium mt-1">{item.value}</dd>
                    </div>
                  ))}
                </dl>
              </div>
            </LaserBorderCard>
          </ScrollReveal>
        </section>
      </main>

      <CloudFooter />
    </div>
  );
}
