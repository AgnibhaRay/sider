"use client";

import React, { useState } from "react";
import dynamic from "next/dynamic";
import { ARCHITECTURE_NODES, FLOWS, type FlowType } from "@/data/architecture-nodes";
import { WhenNear } from "./WhenNear";

const ArchitectureScene = dynamic(() => import("./ArchitectureScene").then((m) => m.ArchitectureScene), { ssr: false });

const DARK_BUTTON =
  "bg-[#14141e] text-[#9ca3af] border-[#27273a] hover:text-white hover:border-[#4b5563]";
const ACTIVE_BUTTON = "bg-white text-black font-semibold border-white";

export function ArchitectureVisualizer() {
  const [flow, setFlow] = useState<FlowType>("write");
  const [selectedId, setSelectedId] = useState("memtable");
  const [orbiting, setOrbiting] = useState(true);

  const node = ARCHITECTURE_NODES.find((n) => n.id === selectedId)!;
  const active = FLOWS[flow];

  return (
    <div className="w-full flex flex-col items-center select-none">
      <div className="w-full max-w-7xl bg-[#09090b] rounded-[16px] border border-[#27273a] p-4 sm:p-7 overflow-hidden text-white">
        {/* Flow switcher and orbit toggle */}
        <div className="flex flex-col lg:flex-row items-start lg:items-center justify-between gap-4 pb-5 border-b border-[#1f1f2e]">
          <div className="flex flex-wrap items-center gap-2">
            {(Object.keys(FLOWS) as FlowType[]).map((id) => (
              <button
                key={id}
                type="button"
                aria-pressed={flow === id}
                onClick={() => setFlow(id)}
                className={`px-3 py-1.5 rounded-[6px] text-[11px] font-mono tracking-wider uppercase transition-all border ${
                  flow === id ? ACTIVE_BUTTON : DARK_BUTTON
                }`}
              >
                {FLOWS[id].tab}
              </button>
            ))}
          </div>
          <button
            type="button"
            onClick={() => setOrbiting((prev) => !prev)}
            className={`motion-reduce:hidden px-3 py-1.5 rounded-[6px] text-[11px] font-mono border transition-colors ${DARK_BUTTON}`}
          >
            {orbiting ? "Pause orbit" : "Resume orbit"}
          </button>
        </div>

        {/* Active flow */}
        <div className="my-4 px-4 py-3 bg-[#111118] border border-[#1f1f2e] rounded-[8px] flex flex-col md:flex-row md:items-center justify-between gap-2 font-mono text-[12px]">
          <p className="text-[#9ca3af]">
            <span className="font-bold tracking-wider mr-2" style={{ color: active.color }}>
              {active.title}
            </span>
            {active.subtitle}
          </p>
          <div className="text-[11px] text-white/90 bg-[#181824] px-2.5 py-1 rounded-[4px] border border-[#27273a] self-start md:self-auto">
            {active.path}
          </div>
        </div>

        <div className="grid grid-cols-1 lg:grid-cols-12 gap-6 items-stretch">
          {/* 3D viewport */}
          <div className="lg:col-span-8 relative w-full h-[420px] sm:h-[580px] lg:h-auto lg:min-h-[580px] bg-[#0c0c12] rounded-[12px] border border-[#1f1f2e] overflow-hidden">
            <WhenNear className="absolute inset-0">
              <ArchitectureScene
                flow={flow}
                orbiting={orbiting}
                selectedId={selectedId}
                onSelect={setSelectedId}
                onDrag={() => setOrbiting(false)}
              />
            </WhenNear>
            <span className="absolute top-4 left-4 z-10 pointer-events-none px-2 py-0.5 rounded-[4px] bg-[#14141e]/90 border border-[#27273a] font-mono text-[10px] text-[#9ca3af] uppercase">
              Diagram &bull; drag to orbit &bull; click a part
            </span>
          </div>

          {/* Inspector */}
          <div className="lg:col-span-4 bg-[#0e0e16] border border-[#1f1f2e] rounded-[12px] p-5 sm:p-6 flex flex-col justify-between min-h-[480px] sm:min-h-[580px] select-text">
            <div aria-live="polite">
              <div className="flex items-center justify-between mb-3 font-mono text-[10px] uppercase tracking-wider">
                <span className="text-[#9ca3af]">{node.tier}</span>
                <span
                  className="px-2 py-0.5 rounded-[4px] font-semibold"
                  style={{
                    backgroundColor: `${node.accentColor}20`,
                    color: node.accentColor,
                    border: `1px solid ${node.accentColor}50`,
                  }}
                >
                  {node.badge}
                </span>
              </div>

              <h3 className="font-davinci text-[28px] sm:text-[32px] font-normal text-white leading-tight mb-1">
                {node.name}
              </h3>
              <div className="font-mono text-[11px] mb-4" style={{ color: node.accentColor }}>
                {node.headline}
              </div>
              <p className="text-[13px] sm:text-[14px] leading-relaxed text-[#9ca3af] mb-5">{node.summary}</p>

              <ul className="space-y-2.5 mb-6">
                {node.details.map((point) => (
                  <li key={point} className="flex items-start gap-2.5 text-[12px] text-white/90">
                    <span
                      className="mt-1.5 w-1.5 h-1.5 rounded-full shrink-0"
                      style={{ backgroundColor: node.accentColor }}
                    />
                    {point}
                  </li>
                ))}
              </ul>

              <dl className="grid grid-cols-3 gap-2 p-3 bg-[#14141e] border border-[#27273a] rounded-[8px] mb-5">
                {node.properties.map((p) => (
                  <div key={p.label}>
                    <dt className="text-[9px] font-mono uppercase tracking-tight text-[#9ca3af]">{p.label}</dt>
                    <dd className="text-[11px] font-mono font-semibold text-white mt-0.5">{p.val}</dd>
                  </div>
                ))}
              </dl>
            </div>

            <div className="pt-3 border-t border-[#1f1f2e]">
              <h4 className="mb-2 text-[10px] font-mono uppercase tracking-wider text-[#9ca3af]">{node.layoutTitle}</h4>
              <pre className="bg-[#050508] text-[#e2e8f0] p-3 rounded-[6px] text-[11px] font-mono overflow-x-auto leading-relaxed border border-[#1f1f2e]">
                <code>{node.layout}</code>
              </pre>
            </div>
          </div>
        </div>

        {/* Part list: the keyboard and small-screen way to pick a part */}
        <div className="mt-5 pt-4 border-t border-[#1f1f2e] flex flex-wrap items-center justify-between gap-2">
          <span className="font-mono text-[11px] text-[#9ca3af] uppercase">Select a part</span>
          <div className="flex flex-wrap items-center gap-1.5">
            {ARCHITECTURE_NODES.map((n) => (
              <button
                key={n.id}
                type="button"
                aria-pressed={selectedId === n.id}
                onClick={() => setSelectedId(n.id)}
                className={`px-3 py-1 rounded-[5px] text-[11px] font-mono transition-all border ${
                  selectedId === n.id ? ACTIVE_BUTTON : DARK_BUTTON
                }`}
              >
                <span className="opacity-60 mr-1">{n.tag}</span>
                {n.short}
              </button>
            ))}
          </div>
        </div>
      </div>
    </div>
  );
}
