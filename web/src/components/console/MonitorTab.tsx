"use client";

import React, { useEffect, useState } from "react";
import type { ConsoleSource, OperationEvent, StreamState } from "./source";
import { CARD, SECONDARY } from "./ui";

const KEEP = 200;
const STATES: Record<StreamState, string> = {
  connecting: "Connecting",
  open: "Connected. Commands appear as they run.",
  closed: "The server ended the stream.",
};

export function MonitorTab({ source, id }: { source: ConsoleSource; id: string }) {
  const [events, setEvents] = useState<(OperationEvent & { n: number })[]>([]);
  const [state, setState] = useState<StreamState>("connecting");
  const [paused, setPaused] = useState(false);
  const watching = !paused && state !== "closed";

  // Open only while the tab is shown: a server without viewers does no work for this
  useEffect(() => {
    if (!watching) return;
    return source.watch(
      id,
      (event) => setEvents((prev) => [{ ...event, n: (prev[0]?.n ?? 0) + 1 }, ...prev.slice(0, KEEP - 1)]),
      setState
    );
  }, [source, id, watching]);

  const resume = () => {
    setState("connecting");
    setPaused(false);
  };

  return (
    <section className={CARD}>
      <div className="flex flex-wrap items-center justify-between gap-3 pb-4 border-b border-[#414042] mb-4">
        <div>
          <h2 className="text-[16px] font-medium text-white">Live commands</h2>
          <p role="status" className="text-[12px] text-[#a7a9ac]">
            {paused ? "Paused. Commands that run now are not recorded." : STATES[state]}
          </p>
        </div>
        <div className="flex items-center gap-2">
          <button type="button" onClick={watching ? () => setPaused(true) : resume} className={SECONDARY}>
            {watching ? "Pause" : paused ? "Resume" : "Reconnect"}
          </button>
          <button type="button" onClick={() => setEvents([])} className={SECONDARY}>
            Clear
          </button>
        </div>
      </div>

      <div
        tabIndex={0}
        role="region"
        aria-label="Commands"
        className="h-96 overflow-auto font-mono text-[12px] p-3 rounded-[16px] bg-[#0e0e0e] border border-[#414042] select-text"
      >
        {events.length === 0 && <p className="text-[#a7a9ac]">No commands yet.</p>}
        <ul>
          {events.map((ev) => (
            <li
              key={ev.n}
              className="flex items-center justify-between gap-4 py-1.5 border-b border-[#2c2c2c] text-[#d1d3d4] whitespace-nowrap"
            >
              <span className="flex items-center gap-2 min-w-0">
                <span className="text-[#8a8b8f]">{new Date(ev.timestamp).toLocaleTimeString()}</span>
                <span className="px-2 py-0.5 rounded-[30px] text-[10px] font-bold bg-[#405bff]/20 text-[#8c9cff]">
                  {ev.command}
                </span>
                <span className="text-white truncate">{ev.key}</span>
              </span>
              <span className="flex items-center gap-3 shrink-0">
                {ev.status.startsWith("ERR") && <span className="text-[#ff8a8a]">{ev.status}</span>}
                <span>{ev.latency_us} µs</span>
                <span className="hidden sm:inline text-[10px] text-[#8a8b8f]">{ev.client_addr}</span>
              </span>
            </li>
          ))}
        </ul>
      </div>
    </section>
  );
}
