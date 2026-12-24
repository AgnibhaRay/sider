"use client";

import React, { useState } from "react";
import { CommandTab } from "./CommandTab";
import { DeleteDialog } from "./dialogs";
import { KeysTab } from "./KeysTab";
import { MetricsTab } from "./MetricsTab";
import { MonitorTab } from "./MonitorTab";
import { OverviewTab } from "./OverviewTab";
import type { ConsoleSource, Database } from "./source";
import { CARD, SECONDARY } from "./ui";

const TABS = [
  { id: "overview", label: "Overview" },
  { id: "metrics", label: "Metrics" },
  { id: "keys", label: "Keys" },
  { id: "monitor", label: "Live commands" },
  { id: "commands", label: "Command line" },
] as const;

interface DatabaseViewProps {
  source: ConsoleSource;
  db: Database;
  onDeleted: () => void;
}

export function DatabaseView({ source, db, onDeleted }: DatabaseViewProps) {
  const [tab, setTab] = useState<(typeof TABS)[number]["id"]>("overview");
  const [deleting, setDeleting] = useState(false);
  const running = db.status === "running";

  return (
    <div className="flex flex-col gap-6 min-w-0">
      <div className={CARD}>
        <div className="flex flex-col md:flex-row md:items-center justify-between gap-4 pb-6 border-b border-[#414042]">
          <div className="flex flex-wrap items-center gap-3 min-w-0">
            <h1 className="text-[28px] sm:text-[36px] font-medium text-white tracking-tight break-all">{db.name}</h1>
            <span
              className={`px-3 py-0.5 rounded-[30px] text-[11px] font-medium font-mono border ${
                running
                  ? "bg-[#405bff]/20 text-[#8c9cff] border-[#405bff]/40"
                  : "bg-[#eab308]/15 text-[#f5cf4a] border-[#eab308]/40"
              }`}
            >
              {db.status}
            </span>
          </div>
          <button type="button" onClick={() => setDeleting(true)} className={`${SECONDARY} self-start md:self-auto`}>
            Delete database
          </button>
        </div>
        <div className="flex flex-wrap items-center gap-2 pt-4">
          {TABS.map((t) => (
            <button
              key={t.id}
              type="button"
              aria-pressed={tab === t.id}
              onClick={() => setTab(t.id)}
              className={`px-4 py-2 rounded-[30px] text-[13px] font-medium transition-colors border ${
                tab === t.id
                  ? "bg-[#405bff] text-white border-[#405bff]"
                  : "bg-[#0e0e0e] text-[#d1d3d4] border-[#414042] hover:text-white hover:bg-[#2c2c2c]"
              }`}
            >
              {t.label}
            </button>
          ))}
        </div>
      </div>

      {tab === "overview" && <OverviewTab db={db} />}
      {tab === "metrics" && <MetricsTab source={source} id={db.id} />}
      {tab === "keys" && <KeysTab source={source} id={db.id} />}
      {tab === "monitor" && <MonitorTab source={source} id={db.id} />}
      {tab === "commands" && <CommandTab source={source} id={db.id} name={db.name} />}

      {deleting && (
        <DeleteDialog
          source={source}
          db={db}
          onClose={() => setDeleting(false)}
          onDeleted={() => {
            setDeleting(false);
            onDeleted();
          }}
        />
      )}
    </div>
  );
}
