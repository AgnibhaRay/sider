"use client";

import React, { useCallback } from "react";
import type { ConsoleSource, Stats } from "./source";
import { CARD, ErrorText } from "./ui";
import { usePoll } from "./use-poll";

const NONE = "\u2013";
const count = (n?: number) => (n === undefined ? NONE : Math.round(n).toLocaleString("en-US"));

function size(bytes?: number): string {
  if (bytes === undefined) return NONE;
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  const unit = bytes < 1 ? 0 : Math.min(units.length - 1, Math.floor(Math.log2(bytes) / 10));
  return `${(bytes / 1024 ** unit).toFixed(unit === 0 ? 0 : 1)} ${units[unit]}`;
}

function duration(seconds?: number): string {
  if (seconds === undefined) return NONE;
  const [d, h, m] = [Math.floor(seconds / 86400), Math.floor(seconds / 3600) % 24, Math.floor(seconds / 60) % 60];
  return d > 0 ? `${d} d ${h} h` : h > 0 ? `${h} h ${m} min` : m > 0 ? `${m} min` : `${Math.floor(seconds)} s`;
}

const TILES: { label: string; value: (s: Stats) => string; note: (s: Stats) => string }[] = [
  { label: "Memtable", value: (s) => count(s.memtable_entries), note: (s) => `entries, ${size(s.memtable_bytes)}` },
  { label: "Tables", value: (s) => count(s.sstables_count), note: (s) => `files, ${size(s.sstables_bytes)}` },
  { label: "Write-ahead log", value: (s) => size(s.wal_bytes), note: (s) => `${count(s.wal_syncs)} syncs since start` },
  { label: "Commands", value: (s) => count(s.ops_per_sec), note: (s) => `per second, ${count(s.total_ops)} since start` },
  { label: "Clients", value: (s) => count(s.connected_clients), note: () => "connected now" },
  { label: "Flushes", value: (s) => count(s.flushes), note: (s) => `${count(s.flush_failures)} failed` },
  { label: "Compactions", value: (s) => count(s.compactions), note: () => "since start" },
  { label: "Uptime", value: (s) => duration(s.uptime_seconds), note: (s) => `engine ${s.version ?? NONE}` },
];

export function MetricsTab({ source, id }: { source: ConsoleSource; id: string }) {
  const { data, error } = usePoll<Stats>(
    useCallback(() => source.stats(id), [source, id]),
    3000
  );
  const stats = data ?? {};

  return (
    <div className="space-y-4">
      {error && (
        <ErrorText>
          {data ? "These numbers are out of date: " : "No numbers: "}
          {error.message}
        </ErrorText>
      )}
      {stats.read_only && (
        <ErrorText>This database refuses writes after a disk error. It has to be restarted.</ErrorText>
      )}
      <dl className={`grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-4 ${error ? "opacity-60" : ""}`}>
        {TILES.map((tile) => (
          <div key={tile.label} className={CARD}>
            <dt className="text-[11px] font-semibold text-[#a7a9ac] uppercase font-mono">{tile.label}</dt>
            <dd>
              <span className="block text-[26px] font-semibold font-mono text-white mt-1">{tile.value(stats)}</span>
              <span className="text-[11px] text-[#a7a9ac] font-mono">{tile.note(stats)}</span>
            </dd>
          </div>
        ))}
      </dl>
    </div>
  );
}
