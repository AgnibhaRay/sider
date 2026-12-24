"use client";

import React, { useEffect, useRef, useState } from "react";
import { type ConsoleSource, toConsoleError } from "./source";
import { CARD, INPUT, PRIMARY } from "./ui";

interface Entry {
  command: string;
  reply?: string;
  failed?: boolean;
  ms?: number;
}

export function CommandTab({ source, id, name }: { source: ConsoleSource; id: string; name: string }) {
  const [input, setInput] = useState("");
  const [entries, setEntries] = useState<Entry[]>([]);
  const [busy, setBusy] = useState(false);
  const outputRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    outputRef.current?.scrollTo({ top: outputRef.current.scrollHeight });
  }, [entries]);

  const send = async (e: React.FormEvent) => {
    e.preventDefault();
    const command = input.trim();
    if (!command || busy) return;
    setInput("");
    setBusy(true);
    setEntries((prev) => [...prev.slice(-99), { command }]);
    const start = performance.now();
    let result: Omit<Entry, "command">;
    try {
      result = { reply: await source.exec(id, command) };
    } catch (err) {
      result = { reply: toConsoleError(err).message, failed: true };
    }
    result.ms = Math.round(performance.now() - start);
    setEntries((prev) => [...prev.slice(0, -1), { command, ...result }]);
    setBusy(false);
  };

  return (
    <section className={CARD}>
      <h2 className="text-[16px] font-medium text-white">Commands for {name}</h2>
      <p className="text-[12px] text-[#a7a9ac] mb-4">
        The line protocol, for example PUT user:1 Ada, GET user:1 or INFO. Times include the way over the internet.
      </p>
      <div
        ref={outputRef}
        tabIndex={0}
        role="log"
        aria-label="Replies"
        className="h-80 overflow-y-auto font-mono text-[12.5px] p-4 rounded-[16px] bg-[#0e0e0e] border border-[#414042] space-y-3 select-text"
      >
        {entries.map((entry, i) => (
          <div key={i}>
            <div className="flex items-start gap-2">
              <span className="text-[#8c9cff]">&gt;</span>
              <span className="text-white break-all whitespace-pre-wrap">{entry.command}</span>
              {entry.ms !== undefined && !source.simulated && (
                <span className="text-[10px] text-[#8a8b8f] ml-auto shrink-0">{entry.ms} ms</span>
              )}
            </div>
            <pre className={`pl-4 whitespace-pre-wrap break-all ${entry.failed ? "text-[#ff8a8a]" : "text-[#a7a9ac]"}`}>
              {entry.reply ?? "Waiting"}
            </pre>
          </div>
        ))}
      </div>
      <form onSubmit={send} className="mt-3 flex items-center gap-2">
        <input
          aria-label="Command"
          autoComplete="off"
          spellCheck={false}
          value={input}
          onChange={(e) => setInput(e.target.value)}
          placeholder="GET user:1"
          className={INPUT}
        />
        <button type="submit" disabled={busy} className={PRIMARY}>
          Send
        </button>
      </form>
    </section>
  );
}
