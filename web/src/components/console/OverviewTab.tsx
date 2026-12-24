"use client";

import React, { useState } from "react";
import { go, lineProtocol, node, python, redisCli } from "@/data/snippets";
import { CodeBlock } from "../CodeBlock";
import { CopyButton } from "../CopyButton";
import { type Database, endpointOf } from "./source";
import { CARD, SECONDARY } from "./ui";

const EXAMPLES = [python, node, go, redisCli, lineProtocol];
const MASK = "\u2022".repeat(8);

export function OverviewTab({ db }: { db: Database }) {
  const [shown, setShown] = useState(false);
  const [example, setExample] = useState(0);
  const endpoint = endpointOf(db);
  const mask = (text: string) => (shown ? text : text.replaceAll(db.token, MASK));
  const code = EXAMPLES[example](endpoint).code;

  return (
    <div className="space-y-6">
      <section className={CARD}>
        <h2 className="text-[16px] font-medium text-white mb-3">Connection</h2>
        <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-3 bg-[#0e0e0e] p-3.5 rounded-[12px] border border-[#414042]">
          <code className="text-white font-mono text-[13px] break-all select-text">{mask(db.connection_uri)}</code>
          <div className="flex gap-2 shrink-0">
            <button type="button" aria-pressed={shown} onClick={() => setShown((s) => !s)} className={SECONDARY}>
              {shown ? "Hide token" : "Show token"}
            </button>
            <CopyButton text={db.connection_uri} className={SECONDARY} />
          </div>
        </div>
        <dl className="grid grid-cols-2 sm:grid-cols-4 gap-4 mt-5 pt-5 border-t border-[#414042] text-[13px] font-mono text-white">
          {[
            ["Host", endpoint.host],
            ["Port", db.tcp_port],
            ["Region", db.region],
            ["Created", new Date(db.created_at).toLocaleDateString()],
          ].map(([label, value]) => (
            <div key={label} className="min-w-0">
              <dt className="text-[11px] text-[#8a8b8f] uppercase font-semibold font-sans">{label}</dt>
              <dd className="mt-0.5 break-words">{value}</dd>
            </div>
          ))}
        </dl>
        <p className="text-[12px] text-[#a7a9ac] mt-4">
          Whoever has the token can read and change everything in this database. The connection is not encrypted.
        </p>
      </section>

      <section className={CARD}>
        <h2 className="text-[16px] font-medium text-white">Connect</h2>
        <p className="text-[13px] text-[#a7a9ac] mb-4">
          {shown ? "The examples contain your token." : "The token is hidden here, but Copy includes it."}
        </p>
        <div className="inline-flex max-w-full overflow-x-auto no-scrollbar items-center gap-1.5 p-1 bg-[#0e0e0e] rounded-[30px] border border-[#414042] mb-4">
          {EXAMPLES.map((make, i) => (
            <button
              key={make.name}
              type="button"
              aria-pressed={i === example}
              onClick={() => setExample(i)}
              className={`px-3 py-1 rounded-[30px] text-[12px] font-mono whitespace-nowrap transition-colors ${
                i === example ? "bg-[#405bff] text-white font-medium" : "text-[#d1d3d4] hover:text-white"
              }`}
            >
              {make(endpoint).label}
            </button>
          ))}
        </div>
        <CodeBlock code={mask(code)} copy={code} className="rounded-[16px] bg-[#0e0e0e] border border-[#414042]" />
      </section>
    </div>
  );
}
