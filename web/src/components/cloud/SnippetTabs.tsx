"use client";

import React, { useState } from "react";
import type { Snippet } from "@/data/snippets";
import { CodeBlock } from "../CodeBlock";

export function SnippetTabs({ snippets }: { snippets: Snippet[] }) {
  const [selected, setSelected] = useState(snippets[0].id);
  const snippet = snippets.find((s) => s.id === selected) ?? snippets[0];

  return (
    <div>
      <div className="inline-flex max-w-full overflow-x-auto no-scrollbar items-center gap-1.5 bg-[#0e0e0e] p-1 rounded-[30px] border border-[#414042] mb-4">
        {snippets.map((s) => (
          <button
            key={s.id}
            type="button"
            aria-pressed={s === snippet}
            onClick={() => setSelected(s.id)}
            className={`px-3 py-1 rounded-[30px] text-[12px] font-mono whitespace-nowrap transition-colors ${
              s === snippet ? "bg-[#405bff] text-white font-medium" : "text-[#d1d3d4] hover:text-white"
            }`}
          >
            {s.label}
          </button>
        ))}
      </div>
      <CodeBlock code={snippet.code} className="rounded-[16px] bg-[#0e0e0e] border border-[#414042]" />
    </div>
  );
}
