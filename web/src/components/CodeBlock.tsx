"use client";

import React from "react";
import { CopyButton } from "./CopyButton";

interface CodeBlockProps {
  code: string;
  /* What the button copies, if not the code as shown. */
  copy?: string;
  className?: string;
}

// Strings come first, so that the // in a URL is not taken for a comment
const TOKENS = /("(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*')|((?:^|(?<=\s))(?:#|\/\/).*$)|(^\$ )/gm;

function highlight(code: string): React.ReactNode[] {
  const out: React.ReactNode[] = [];
  let end = 0;
  for (const match of code.matchAll(TOKENS)) {
    out.push(code.slice(end, match.index));
    const color = match[1] ? "text-[#a6e22e]" : match[2] ? "text-[#8b8a80]" : "text-[#7084ff]";
    out.push(
      <span key={match.index} className={color}>
        {match[0]}
      </span>
    );
    end = match.index + match[0].length;
  }
  out.push(code.slice(end));
  return out;
}

/* What a reader wants to paste: shell examples lose their prompts and comments. */
export function runnable(code: string): string {
  if (!/^\$ /m.test(code)) return code;
  let command = false; // inside a command, whose lines may continue after a backslash
  return code
    .split("\n")
    .filter((line, i, lines) => (command = line.startsWith("$ ") || (command && lines[i - 1].endsWith("\\"))))
    .map((line) => line.replace(/^\$ /, ""))
    .join("\n");
}

export function CodeBlock({ code, copy = code, className = "" }: CodeBlockProps) {
  return (
    <div className={`relative ${className}`}>
      <CopyButton
        text={runnable(copy)}
        className="absolute top-3 right-3 z-10 text-[11px] font-mono px-2.5 py-1 rounded-full border border-white/15 text-[#a7a9ac] hover:text-white hover:border-white/40 transition-colors bg-[#0a0a0a]"
      />
      <pre
        tabIndex={0}
        className="p-5 sm:p-6 pt-12 font-mono text-[12px] sm:text-[13px] leading-relaxed overflow-x-auto select-text text-[#f8f8f2] [tab-size:4]"
      >
        <code>{highlight(code)}</code>
      </pre>
    </div>
  );
}
