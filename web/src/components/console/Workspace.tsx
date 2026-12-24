"use client";

import React, { useState } from "react";
import Link from "next/link";
import { DatabaseView } from "./DatabaseView";
import { CreateDialog } from "./dialogs";
import { Notice } from "./Notice";
import type { ConsoleError, ConsoleSource } from "./source";
import { CARD, ErrorText, PRIMARY } from "./ui";
import { usePoll } from "./use-poll";

function explain(error: ConsoleError): { title: string; text: string } {
  switch (error.code) {
    case "auth_not_configured":
    case "not_configured":
      return {
        title: "Not connected",
        text: "This deployment has no Sider Cloud server set up, so there are no databases to show.",
      };
    case "unreachable":
    case "timeout":
    case "bad_supervisor":
      return {
        title: "Not connected",
        text: "The Sider Cloud server does not answer. Your databases may still be running. This page keeps trying.",
      };
    case "signed_out":
      return { title: "Your session has ended", text: "Sign in again to see your databases." };
    default:
      return { title: "Not connected", text: error.message };
  }
}

interface WorkspaceProps {
  source: ConsoleSource;
  onDemo: () => void;
}

export function Workspace({ source, onDemo }: WorkspaceProps) {
  const { data: databases, error, refresh } = usePoll(source.list, 10_000);
  const [selectedId, setSelectedId] = useState("");
  const [creating, setCreating] = useState(false);

  if (!databases) {
    if (!error) return <Notice title="Loading your databases" />;
    const { title, text } = explain(error);
    return (
      <Notice title={title} text={text} onDemo={onDemo}>
        {error.code === "signed_out" ? (
          <Link href="/sign-in" className={PRIMARY}>
            Sign in
          </Link>
        ) : (
          <button type="button" onClick={refresh} className={PRIMARY}>
            Try again
          </button>
        )}
      </Notice>
    );
  }

  const selected = databases.find((db) => db.id === selectedId) ?? databases[0];

  return (
    <div className="flex-1 w-full max-w-[1360px] mx-auto p-4 sm:p-6 lg:p-8">
      {error && (
        <div className="mb-4">
          <ErrorText>
            {explain(error).title}. {explain(error).text} The list below may be out of date.
          </ErrorText>
        </div>
      )}
      <div className="flex flex-col lg:flex-row gap-6">
        <aside className="w-full lg:w-72 shrink-0">
          <div className={CARD}>
            <div className="flex items-center justify-between mb-3">
              <h2 className="text-[11px] font-semibold text-[#a7a9ac] uppercase tracking-wider font-mono">
                Databases ({databases.length})
              </h2>
              <button type="button" onClick={() => setCreating(true)} className="text-[12px] text-[#8c9cff] hover:underline">
                New
              </button>
            </div>
            <ul className="space-y-2">
              {databases.map((db) => (
                <li key={db.id}>
                  <button
                    type="button"
                    aria-current={db === selected}
                    onClick={() => setSelectedId(db.id)}
                    className={`w-full text-left p-3.5 rounded-[20px] border transition-colors ${
                      db === selected
                        ? "bg-[#0e0e0e] border-[#405bff] ring-1 ring-[#405bff]"
                        : "bg-[#191919] border-[#414042] hover:border-[#8a8b8f]"
                    }`}
                  >
                    <span className="block text-[14px] font-medium text-white break-all">{db.name}</span>
                    <span className="mt-1 flex items-center justify-between text-[11px] font-mono text-[#a7a9ac]">
                      <span>Port {db.tcp_port}</span>
                      <span className={db.status === "running" ? "text-[#3ecf8e]" : "text-[#f5cf4a]"}>{db.status}</span>
                    </span>
                  </button>
                </li>
              ))}
            </ul>
            {databases.length === 0 && <p className="text-[13px] text-[#a7a9ac]">None yet.</p>}
          </div>
        </aside>

        <main className="flex-1 min-w-0">
          {selected ? (
            <DatabaseView key={selected.id} source={source} db={selected} onDeleted={refresh} />
          ) : (
            <div className={`${CARD} text-center py-16`}>
              <h1 className="text-[28px] font-medium text-white tracking-tight">Create your first database</h1>
              <p className="text-[14px] text-[#a7a9ac] mt-2 mb-6">It gets its own process, port and token.</p>
              <button type="button" onClick={() => setCreating(true)} className={PRIMARY}>
                New database
              </button>
            </div>
          )}
        </main>
      </div>

      {creating && (
        <CreateDialog
          source={source}
          onClose={() => setCreating(false)}
          onCreated={(db) => {
            setCreating(false);
            setSelectedId(db.id);
            refresh();
          }}
        />
      )}
    </div>
  );
}
