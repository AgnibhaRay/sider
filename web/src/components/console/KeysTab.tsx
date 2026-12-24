"use client";

import React, { useCallback, useState } from "react";
import { keyProblem, putCommand } from "./line-command";
import { type ConsoleSource, ConsoleError, type KeyRecord, toConsoleError } from "./source";
import { CARD, ErrorText, INPUT, LABEL, PRIMARY, SECONDARY } from "./ui";
import { usePoll } from "./use-poll";

async function run(source: ConsoleSource, id: string, command: string) {
  const reply = await source.exec(id, command);
  if (reply.startsWith("ERR")) throw new ConsoleError(reply);
}

export function KeysTab({ source, id }: { source: ConsoleSource; id: string }) {
  const [search, setSearch] = useState("");
  const [query, setQuery] = useState("");
  const [cursors, setCursors] = useState([""]); // one per page up to this one
  const cursor = cursors[cursors.length - 1];
  const { data, error, pending, refresh } = usePoll(
    useCallback(() => source.keys(id, query, cursor), [source, id, query, cursor])
  );

  const [key, setKey] = useState("");
  const [value, setValue] = useState("");
  const [ttl, setTTL] = useState("");
  const [problem, setProblem] = useState("");

  const save = async (e: React.FormEvent) => {
    e.preventDefault();
    const put = putCommand(key, value, ttl);
    if ("problem" in put) return setProblem(put.problem);
    try {
      await run(source, id, put.command);
      setProblem("");
      setKey("");
      setValue("");
      setTTL("");
    } catch (err) {
      setProblem(toConsoleError(err).message);
    }
    refresh();
  };

  const remove = async (record: KeyRecord) => {
    if (!window.confirm(`Delete the key ${record.key}?`)) return;
    try {
      await run(source, id, `DEL ${record.key}`);
      setProblem("");
    } catch (err) {
      setProblem(toConsoleError(err).message);
    }
    refresh();
  };

  return (
    <div className="space-y-6">
      <section className={CARD}>
        <h2 className="text-[16px] font-medium text-white mb-4">Write a key</h2>
        <form onSubmit={save} className="grid grid-cols-1 sm:grid-cols-12 gap-3 items-start">
          <div className="sm:col-span-4">
            <label htmlFor="put-key" className={LABEL}>
              Key
            </label>
            <input id="put-key" value={key} onChange={(e) => setKey(e.target.value)} placeholder="user:101" className={INPUT} />
          </div>
          <div className="sm:col-span-6">
            <label htmlFor="put-value" className={LABEL}>
              Value
            </label>
            <textarea
              id="put-value"
              rows={1}
              value={value}
              onChange={(e) => setValue(e.target.value)}
              placeholder="Text or JSON"
              className={INPUT}
            />
          </div>
          <div className="sm:col-span-2">
            <label htmlFor="put-ttl" className={LABEL}>
              Expires in (s)
            </label>
            <input
              id="put-ttl"
              inputMode="numeric"
              value={ttl}
              onChange={(e) => setTTL(e.target.value.trim())}
              placeholder="Never"
              className={INPUT}
            />
          </div>
          <div className="sm:col-span-12 flex items-center gap-4">
            <button type="submit" className={PRIMARY}>
              Save
            </button>
            {problem && <ErrorText>{problem}</ErrorText>}
          </div>
        </form>
      </section>

      <section className={CARD}>
        <h2 className="text-[16px] font-medium text-white mb-4">Keys</h2>
        <form
          onSubmit={(e) => {
            e.preventDefault();
            setQuery(search);
            setCursors([""]);
            refresh();
          }}
          className="flex items-center gap-2 max-w-md mb-4"
        >
          <input
            aria-label="Search keys"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            maxLength={512}
            placeholder="Keys that contain"
            className={INPUT}
          />
          <button type="submit" className={SECONDARY}>
            Search
          </button>
        </form>
        {error && <ErrorText>{error.message}</ErrorText>}

        <div
          className={`overflow-x-auto transition-opacity ${pending ? "opacity-50" : ""}`}
          tabIndex={0}
          role="region"
          aria-label="Keys"
          aria-busy={pending}
        >
          <table className="w-full min-w-[560px] text-left font-mono text-[12px]">
            <thead>
              <tr className="border-b border-[#414042] text-[#8a8b8f] uppercase">
                <th scope="col" className="pb-2.5 pr-3 font-medium">Key</th>
                <th scope="col" className="pb-2.5 pr-3 font-medium">Value</th>
                <th scope="col" className="pb-2.5 pr-3 font-medium">Stored in</th>
                <th scope="col" className="pb-2.5 pr-3 font-medium">Expires</th>
                <th scope="col" className="pb-2.5"><span className="sr-only">Actions</span></th>
              </tr>
            </thead>
            <tbody className="divide-y divide-[#2c2c2c] select-text">
              {data?.keys.map((k) => {
                const fixed = k.key_encoding ? "Keys that are not text cannot be deleted here." : keyProblem(k.key);
                return (
                  <tr key={`${k.key_encoding ?? ""}:${k.key}`}>
                    <td className="py-2.5 pr-3 font-semibold text-white break-all">
                      {k.key}
                      {k.key_encoding && <span className="text-[#8a8b8f] font-normal"> ({k.key_encoding})</span>}
                    </td>
                    <td className="py-2.5 pr-3 text-[#d1d3d4] max-w-xs truncate" title={k.value.slice(0, 2000)}>
                      {k.value_encoding && <span className="text-[#8a8b8f]">({k.value_encoding}) </span>}
                      {k.value.slice(0, 300)}
                    </td>
                    <td className="py-2.5 pr-3 text-[#a7a9ac]">{k.tier}</td>
                    <td className="py-2.5 pr-3 text-[#a7a9ac] whitespace-nowrap">{k.ttl < 0 ? "never" : `in ${k.ttl} s`}</td>
                    <td className="py-2.5 text-right">
                      <button
                        type="button"
                        onClick={() => remove(k)}
                        disabled={fixed !== null}
                        title={fixed ?? undefined}
                        aria-label={`Delete ${k.key}`}
                        className="text-[#ff8a8a] hover:underline disabled:opacity-40 disabled:no-underline disabled:cursor-not-allowed"
                      >
                        Delete
                      </button>
                    </td>
                  </tr>
                );
              })}
              {data?.keys.length === 0 && (
                <tr>
                  <td colSpan={5} className="py-8 text-center text-[#a7a9ac]">
                    {query ? "No key contains that text." : "This database is empty."}
                  </td>
                </tr>
              )}
              {!data && !error && (
                <tr>
                  <td colSpan={5} className="py-8 text-center text-[#a7a9ac]">
                    Loading
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>

        <div className="flex items-center justify-between gap-4 mt-5 pt-4 border-t border-[#414042]">
          <span className="text-[12px] text-[#a7a9ac] font-mono">Page {cursors.length}</span>
          <div className="flex items-center gap-2">
            <button type="button" onClick={refresh} className={SECONDARY}>
              Reload
            </button>
            <button
              type="button"
              onClick={() => setCursors((c) => c.slice(0, -1))}
              disabled={cursors.length === 1}
              className={SECONDARY}
            >
              Previous
            </button>
            <button
              type="button"
              onClick={() => data?.next_cursor && setCursors((c) => [...c, data.next_cursor!])}
              disabled={pending || !data?.next_cursor}
              className={SECONDARY}
            >
              Next
            </button>
          </div>
        </div>
      </section>
    </div>
  );
}
