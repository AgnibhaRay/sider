import React from "react";

const COMMANDS = [
  { name: "SET", args: "key value EX 3600", note: "with expiry" },
  { name: "SET", args: "key value NX", note: "only if absent" },
  { name: "GET", args: "key", note: "one key" },
  { name: "MGET", args: "key key", note: "many keys" },
  { name: "INCR", args: "key", note: "atomic" },
  { name: "SCAN", args: "0 MATCH user:*", note: "iterate" },
  { name: "TTL", args: "key", note: "time left" },
  { name: "PUBLISH", args: "channel message", note: "pub/sub" },
];

/* A slow ribbon of commands the server supports. */
export function KineticStreamRibbon() {
  return (
    <div className="w-full overflow-hidden border-y border-[#414042]/50 bg-[#141414]/90 py-2.5 backdrop-blur-md relative select-none">
      {/* Edge gradient masks */}
      <div className="absolute left-0 top-0 bottom-0 w-24 bg-gradient-to-r from-[#0e0e0e] to-transparent z-10 pointer-events-none" />
      <div className="absolute right-0 top-0 bottom-0 w-24 bg-gradient-to-l from-[#0e0e0e] to-transparent z-10 pointer-events-none" />

      {/* The loop moves by half the track, so an even number of copies hides the seam */}
      <div className="flex w-max animate-[marquee_25s_linear_infinite] hover:[animation-play-state:paused]">
        {[0, 1, 2, 3].map((copy) => (
          <ul key={copy} aria-hidden={copy > 0} aria-label="Some supported commands" className="flex items-center gap-6 pr-6">
            {COMMANDS.map((c) => (
              <li
                key={c.name + c.args}
                className="flex items-center gap-2.5 px-3 py-1 rounded-[30px] bg-[#0e0e0e] border border-white/10 text-[11px] font-mono whitespace-nowrap"
              >
                <span className="w-1.5 h-1.5 rounded-full bg-[#405bff]" />
                <span className="font-semibold text-white">{c.name}</span>
                <span className="text-[#a7a9ac]">{c.args}</span>
                <span className="text-[10px] text-[#8a8b8f] px-1.5 rounded bg-white/5 border border-white/5 uppercase">
                  {c.note}
                </span>
              </li>
            ))}
          </ul>
        ))}
      </div>
    </div>
  );
}
