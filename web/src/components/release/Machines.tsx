import React from "react";
import styles from "./release.module.css";

/* A group as its record describes it, GET /api/replication. The tables under each name
   are those of the tree further down: every replica has all of them. */

const TABLES = [
  { y: 4, tables: [[22, 34], [64, 26], [98, 42]] },
  { y: 34, tables: [[12, 72], [92, 60]] },
  { y: 64, tables: [[2, 158]] },
];

function Tables({ faded = false }: { faded?: boolean }) {
  return (
    <svg viewBox="0 0 162 92" aria-hidden="true" opacity={faded ? 0.42 : 1}>
      {TABLES.map(({ y, tables }) =>
        tables.map(([x, width]) => (
          <g key={`${y}-${x}`}>
            <path d={`M${x + 3} ${y + 0.6}L${x + width - 3} ${y - 0.8}Q${x + width} ${y} ${x + width} ${y + 4}L${x + width - 1} ${y + 19}Q${x + width - 1} ${y + 23} ${x + width - 5} ${y + 23}L${x + 4} ${y + 24}Q${x} ${y + 23} ${x} ${y + 19}L${x - 0.6} ${y + 4}Q${x} ${y + 0.6} ${x + 3} ${y + 0.6}Z`} fill="var(--ivory)" stroke="var(--slate)" strokeWidth="1.6" strokeLinejoin="round" />
            {Array.from({ length: Math.floor(width / 13) - 1 }, (_, i) => (
              <path key={i} d={`M${x + 13 * (i + 1)} ${y + 7}l${(i % 3) * 0.6 - 0.6} 10`} stroke="var(--slate)" strokeWidth="1" strokeLinecap="round" opacity="0.45" />
            ))}
          </g>
        ))
      )}
    </svg>
  );
}

const REPLICAS = [
  { name: "db2", state: "following", behind: "0 behind", note: "Serves reads. Can take over when you say so." },
  { name: "db3", state: "offline", behind: "8,084 behind", note: "Continues where it was when it comes back." },
];

export function Machines() {
  return (
    <div className={styles.machines}>
      <div className={styles.machine} data-primary>
        <Tables />
        <h4>
          db1 <span>primary</span>
        </h4>
        <p>Takes all writes. Remembers every replica that ever connected.</p>
      </div>
      <ul>
        {REPLICAS.map((r) => (
          <li key={r.name} className={styles.machine} data-state={r.state}>
            <Tables faded={r.state === "offline"} />
            <h4>
              {r.name} <span>{r.state}</span> <span>{r.behind}</span>
            </h4>
            <p>{r.note}</p>
          </li>
        ))}
      </ul>
    </div>
  );
}
