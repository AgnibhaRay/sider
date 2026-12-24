import React from "react";
import { benchmarks } from "@/data/benchmarks";
import styles from "./release.module.css";

const ROWS = [
  { id: "mixed", label: "Mixed traffic", detail: "80% reads, 20% writes" },
  { id: "set", label: "Writes", detail: "SET" },
  { id: "get-hit", label: "Reads", detail: "GET, key exists" },
  { id: "get-miss", label: "Reads of missing keys", detail: "GET, no such key" },
];
const MODES = [
  { id: "always", label: "Synced before every reply" },
  { id: "everysec", label: "Synced every second" },
];

const find = (row: string, mode: string) => {
  const result = benchmarks.results.find((r) => r.id === `${row}-${mode}`);
  if (!result || result.redis === null) throw new Error(`no benchmark result ${row}-${mode}`);
  return { sider: result.sider, redis: result.redis };
};
const format = (value: number) => value.toLocaleString("en-US");

export function BenchmarkTable() {
  return (
    <div className={styles.tableScroll} tabIndex={0} role="region" aria-label="Benchmark results">
      <table className={styles.table}>
        <thead>
          <tr>
            <td />
            {MODES.map((m) => (
              <th key={m.id} scope="colgroup" colSpan={2}>
                {m.label}
              </th>
            ))}
          </tr>
          <tr>
            <td />
            {MODES.map((m) => (
              <React.Fragment key={m.id}>
                <th scope="col" className={styles.own}>
                  Sider 2.2
                </th>
                <th scope="col">Redis 8.12</th>
              </React.Fragment>
            ))}
          </tr>
        </thead>
        <tbody>
          {ROWS.map((row) => (
            <tr key={row.id}>
              <th scope="row">
                {row.label}
                <span>{row.detail}</span>
              </th>
              {MODES.map((m) => {
                const { sider, redis } = find(row.id, m.id);
                return (
                  <React.Fragment key={m.id}>
                    <td className={styles.own}>{sider > redis ? <strong>{format(sider)}</strong> : format(sider)}</td>
                    <td>{redis > sider ? <strong>{format(redis)}</strong> : format(redis)}</td>
                  </React.Fragment>
                );
              })}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

/* The workload with a sync before every reply, where the two differ most. */
export function MixedChart() {
  const { sider, redis } = find("mixed", "always");
  const bars = [
    { name: "Sider 2.2", value: sider, className: styles.barOwn },
    { name: "Redis 8.12", value: redis, className: styles.barOther },
  ];
  return (
    <dl className={styles.bars}>
      {bars.map((b) => (
        <div key={b.name}>
          <dt>{b.name}</dt>
          <dd>
            <span className={b.className} style={{ width: `${(b.value / sider) * 100}%` }} aria-hidden="true" />
            <span>{format(b.value)}</span>
          </dd>
        </div>
      ))}
    </dl>
  );
}

export const mixedRatio = () => {
  const { sider, redis } = find("mixed", "always");
  return (sider / redis).toFixed(1);
};
