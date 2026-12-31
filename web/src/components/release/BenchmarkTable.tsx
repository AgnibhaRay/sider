import React from "react";
import { benchmarks } from "@/data/benchmarks";
import { oneConnection } from "@/data/one-connection";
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

interface Bar {
  name: string;
  value: number;
  own?: boolean;
}

function Bars({ bars }: { bars: Bar[] }) {
  const most = Math.max(...bars.map((b) => b.value));
  return (
    <dl className={styles.bars}>
      {bars.map((b) => (
        <div key={b.name} data-own={b.own}>
          <dt>{b.name}</dt>
          <dd>
            <span className={b.own ? styles.barOwn : styles.barOther} style={{ width: `${(b.value / most) * 100}%` }} aria-hidden="true" />
            <span>{format(b.value)}</span>
          </dd>
        </div>
      ))}
    </dl>
  );
}

/* The workload with a sync before every reply, where the two differ most. */
export function MixedChart() {
  const { sider, redis } = find("mixed", "always");
  return <Bars bars={[{ name: "Sider 2.2", value: sider, own: true }, { name: "Redis 8.12", value: redis }]} />;
}

export const mixedRatio = () => {
  const { sider, redis } = find("mixed", "always");
  return (sider / redis).toFixed(1);
};

const pipelined = oneConnection.results[0];

export function OneConnectionChart() {
  return (
    <Bars
      bars={[
        { name: "Sider 2.3", value: pipelined.sider, own: true },
        { name: "Redis 8", value: pipelined.redis },
        { name: "Sider 2.2", value: pipelined.before },
      ]}
    />
  );
}

export function OneConnectionTable() {
  return (
    <div className={styles.tableScroll} tabIndex={0} role="region" aria-label="Results with one connection">
      <table className={`${styles.table} ${styles.narrow}`}>
        <thead>
          <tr>
            <td />
            <th scope="col">Sider 2.2</th>
            <th scope="col" className={styles.own}>
              Sider 2.3
            </th>
            <th scope="col">Redis 8</th>
          </tr>
        </thead>
        <tbody>
          {oneConnection.results.map((r) => {
            const best = Math.max(r.before, r.sider, r.redis);
            const cell = (value: number) => (value === best ? <strong>{format(value)}</strong> : format(value));
            return (
              <tr key={r.id}>
                <th scope="row">
                  {r.label}
                  <span>{r.detail}</span>
                </th>
                <td>{cell(r.before)}</td>
                <td className={styles.own}>{cell(r.sider)}</td>
                <td>{cell(r.redis)}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
