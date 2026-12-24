/* Published benchmark results. Only put numbers here that came out of the
   command in `reproduce`, on the machine named here. */

export interface BenchmarkResult {
  id: string;
  label: string;
  unit: string;
  direction: "higher" | "lower";
  sider: number;
  redis: number | null;
  /* What was run: clients, value size, sync mode. */
  config: string;
}

export interface BenchmarkRun {
  measuredAt: string; // YYYY-MM-DD
  machine: string;
  os: string;
  siderVersion: string;
  commit: string;
  method: string;
  reproduce: string; // shell commands, one per line
  results: BenchmarkResult[];
}

export const benchmarks: BenchmarkRun = {
  measuredAt: "",
  machine: "",
  os: "",
  siderVersion: "",
  commit: "",
  method: "",
  reproduce: "",
  results: [],
};
