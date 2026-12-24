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
  measuredAt: "2026-12-24",
  machine: "Apple M2, 8 GB",
  os: "macOS 27.2.1",
  siderVersion: "2.2.0",
  commit: "b8f4e8b",
  method:
    "Median of three runs of 10 seconds per workload against Redis 8.12.1. 50 connections, no pipelining, 128-byte values, 100,000 keys. Client and both servers shared one laptop on battery power, and single runs differed by up to a factor of 2.5, so treat small differences as noise. Redis was faster at plain writes. Sider was faster at the mixed load with a sync before every reply, because its reads do not wait for the disk.",
  reproduce: `go build -o sider main.go
go build -o sider-bench ./cmd/sider-bench

# Synced before every reply
./sider --sync always &
redis-server --appendonly yes --appendfsync always --save "" &
./sider-bench --target sider=127.0.0.1:4000 --target redis=127.0.0.1:6379

# Synced every second: stop both, empty their data, then
./sider --sync interval --sync-interval 1s &
redis-server --appendonly yes --appendfsync everysec --save "" &
./sider-bench --target sider=127.0.0.1:4000 --target redis=127.0.0.1:6379`,
  results: [
    {
      id: "set-always",
      label: "Writes, synced before every reply",
      unit: "ops/s",
      direction: "higher",
      sider: 7746,
      redis: 9429,
      config: "Sider --sync always, Redis appendfsync always",
    },
    {
      id: "mixed-always",
      label: "80% reads, 20% writes, synced before every reply",
      unit: "ops/s",
      direction: "higher",
      sider: 42893,
      redis: 9186,
      config: "Sider --sync always, Redis appendfsync always",
    },
    {
      id: "get-hit-always",
      label: "Reads, key exists, synced before every reply",
      unit: "ops/s",
      direction: "higher",
      sider: 157235,
      redis: 187918,
      config: "Sider --sync always, Redis appendfsync always",
    },
    {
      id: "get-miss-always",
      label: "Reads, key missing, synced before every reply",
      unit: "ops/s",
      direction: "higher",
      sider: 200255,
      redis: 197579,
      config: "Sider --sync always, Redis appendfsync always",
    },
    {
      id: "set-everysec",
      label: "Writes, synced every second",
      unit: "ops/s",
      direction: "higher",
      sider: 62158,
      redis: 126731,
      config: "Sider --sync interval, Redis appendfsync everysec",
    },
    {
      id: "mixed-everysec",
      label: "80% reads, 20% writes, synced every second",
      unit: "ops/s",
      direction: "higher",
      sider: 72286,
      redis: 95683,
      config: "Sider --sync interval, Redis appendfsync everysec",
    },
    {
      id: "get-hit-everysec",
      label: "Reads, key exists, synced every second",
      unit: "ops/s",
      direction: "higher",
      sider: 134465,
      redis: 155262,
      config: "Sider --sync interval, Redis appendfsync everysec",
    },
    {
      id: "get-miss-everysec",
      label: "Reads, key missing, synced every second",
      unit: "ops/s",
      direction: "higher",
      sider: 163423,
      redis: 168996,
      config: "Sider --sync interval, Redis appendfsync everysec",
    },
  ],
};
