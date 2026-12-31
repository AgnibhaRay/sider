/* One client against 2.2, 2.3 and Redis, every write synced before its reply.
   Measured on 2026-12-26 while 2.3 was made, also reported in pull request #6. */

export interface OneConnectionResult {
  id: string;
  label: string;
  detail: string;
  before: number; // Sider 2.2.0
  sider: number; // the build that became 2.3.0
  redis: number;
}

export const oneConnection = {
  measuredAt: "2026-12-26",
  machine: "Apple M2, 8 GB",
  system: "Linux in Docker on macOS 27.2.1, ext4",
  /* Of all below, 128-byte values and 20,000 keys. Each number is one run of 4 seconds. */
  reproduce: `# On Linux
./sider --sync always &
redis-server --appendonly yes --appendfsync always --save "" &

go build -o sider-bench ./cmd/sider-bench
./sider-bench --clients 1 --pipeline 50 --duration 4s --warmup 1s --keyspace 20000 \\
  --target sider=127.0.0.1:4000 --target redis=127.0.0.1:6379

# Then the same with --pipeline 1`,
  results: [
    { id: "set-50", label: "Writes", detail: "50 in flight", before: 2537, sider: 200448, redis: 91215 },
    { id: "mixed-50", label: "Mixed traffic", detail: "50 in flight", before: 13100, sider: 252342, redis: 109332 },
    { id: "get-50", label: "Reads", detail: "50 in flight", before: 190657, sider: 467018, redis: 701984 },
    { id: "set-1", label: "Writes", detail: "one at a time", before: 1815, sider: 9322, redis: 2480 },
    { id: "mixed-1", label: "Mixed traffic", detail: "one at a time", before: 7600, sider: 26707, redis: 9524 },
    { id: "get-1", label: "Reads", detail: "one at a time", before: 25642, sider: 25093, redis: 25382 },
  ] satisfies OneConnectionResult[],
};
