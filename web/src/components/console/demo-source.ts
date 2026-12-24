import { simulate, type Store } from "@/lib/line-simulator";
import { ConsoleError, type ConsoleSource, type Database, type OperationEvent } from "./source";

interface DemoDatabase {
  info: Database;
  store: Store;
  ops: number;
  started: number;
  viewers: Set<(event: OperationEvent) => void>;
}

const PAGE = 25;

/* Invented databases that live in this browser tab. Every page that shows them
   must say so: see the banner in Console.tsx. */
export function createDemoSource(): ConsoleSource {
  const databases = new Map<string, DemoDatabase>();
  let nextPort = 4100;

  const add = (name: string, store: Store): Database => {
    const port = nextPort++;
    const info: Database = {
      id: `sdr-db-demo${port}`,
      name,
      region: "simulated",
      tcp_port: port,
      token: "DEMO_TOKEN",
      status: "running",
      created_at: new Date().toISOString(),
      connection_uri: `sider://default:DEMO_TOKEN@localhost:${port}`,
    };
    databases.set(info.id, { info, store, ops: 0, started: Date.now(), viewers: new Set() });
    return info;
  };
  const find = (id: string) => {
    const db = databases.get(id);
    if (!db) throw new ConsoleError("database not found");
    return db;
  };
  const live = (db: DemoDatabase) =>
    Object.entries(db.store)
      .filter(([, item]) => !item.expiresAt || item.expiresAt > Date.now())
      .sort(([a], [b]) => (a < b ? -1 : 1));
  const run = (db: DemoDatabase, command: string, client: string) => {
    const result = simulate(db.store, command, Date.now());
    db.store = result.store;
    db.ops++;
    const [verb, key] = command.trim().split(" ");
    const event = {
      timestamp: Date.now(),
      client_addr: client,
      command: verb.toUpperCase(),
      key,
      latency_us: Math.round(50 + Math.random() * 200),
      status: result.output.startsWith("ERR") ? "ERR" : "OK",
    };
    db.viewers.forEach((notify) => notify(event));
    return result.output;
  };

  add("demo-sessions", {
    "user:1": { val: '{"name":"Ada"}' },
    "user:2": { val: '{"name":"Leonardo"}' },
    "session:9a": { val: "user:1", expiresAt: Date.now() + 3600_000 },
    "visits:home": { val: "17" },
  });
  add("demo-cache", { "page:/": { val: "<h1>Hello</h1>", expiresAt: Date.now() + 600_000 } });

  return {
    simulated: true,
    list: async () => [...databases.values()].map((db) => db.info),
    create: async (name) => add(name, {}),
    remove: async (id) => {
      databases.delete(find(id).info.id);
    },
    stats: async (id) => {
      const db = find(id);
      const keys = live(db);
      const bytes = keys.reduce((sum, [key, item]) => sum + key.length + item.val.length, 0);
      const uptime = Math.floor((Date.now() - db.started) / 1000);
      return {
        version: "simulated",
        uptime_seconds: uptime,
        memtable_entries: keys.length,
        memtable_bytes: bytes,
        sstables_count: 0,
        sstables_bytes: 0,
        wal_bytes: bytes,
        total_ops: db.ops,
        ops_per_sec: Math.round(db.ops / Math.max(1, uptime)),
        connected_clients: 1,
      };
    },
    keys: async (id, query, cursor) => {
      const now = Date.now();
      const rest = live(find(id)).filter(([key]) => key.includes(query) && key > cursor);
      return {
        keys: rest.slice(0, PAGE).map(([key, item]) => ({
          key,
          value: item.val,
          ttl: item.expiresAt ? Math.floor((item.expiresAt - now) / 1000) : -1,
          tier: "memtable",
        })),
        next_cursor: rest.length > PAGE ? rest[PAGE - 1][0] : undefined,
      };
    },
    exec: async (id, command) => run(find(id), command, "this tab"),
    watch: (id, onEvent, onState) => {
      const db = find(id);
      db.viewers.add(onEvent);
      onState("open");
      const samples = ["GET user:1", "GET session:9a", "TTL session:9a", "GET user:2", "GET page:/"];
      const timer = setInterval(() => run(db, samples[Math.floor(Math.random() * samples.length)], "simulated"), 1500);
      return () => {
        clearInterval(timer);
        db.viewers.delete(onEvent);
      };
    },
  };
}
