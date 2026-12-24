/* What the console needs from a backend. live-source.ts talks to this site's
   own /api/cloud routes; demo-source.ts makes everything up. */

export interface Database {
  id: string;
  name: string;
  region: string;
  tcp_port: number;
  token: string;
  status: string; // starting, running, restarting, stopped or deleting
  created_at: string;
  connection_uri: string;
}

export interface Stats {
  version?: string;
  uptime_seconds?: number;
  memtable_entries?: number;
  memtable_bytes?: number;
  sstables_count?: number;
  sstables_bytes?: number;
  wal_bytes?: number;
  wal_syncs?: number;
  total_ops?: number;
  ops_per_sec?: number;
  connected_clients?: number;
  flushes?: number;
  flush_failures?: number;
  compactions?: number;
  read_only?: boolean;
}

export interface KeyRecord {
  key: string;
  value: string;
  ttl: number;
  tier: string;
  key_encoding?: string;
  value_encoding?: string;
}

export interface KeyPage {
  keys: KeyRecord[];
  next_cursor?: string;
}

export interface OperationEvent {
  timestamp: number;
  client_addr: string;
  command: string;
  key?: string;
  latency_us: number;
  status: string;
}

export type StreamState = "connecting" | "open" | "closed";

export interface ConsoleSource {
  simulated: boolean;
  list(): Promise<Database[]>;
  create(name: string): Promise<Database>;
  remove(id: string): Promise<void>;
  stats(id: string): Promise<Stats>;
  keys(id: string, query: string, cursor: string): Promise<KeyPage>;
  /* Runs a line-protocol command and returns the server's reply. */
  exec(id: string, command: string): Promise<string>;
  watch(id: string, onEvent: (event: OperationEvent) => void, onState: (state: StreamState) => void): () => void;
}

/* code is one of the codes of cloud-gateway.ts, or empty for errors that come
   from the supervisor or the database. */
export class ConsoleError extends Error {
  readonly code: string;

  constructor(message: string, code = "") {
    super(message);
    this.code = code;
  }
}

export const toConsoleError = (error: unknown): ConsoleError =>
  error instanceof ConsoleError ? error : new ConsoleError(error instanceof Error ? error.message : String(error));

/* The server the examples connect to. */
export function endpointOf(db: Database) {
  const host = URL.canParse(db.connection_uri) ? new URL(db.connection_uri).hostname : "";
  return { host: host || "localhost", port: db.tcp_port, token: db.token };
}
