const HELP =
  "PUT <key> <val> | GET <key> | DEL <key> | PUTEX <key> <sec> <val> | EXPIRE <key> <sec> | TTL <key> | CLEAR <prefix> | PUBLISH <chan> <msg> | COMPACT | INFO | PING";

interface Item {
  val: string;
  expiresAt?: number; // milliseconds since 1970
}

export type Store = Record<string, Item>;

/* Answers a line-protocol command the way internal/server/line.go does, against
   a plain object. Nothing leaves the page. */
export function simulate(store: Store, raw: string, now: number): { output: string; store: Store } {
  const line = raw.trim();
  const op = line.split(" ", 1)[0].toUpperCase();
  const [, key, rest] = /^\S+ (\S+)(?: ([^]*))?$/.exec(line) ?? [];
  const live = (k: string) => {
    const item = Object.hasOwn(store, k) ? store[k] : undefined;
    return item && (!item.expiresAt || item.expiresAt > now) ? item : undefined;
  };
  const reply = (output: string, next = store) => ({ output, store: next });
  const ttl = (value: string) => (/^\+?\d+$/.test(value) && Number(value) > 0 ? Number(value) : null);
  const badTTL = "ERR TTL must be a positive integer";

  switch (op) {
    case "HELP":
      return reply(HELP);
    case "PING":
      return reply("PONG");
    case "PUT":
      if (!key || rest === undefined) return reply("ERR Usage: PUT <key> <val>");
      return reply("OK", { ...store, [key]: { val: rest } });
    case "PUTEX": {
      const [, seconds, val] = /^(\S+) ([^]+)$/.exec(rest ?? "") ?? [];
      if (!key || val === undefined) return reply("ERR Usage: PUTEX <key> <ttl-seconds> <val>");
      const n = ttl(seconds);
      return n ? reply("OK", { ...store, [key]: { val, expiresAt: now + n * 1000 } }) : reply(badTTL);
    }
    case "EXPIRE": {
      if (!key || rest === undefined) return reply("ERR Usage: EXPIRE <key> <ttl-seconds>");
      const n = ttl(rest);
      if (!n) return reply(badTTL);
      const item = live(key);
      return item ? reply("1", { ...store, [key]: { ...item, expiresAt: now + n * 1000 } }) : reply("0");
    }
    case "GET":
      return reply(key ? (live(key)?.val ?? "(nil)") : "ERR Usage: GET <key>");
    case "TTL": {
      if (!key) return reply("ERR Usage: TTL <key>");
      const item = live(key);
      if (!item) return reply("-2");
      return reply(item.expiresAt ? String(Math.floor((item.expiresAt - now) / 1000)) : "-1");
    }
    case "DEL":
      if (!key) return reply("ERR Usage: DEL <key>");
      return reply("OK", Object.fromEntries(Object.entries(store).filter(([k]) => k !== key)));
    case "CLEAR": {
      if (!key) return reply("ERR Usage: CLEAR <key-prefix>");
      const cleared = Object.keys(store).filter((k) => k.startsWith(key) && live(k)).length;
      return reply(`CLEARED ${cleared}`, Object.fromEntries(Object.entries(store).filter(([k]) => !k.startsWith(key))));
    }
    case "PUBLISH":
      return reply(key && rest !== undefined ? "PUBLISHED 0" : "ERR Usage: PUBLISH <channel> <message>");
    case "SUBSCRIBE":
    case "UNSUBSCRIBE":
      return reply(`ERR ${op} is not part of this simulation; use a real server`);
    case "COMPACT":
      return reply("OK Compact Started");
    case "INFO":
      return reply(
        `# Sider Server\nstatus:online\nname:browser-simulation\nmemtable_entries:${Object.keys(store).filter(live).length}\nsstables_count:0`
      );
    default:
      return reply("ERR Unknown Command");
  }
}
