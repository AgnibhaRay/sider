import assert from "node:assert/strict";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { once } from "node:events";
import type { AddressInfo } from "node:net";
import { after, afterEach, before, test } from "node:test";
import { forward } from "./cloud-gateway.ts";

interface Seen {
  method?: string;
  url?: string;
  headers: IncomingMessage["headers"];
  body: string;
}

let server: Server;
let base: string;
let seen: Seen[] = [];
let respond: (req: IncomingMessage, res: ServerResponse) => void;

const json = (status: number, value: unknown) => (_: IncomingMessage, res: ServerResponse) => {
  res.writeHead(status, { "Content-Type": "application/json", "Set-Cookie": "leak=1" });
  res.end(JSON.stringify(value));
};

before(async () => {
  server = createServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    seen.push({ method: req.method, url: req.url, headers: req.headers, body });
    respond(req, res);
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
});
after(() => {
  server.closeAllConnections();
  server.close();
});
afterEach(() => {
  seen = [];
});

const DB = "databases/sdr-db-0a1b2c3d";
const call = (method: string, path: string, init: RequestInit = {}, config = {}) => {
  const headers = new Headers({ Host: "app.test", ...(method === "GET" ? {} : { Origin: "https://app.test" }) });
  new Headers(init.headers).forEach((value, name) => headers.set(name, value));
  const [pathname] = path.split("?");
  return forward(
    new Request(`https://app.test/api/cloud/${path}`, { ...init, method, headers }),
    pathname.split("/"),
    "user_1",
    { url: base, adminToken: "admin-secret", ...config }
  );
};
const code = async (res: Response) => ((await res.json()) as { code: string }).code;

test("forwards with the admin token and owner, and drops the caller's own headers", async () => {
  respond = json(200, { databases: [] });
  const res = await call("GET", "databases?evil=1", {
    headers: { Cookie: "__session=x", Authorization: "Bearer user", "X-Sider-Owner": "user_2" },
  });
  assert.equal(res.status, 200);
  assert.deepEqual(await res.json(), { databases: [] });
  assert.equal(res.headers.get("Set-Cookie"), null);
  assert.equal(seen[0].url, "/api/databases");
  assert.equal(seen[0].headers.authorization, "Bearer admin-secret");
  assert.equal(seen[0].headers["x-sider-owner"], "user_1");
  assert.equal(seen[0].headers.cookie, undefined);
});

test("refuses paths and methods outside the allowlist without calling the supervisor", async () => {
  respond = json(200, {});
  for (const path of ["", "health", "databases/x", `${DB}/metrics`, `${DB}/../stats`, `${DB}%2Fstats`, `${DB}/stats/`]) {
    assert.equal((await call("GET", path)).status, 404, path);
  }
  const res = await call("DELETE", "databases");
  assert.equal(res.status, 405);
  assert.equal(res.headers.get("Allow"), "GET, POST");
  assert.equal((await call("POST", `${DB}/stats`)).status, 405);
  assert.equal(seen.length, 0);
});

test("refuses writes from another origin or without one", async () => {
  respond = json(200, {});
  const body = JSON.stringify({ command: "CLEAR a" });
  for (const Origin of ["https://evil.test", "null"]) {
    assert.equal((await call("POST", `${DB}/exec`, { body, headers: { Origin } })).status, 403);
  }
  const bare = new Request("https://app.test/", { method: "DELETE", headers: { Host: "app.test" } });
  assert.equal((await forward(bare, DB.split("/"), "user_1", { url: base, adminToken: "x" })).status, 403);
  assert.equal(seen.length, 0);
});

test("validates bodies and forwards only the known fields", async () => {
  respond = json(201, { id: "sdr-db-1" });
  const res = await call("POST", "databases", { body: JSON.stringify({ name: "orders", owner: "user_2" }) });
  assert.equal(res.status, 201);
  assert.deepEqual(await res.json(), { id: "sdr-db-1" });
  assert.equal(seen[0].body, '{"name":"orders"}');

  for (const body of ["", "nope", "{}", '{"name":"../x"}', '{"name":5}', "null"]) {
    assert.equal((await call("POST", "databases", { body })).status, 400, body);
  }
  assert.equal((await call("POST", `${DB}/exec`, { body: '{"command":" "}' })).status, 400);
  assert.equal(seen.length, 1);
});

test("limits the body, also when no length is declared", async () => {
  respond = json(200, {});
  const big = JSON.stringify({ command: "PUT k " + "x".repeat(300 << 10) });
  assert.equal((await call("POST", `${DB}/exec`, { body: big })).status, 413);
  const stream = new Blob([big]).stream();
  const chunked = await call("POST", `${DB}/exec`, { body: stream, duplex: "half" } as RequestInit);
  assert.equal(chunked.status, 413);
  assert.equal(seen.length, 0);
});

test("passes the key query through and checks it", async () => {
  respond = json(200, { count: 0, keys: [] });
  const res = await call("GET", `${DB}/keys?q=${encodeURIComponent("a&limit=9")}&limit=50&cursor=YQ&x=1`);
  assert.deepEqual(await res.json(), { count: 0, keys: [] });
  const url = new URL(seen[0].url!, base);
  assert.deepEqual(Object.fromEntries(url.searchParams), { q: "a&limit=9", limit: "50", cursor: "YQ" });
  assert.equal((await call("GET", `${DB}/keys?limit=100000`)).status, 400);
  assert.equal((await call("GET", `${DB}/keys?cursor=a/b`)).status, 400);
});

test("keeps the supervisor's own errors", async () => {
  respond = json(409, { error: "database limit reached for this owner" });
  const res = await call("POST", "databases", { body: '{"name":"a"}' });
  assert.equal(res.status, 409);
  assert.deepEqual(await res.json(), { error: "database limit reached for this owner" });
});

test("reports a missing, unreachable or misconfigured supervisor", async () => {
  assert.equal(await code(await call("GET", "databases", {}, { url: undefined })), "not_configured");
  assert.equal(await code(await call("GET", "databases", {}, { url: "file:///etc/passwd" })), "not_configured");
  assert.equal(await code(await call("GET", "databases", {}, { adminToken: "" })), "not_configured");
  const gone = createServer().listen(0, "127.0.0.1");
  await once(gone, "listening");
  const url = `http://127.0.0.1:${(gone.address() as AddressInfo).port}`;
  gone.close();
  assert.equal(await code(await call("GET", "databases", {}, { url })), "unreachable");

  respond = json(401, { error: "admin token required" });
  assert.equal(await code(await call("GET", "databases")), "bad_supervisor");
  respond = (_, res) => res.writeHead(200, { "Content-Type": "text/html" }).end("<html>");
  assert.equal(await code(await call("GET", "databases")), "bad_supervisor");
});

test("does not follow redirects, which would leak the admin token", async () => {
  respond = (_, res) => res.writeHead(302, { Location: `${base}/elsewhere` }).end();
  assert.equal(await code(await call("GET", "databases")), "unreachable");
  assert.equal(seen.length, 1);
});

test("streams events as they arrive, ends the stream in time and closes the upstream", async () => {
  let closed: Promise<unknown> | undefined;
  respond = (_, res) => {
    closed = once(res, "close");
    res.writeHead(200, { "Content-Type": "text/event-stream" });
    res.write("data: 1\n\n");
  };
  const res = await call("GET", `${DB}/events`, {}, { streamMs: 200 });
  assert.equal(res.headers.get("Content-Type"), "text/event-stream");
  const reader = res.body!.getReader();
  assert.equal(new TextDecoder().decode((await reader.read()).value), "data: 1\n\n");
  assert.equal((await reader.read()).done, true);
  await closed;
});

test("closes the upstream when the reader leaves", async () => {
  let closed: Promise<unknown> | undefined;
  respond = (_, res) => {
    closed = once(res, "close");
    res.writeHead(200, { "Content-Type": "text/event-stream" });
    res.write("data: 1\n\n");
  };
  const res = await call("GET", `${DB}/events`);
  const reader = res.body!.getReader();
  await reader.read();
  await reader.cancel();
  await closed;
});
