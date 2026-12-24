/* Forwards the console's requests to the sider-cloud supervisor with the admin
   token. Server only. The caller must already have authenticated the user. */

interface Route {
  method: "GET" | "POST" | "DELETE";
  path: RegExp;
  timeoutMs: number;
  query?: Record<string, RegExp>;
  body?: { maxBytes: number; parse: (value: unknown) => object | null };
  stream?: boolean;
}

const DATABASE = "databases/sdr-db-[0-9a-f]{1,32}";
const NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$/;

const field = (value: unknown, name: string) =>
  typeof value === "object" && value !== null ? (value as Record<string, unknown>)[name] : undefined;

// Creating and deleting wait for a process to start or stop.
const ROUTES: Route[] = [
  { method: "GET", path: /^databases$/, timeoutMs: 10_000 },
  {
    method: "POST",
    path: /^databases$/,
    timeoutMs: 45_000,
    body: {
      maxBytes: 4 << 10,
      parse: (value) => {
        const name = field(value, "name");
        return typeof name === "string" && NAME.test(name) ? { name } : null;
      },
    },
  },
  { method: "GET", path: new RegExp(`^${DATABASE}$`), timeoutMs: 10_000 },
  { method: "DELETE", path: new RegExp(`^${DATABASE}$`), timeoutMs: 60_000 },
  { method: "GET", path: new RegExp(`^${DATABASE}/stats$`), timeoutMs: 10_000 },
  {
    method: "GET",
    path: new RegExp(`^${DATABASE}/keys$`),
    timeoutMs: 30_000,
    query: { q: /^[^]{0,512}$/, limit: /^[1-9][0-9]{0,2}$/, cursor: /^[A-Za-z0-9_-]{0,100000}$/ },
  },
  {
    method: "POST",
    path: new RegExp(`^${DATABASE}/exec$`),
    timeoutMs: 30_000,
    body: {
      maxBytes: 256 << 10,
      parse: (value) => {
        const command = field(value, "command");
        return typeof command === "string" && command.trim() !== "" ? { command } : null;
      },
    },
  },
  { method: "GET", path: new RegExp(`^${DATABASE}/events$`), timeoutMs: 10_000, stream: true },
];

/* The session is checked only when a stream opens, so streams end after a while.
   EventSource reconnects by itself and is then checked again. */
const STREAM_MS = 4 * 60_000;

export interface GatewayConfig {
  url: string | undefined;
  adminToken: string | undefined;
  streamMs?: number;
}

export function fail(status: number, code: string, error: string, headers?: HeadersInit): Response {
  return Response.json({ error, code }, { status, headers: { "Cache-Control": "no-store", ...headers } });
}

export async function forward(
  request: Request,
  segments: string[],
  userId: string,
  config: GatewayConfig
): Promise<Response> {
  const path = segments.join("/");
  const matches = ROUTES.filter((r) => r.path.test(path));
  if (matches.length === 0) return fail(404, "not_found", "no such endpoint");
  const route = matches.find((r) => r.method === request.method);
  if (!route) {
    return fail(405, "method_not_allowed", "method not allowed", { Allow: matches.map((r) => r.method).join(", ") });
  }
  if (route.method !== "GET" && !sameOrigin(request)) {
    return fail(403, "cross_origin", "cross-origin request refused");
  }

  const base = supervisorUrl(config.url);
  if (!base || !config.adminToken) {
    return fail(503, "not_configured", "this deployment has no Sider Cloud supervisor configured");
  }
  const target = new URL(`${base.pathname.replace(/\/$/, "")}/api/${path}`, base);
  const params = new URL(request.url).searchParams;
  for (const [name, pattern] of Object.entries(route.query ?? {})) {
    const value = params.get(name);
    if (value === null) continue;
    if (!pattern.test(value)) return fail(400, "bad_request", `invalid ${name}`);
    target.searchParams.set(name, value);
  }

  const headers = new Headers({
    Accept: route.stream ? "text/event-stream" : "application/json",
    Authorization: `Bearer ${config.adminToken}`,
    "X-Sider-Owner": userId,
  });
  let body: string | undefined;
  if (route.body) {
    const text = await readLimited(request, route.body.maxBytes);
    if (text === null) return fail(413, "too_large", `body is larger than ${route.body.maxBytes} bytes`);
    let parsed: object | null = null;
    try {
      parsed = route.body.parse(JSON.parse(text));
    } catch {}
    if (!parsed) return fail(400, "bad_request", "invalid request body");
    body = JSON.stringify(parsed);
    headers.set("Content-Type", "application/json");
  }

  const abort = new AbortController();
  const timer = setTimeout(() => abort.abort(new DOMException("timed out", "TimeoutError")), route.timeoutMs);
  let upstream: Response;
  try {
    upstream = await fetch(target, {
      method: route.method,
      headers,
      body,
      cache: "no-store",
      // Following a redirect could hand the admin token to another host.
      redirect: "error",
      signal: AbortSignal.any([abort.signal, request.signal]),
    });
  } catch (error) {
    clearTimeout(timer);
    if (request.signal.aborted) return new Response(null, { status: 499 });
    if (abort.signal.aborted) return fail(504, "timeout", "the supervisor did not answer in time");
    console.error("sider-cloud supervisor unreachable:", error instanceof Error ? String(error.cause ?? error.message) : error);
    return fail(503, "unreachable", "the supervisor cannot be reached");
  }

  const type = upstream.headers.get("Content-Type") ?? "";
  const expected = route.stream && upstream.ok ? "text/event-stream" : "application/json";
  if (upstream.status === 401 || upstream.status === 403 || !type.startsWith(expected) || !upstream.body) {
    clearTimeout(timer);
    abort.abort();
    // Passed on, a 401 would tell users that their own session is wrong.
    console.error(`sider-cloud supervisor answered ${upstream.status} (${type || "no content type"})`);
    return fail(502, "bad_supervisor", "the supervisor refused this deployment or is misconfigured");
  }

  const stopTimer = () => clearTimeout(timer);
  const streaming = route.stream && upstream.ok;
  if (streaming) stopTimer();
  const stream = upstream.body.pipeThrough(track(stopTimer, streaming ? (config.streamMs ?? STREAM_MS) : undefined));
  return new Response(stream, {
    status: upstream.status,
    headers: {
      "Content-Type": type,
      // no-transform keeps compression from holding events back.
      "Cache-Control": "no-store, no-transform",
      "X-Accel-Buffering": "no",
    },
  });
}

function supervisorUrl(value: string | undefined): URL | null {
  if (!value || !URL.canParse(value)) return null;
  const url = new URL(value);
  return url.protocol === "https:" || url.protocol === "http:" ? url : null;
}

function sameOrigin(request: Request): boolean {
  const origin = request.headers.get("Origin");
  return origin !== null && URL.canParse(origin) && new URL(origin).host === request.headers.get("Host");
}

async function readLimited(request: Request, maxBytes: number): Promise<string | null> {
  if (Number(request.headers.get("Content-Length")) > maxBytes) return null;
  const chunks: Uint8Array[] = [];
  let size = 0;
  if (request.body) {
    const reader = request.body.getReader();
    for (let read = await reader.read(); !read.done; read = await reader.read()) {
      size += read.value.byteLength;
      if (size > maxBytes) {
        await reader.cancel();
        return null;
      }
      chunks.push(read.value);
    }
  }
  return Buffer.concat(chunks).toString("utf8");
}

/* Runs cleanup when the stream ends or its reader leaves, and ends it after ms. */
function track(cleanup: () => void, ms?: number): TransformStream<Uint8Array, Uint8Array> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const stop = () => {
    clearTimeout(timer);
    cleanup();
  };
  const transformer: Transformer<Uint8Array, Uint8Array> & { cancel: () => void } = {
    start: (controller) => {
      if (ms !== undefined) timer = setTimeout(() => controller.terminate(), ms);
    },
    flush: stop,
    cancel: stop, // in the standard, not yet in TypeScript's types
  };
  return new TransformStream(transformer);
}
