import { ConsoleError, type ConsoleSource } from "./source";

async function call<T>(path: string, init?: RequestInit): Promise<T> {
  let response: Response;
  try {
    response = await fetch(`/api/cloud/${path}`, { cache: "no-store", ...init });
  } catch {
    throw new ConsoleError("This site cannot be reached. Check your connection.", "offline");
  }
  const body = await response.json().catch(() => null);
  if (!response.ok || body === null) {
    throw new ConsoleError(body?.error ?? `The server answered with status ${response.status}.`, body?.code);
  }
  return body;
}

const post = (body: object): RequestInit => ({
  method: "POST",
  headers: { "Content-Type": "application/json" },
  body: JSON.stringify(body),
});

export const liveSource: ConsoleSource = {
  simulated: false,
  // Creation order, so that rows do not move between polls
  list: async () =>
    (await call<{ databases: Awaited<ReturnType<ConsoleSource["list"]>> }>("databases")).databases.sort((a, b) =>
      a.created_at.localeCompare(b.created_at)
    ),
  create: (name) => call("databases", post({ name })),
  remove: async (id) => {
    await call(`databases/${id}`, { method: "DELETE" });
  },
  stats: (id) => call(`databases/${id}/stats`),
  keys: (id, query, cursor) => call(`databases/${id}/keys?${new URLSearchParams({ q: query, limit: "25", cursor })}`),
  exec: async (id, command) => (await call<{ response: string }>(`databases/${id}/exec`, post({ command }))).response,
  watch: (id, onEvent, onState) => {
    const stream = new EventSource(`/api/cloud/databases/${id}/events`);
    stream.onopen = () => onState("open");
    // The browser reconnects by itself unless the server refused the stream
    stream.onerror = () => onState(stream.readyState === EventSource.CLOSED ? "closed" : "connecting");
    stream.onmessage = (message) => onEvent(JSON.parse(message.data));
    return () => stream.close();
  },
};
