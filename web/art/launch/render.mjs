/* Renders the launch film. Needs Chrome on macOS, Node 22 and ffmpeg.

     node render.mjs stills /tmp/film 3.5,20,30     # single frames, seconds
     node score.mjs /tmp/film/score.wav
     node render.mjs film /tmp/film                 # every frame, then sider-2.2.mp4

   Add --tall to all three for the 9:16 film and --christmas for the film in its
   Christmas clothes, each in a directory of its own. */
import { spawn, spawnSync } from "node:child_process";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { dirname, extname, join, normalize } from "node:path";
import { fileURLToPath } from "node:url";
import "./cues.js";

const FPS = 60;
const WORKERS = 4;
const here = dirname(fileURLToPath(import.meta.url));
const tall = process.argv.includes("--tall");
const christmas = process.argv.includes("--christmas");
const [mode, dir, times] = process.argv.slice(2).filter((a) => !a.startsWith("--"));
const [width, height] = tall ? [1080, 1920] : [1920, 1080];
const tempo = tall ? globalThis.CUES.TALL_TEMPO : 1;
const name = `sider-2.2${christmas ? "-christmas" : ""}${tall ? "-vertical" : ""}`;
const query = [tall && "tall", christmas && "christmas"].filter(Boolean).join("&");
if (!["stills", "film"].includes(mode) || !dir) throw new Error("usage: render.mjs stills|film <directory> [seconds,…]");
mkdirSync(join(dir, "frames"), { recursive: true });

const TYPES = { ".html": "text/html", ".js": "text/javascript", ".css": "text/css", ".woff2": "font/woff2" };
const server = createServer((req, res) => {
  try {
    const path = normalize(new URL(req.url, "http://x").pathname);
    const body = readFileSync(join(here, path));
    res.writeHead(200, { "content-type": TYPES[extname(path)] ?? "application/octet-stream" }).end(body);
  } catch {
    res.writeHead(404).end();
  }
});
await new Promise((r) => server.listen(0, "127.0.0.1", r));

const chrome = spawn("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome", [
  "--headless=new", "--use-angle=metal", "--enable-gpu", "--hide-scrollbars", "--force-device-scale-factor=1", "--force-color-profile=srgb",
  "--remote-debugging-port=0", "--no-first-run", `--user-data-dir=${join(dir, "chrome")}`, "about:blank",
], { stdio: ["ignore", "ignore", "pipe"] });
const endpoint = await new Promise((resolve, reject) => {
  let log = "";
  chrome.stderr.on("data", (d) => {
    log += d;
    const m = log.match(/ws:\/\/([^/]+)\//);
    if (m) resolve(m[1]);
  });
  chrome.on("exit", () => reject(new Error(log)));
});

async function open() {
  const target = await (await fetch(`http://${endpoint}/json/new?about:blank`, { method: "PUT" })).json();
  const ws = new WebSocket(target.webSocketDebuggerUrl);
  await new Promise((r) => (ws.onopen = r));
  const waiting = new Map();
  let id = 0;
  ws.onmessage = ({ data }) => {
    const m = JSON.parse(data);
    if (m.method === "Runtime.exceptionThrown") console.error(m.params.exceptionDetails.exception?.description ?? m.params.exceptionDetails.text);
    if (!m.id) return;
    waiting.get(m.id)(m);
    waiting.delete(m.id);
  };
  const send = async (method, params = {}) => {
    const reply = await new Promise((r) => {
      waiting.set(++id, r);
      ws.send(JSON.stringify({ id, method, params }));
    });
    const failed = reply.error?.message ?? reply.result?.exceptionDetails?.exception?.description;
    if (failed) throw new Error(`${method}: ${failed}`);
    return reply.result;
  };
  await send("Emulation.setDeviceMetricsOverride", { width, height, deviceScaleFactor: 1, mobile: false });
  await send("Page.enable");
  await send("Runtime.enable");
  await send("Page.navigate", { url: `http://127.0.0.1:${server.address().port}/film.html?${query}` });
  for (let i = 0; ; i++) {
    const r = await send("Runtime.evaluate", { expression: "typeof window.ready" });
    if (r.result.value === "object") break;
    if (i > 100) throw new Error("film.html did not start");
    await new Promise((r) => setTimeout(r, 100));
  }
  await send("Runtime.evaluate", { expression: "window.ready", awaitPromise: true });
  return async (t, file) => {
    await send("Runtime.evaluate", { expression: `seek(${t})` });
    const { data } = await send("Page.captureScreenshot", { format: "png", optimizeForSpeed: true });
    writeFileSync(file, Buffer.from(data, "base64"));
  };
}

try {
  if (mode === "stills") {
    const shoot = await open();
    for (const t of times.split(",")) await shoot(Number(t), join(dir, "frames", `still-${t}.png`));
  } else {
    const total = Math.round(globalThis.CUES.END * tempo * FPS);
    let next = 0;
    const began = Date.now();
    await Promise.all(Array.from({ length: WORKERS }, async () => {
      const shoot = await open();
      while (next < total) {
        const f = next++;
        await shoot(f / FPS / tempo, join(dir, "frames", `${String(f).padStart(5, "0")}.png`));
        if (f % 300 === 0) console.log(`${f}/${total} frames, ${Math.round((Date.now() - began) / 1000)} s`);
      }
    }));
    const r = spawnSync("ffmpeg", [
      "-y", "-v", "error", "-framerate", String(FPS), "-i", join(dir, "frames", "%05d.png"), "-i", join(dir, "score.wav"),
      "-vf", "scale=out_color_matrix=bt709:out_range=tv,format=yuv420p", "-c:v", "libx264", "-preset", "slow", "-crf", "17",
      "-bsf:v", "h264_metadata=colour_primaries=1:transfer_characteristics=1:matrix_coefficients=1",
      "-c:a", "aac", "-b:a", "256k", "-shortest", "-movflags", "+faststart",
      "-metadata", "title=Introducing Sider 2.2", join(dir, `${name}.mp4`),
    ], { stdio: "inherit" });
    if (r.status) throw new Error("ffmpeg failed");
  }
} finally {
  chrome.kill();
  server.close();
}
