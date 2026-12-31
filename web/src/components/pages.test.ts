import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";
import { REVEAL } from "./reveal.ts";

const SRC = join(import.meta.dirname, "..");
const read = (path: string) => readFileSync(join(SRC, path), "utf8");

test("blocks are never hidden or displaced for readers who ask for less motion", () => {
  for (const [variant, { hidden }] of Object.entries(REVEAL)) {
    for (const name of hidden.split(" ")) assert.match(name, /^motion-safe:/, variant);
  }
});

test("#top is left to the browser, which scrolls to the start of the page", () => {
  // An element with this id wins, and the header that links to it is sticky, so its position moves.
  for (const path of readdirSync(SRC, { recursive: true, encoding: "utf8" })) {
    if (path.endsWith(".tsx")) assert.doesNotMatch(read(path), /\bid="top"/, path);
  }
});

test("the Cloud share image repeats the headline of the page", () => {
  const headline = read("app/(cloud)/cloud/opengraph-image.tsx").match(/headline: \["(.+)", "(.+)"\]/);
  assert.ok(headline);
  const title = read("components/cloud/CloudLanding.tsx").match(/<h1[^]*?<\/h1>/)?.[0] ?? "";
  for (const line of headline.slice(1)) assert.ok(title.includes(line), line);
});

test("the release page shows every published result, also the ones Sider loses", () => {
  const ids = (source: string) => [...source.matchAll(/\bid: "([^"]+)"/g)].map((m) => m[1]);
  const table = read("components/release/BenchmarkTable.tsx");
  const [rows, modes] = table.split("const MODES").map(ids);
  const shown = modes.flatMap((mode) => rows.map((row) => `${row}-${mode}`));
  assert.deepEqual(shown.sort(), ids(read("data/benchmarks.ts")).sort());
});

test("headline, title and share image announce the same version", () => {
  const files = ["components/release/ReleasePage.tsx", "app/page.tsx", "app/opengraph-image.tsx"];
  const versions = files.map((path) => read(path).match(/Introducing Sider ([\d.]+)/)?.[1]);
  assert.deepEqual(new Set(versions).size, 1, versions.join(", "));
  assert.match(read("app/opengraph-image.tsx"), new RegExp(`headline: \\["Introducing", "Sider ${versions[0]}"\\]`));
});
