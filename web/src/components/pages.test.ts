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
  // An element with this id wins, and the hero that had it is sticky, so its position moves.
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

test("the benchmark section does not promise a time that only holds for fast disks", () => {
  assert.doesNotMatch(read("components/BenchmarkSection.tsx"), /about a minute/);
});
