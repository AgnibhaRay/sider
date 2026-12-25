import assert from "node:assert/strict";
import { test } from "node:test";
import { isChristmas } from "./season.ts";

test("the decorations are up from December 18 to January 6", () => {
  const on = (month: number, day: number) => isChristmas(new Date(2026, month - 1, day, 12));
  assert.deepEqual([on(12, 17), on(12, 18), on(12, 25), on(12, 31)], [false, true, true, true]);
  assert.deepEqual([on(1, 1), on(1, 6), on(1, 7), on(7, 1)], [true, true, false, false]);
});
