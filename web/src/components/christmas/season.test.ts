import assert from "node:assert/strict";
import { test } from "node:test";
import { isChristmas, newYear } from "./season.ts";

test("the decorations are up from December 18 to January 6", () => {
  const on = (month: number, day: number) => isChristmas(new Date(2026, month - 1, day, 12));
  assert.deepEqual([on(12, 17), on(12, 18), on(12, 25), on(12, 31)], [false, true, true, true]);
  assert.deepEqual([on(1, 1), on(1, 6), on(1, 7), on(7, 1)], [true, true, false, false]);
});

test("the new year is counted down to on its eve, and welcomed until January 6", () => {
  assert.equal(newYear(new Date(2026, 11, 30, 23, 59, 59)), null);
  assert.deepEqual(newYear(new Date(2026, 11, 31)), { year: 2027, left: 24 * 3600 });
  assert.deepEqual(newYear(new Date(2026, 11, 31, 23, 59, 59, 500)), { year: 2027, left: 1 });
  assert.deepEqual(newYear(new Date(2027, 0, 1)), { year: 2027, left: 0 });
  assert.deepEqual(newYear(new Date(2027, 0, 6, 23)), { year: 2027, left: 0 });
  assert.equal(newYear(new Date(2027, 0, 7)), null);
});
