import assert from "node:assert/strict";
import { test } from "node:test";
import { keyProblem, putCommand } from "./line-command.ts";

test("builds the command the line protocol expects", () => {
  assert.deepEqual(putCommand("k", " two  words\nand a line", ""), { command: "PUT k  two  words\nand a line" });
  assert.deepEqual(putCommand("k", "v", "60"), { command: "PUTEX k 60 v" });
});

test("refuses what the server would silently store differently", () => {
  // "DEL a b" deletes a, and the server trims every line
  for (const key of ["", "a b", " a", "a\n", "a\u0085"]) assert.ok(keyProblem(key), JSON.stringify(key));
  for (const value of ["", "v ", "v\n", "v\u0085"]) {
    assert.ok("problem" in putCommand("k", value, ""), JSON.stringify(value));
  }
  for (const ttl of ["0", "-1", "1.5", "1e3", "x"]) assert.ok("problem" in putCommand("k", "v", ttl), ttl);
});
