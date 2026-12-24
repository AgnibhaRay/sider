import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { test } from "node:test";
import { BLUEPRINTS } from "./blueprints.ts";

const REPO = join(import.meta.dirname, "../../..");

const CHECK = `package main

import (
	"context"
	"log"
	"os"
	"time"

	"github.com/AgnibhaRay/sider/v2/client"
)

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	kv, err := client.New(client.Options{Addr: os.Args[1]})
	must(err)
	flags := &Flags{kv: kv, on: map[string]bool{}}
	must(flags.Set(ctx, "danger", true))
	must(flags.Set(ctx, "other", true))
	must(flags.loadAll(ctx))
	if !flags.Enabled("danger") || !flags.Enabled("other") {
		log.Fatal("a flag that is on was not loaded")
	}
	_, err = kv.Del(ctx, "flag:danger")
	must(err)

	stopped, stop := context.WithCancel(ctx)
	stop()
	if flags.loadAll(stopped) == nil || !flags.Enabled("danger") || !flags.Enabled("other") {
		log.Fatal("a failed reload did not keep the last known values")
	}
	must(flags.loadAll(ctx))
	if flags.Enabled("danger") {
		log.Fatal("a deleted flag is still on after a reload")
	}
	if !flags.Enabled("other") {
		log.Fatal("the reload lost a flag that is on")
	}
}
`;

// Compiling Go takes longer than the default limit when nothing is cached.
test("the kill switch turns a deleted flag off", { timeout: 300_000 }, async () => {
  const source = BLUEPRINTS.map((b) => b.buildMd.match(/^## flags\.go$[^]*?^```go\n([^]*?)^```$/m)?.[1]).find(Boolean);
  assert.ok(source, "no blueprint contains flags.go");

  const dir = mkdtempSync(join(tmpdir(), "sider-blueprint-"));
  const build = (out: string, ...files: string[]) =>
    execFileSync("go", ["build", "-o", join(dir, out), ...files], { cwd: REPO });
  try {
    writeFileSync(join(dir, "flags.go"), source.replace("func main()", "func example()"));
    writeFileSync(join(dir, "check.go"), CHECK);
    build("check", join(dir, "flags.go"), join(dir, "check.go"));
    build("sider", ".");

    // No SIDER_* settings of the developer's shell.
    const sider = spawn(
      join(dir, "sider"),
      ["--port", "127.0.0.1:0", "--http-port", "127.0.0.1:0", "--data-dir", join(dir, "data"), "--wal-file", join(dir, "data/sider.wal")],
      { stdio: ["ignore", "ignore", "pipe"], env: {} as NodeJS.ProcessEnv },
    );
    const exited = once(sider, "exit");
    try {
      let address: string | undefined;
      for await (const line of createInterface(sider.stderr)) {
        address = line.match(/ tcp=(\S+)/)?.[1];
        if (address) break;
      }
      assert.ok(address, "sider did not start");
      execFileSync(join(dir, "check"), [address]);
    } finally {
      sider.kill();
      await exited;
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
