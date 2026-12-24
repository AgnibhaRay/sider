/* Starter briefs that can be pasted into a coding agent. The code in them is
   meant to run as written against a local server; keep it in step with the
   client APIs in the repository. */

export interface Blueprint {
  id: string;
  level: string;
  title: string;
  badge: string;
  tagline: string;
  story: string;
  stack: string[];
  steps: { title: string; detail: string }[];
  buildMd: string;
}

const FOOTER = `
## Connection
- Local server: \`go build -o sider main.go && ./sider\` listens on localhost:4000.
- For a server with a token, set SIDER_TOKEN=YOUR_TOKEN and SIDER_HOST. Never commit the token.
`;

export const BLUEPRINTS: Blueprint[] = [
  {
    id: "agent-memory",
    level: "Blueprint 01",
    title: "Short-term memory for an AI agent",
    badge: "AI agents",
    tagline: "Conversation turns that expire by themselves and survive a restart.",
    story:
      "Keep the recent turns of each session outside the agent process. Every turn gets a time to live, so old sessions disappear without a cleanup job.",
    stack: ["Python", "py-driver.py", "TTL"],
    steps: [
      { title: "Number the turns", detail: "Keep a counter per session, so that keys sort in order." },
      { title: "Store with a TTL", detail: "Write each turn as JSON under its own key." },
      { title: "Recall", detail: "Read back the last few turns before calling the model." },
      { title: "Forget", detail: "Clear the prefix when the user ends a session." },
    ],
    buildMd: `# Short-term memory for an AI agent

## Goal
Store the turns of each agent session in Sider and read back the last few before each model call.

## Rules
- Keys: \`memory:<session>:<turn>\`. Session ids must not contain spaces.
- Values are JSON. The Python driver speaks RESP2, so newlines in the text are safe.
- Every turn expires after an hour. Deleting early is a prefix clear.
- One process writes a given session. If several do, replace the counter with INCR.

## memory.py
Save \`py-driver.py\` from https://github.com/AgnibhaRay/sider as \`sider.py\` next to this file.

\`\`\`python
import json
import os

from sider import SiderClient

TTL_SECONDS = 3600


class Memory:
    def __init__(self, kv, session):
        self.kv = kv
        self.prefix = f"memory:{session}:"

    def remember(self, turn, role, text):
        value = json.dumps({"role": role, "text": text})
        self.kv.put_with_ttl(f"{self.prefix}{turn:06d}", TTL_SECONDS, value)

    def recall(self, last_turn, count=10):
        turns = []
        for turn in range(max(0, last_turn - count + 1), last_turn + 1):
            value = self.kv.get(f"{self.prefix}{turn:06d}")
            if value is not None:  # expired or never written
                turns.append(json.loads(value))
        return turns

    def forget(self):
        self.kv.clear(self.prefix)


if __name__ == "__main__":
    host = os.environ.get("SIDER_HOST", "localhost")
    with SiderClient(host, 4000, token=os.environ.get("SIDER_TOKEN")) as kv:
        memory = Memory(kv, "demo")
        memory.remember(0, "user", "My name is Ada.\\nI like chess.")
        memory.remember(1, "assistant", "Nice to meet you, Ada.")
        print(memory.recall(last_turn=1))
        memory.forget()
\`\`\`
${FOOTER}`,
  },
  {
    id: "idempotent-orders",
    level: "Blueprint 02",
    title: "Order intake that ignores repeats",
    badge: "Back end",
    tagline: "A client may send the same order twice; only the first one counts.",
    story:
      "Networks fail after the server has done its work, so clients retry. A conditional write decides which request came first, and it is on disk before the answer goes out.",
    stack: ["Node.js", "redis", "SET NX"],
    steps: [
      { title: "Take an id", detail: "The client chooses one id per order and sends it with every retry." },
      { title: "Claim it", detail: "SET with NX writes only if the key does not exist." },
      { title: "Answer repeats", detail: "A repeat gets the stored order back instead of a second one." },
      { title: "Let ids expire", detail: "Keep them for as long as clients may retry." },
    ],
    buildMd: `# Order intake that ignores repeats

## Goal
An HTTP endpoint that accepts each order once, however often the client sends it.

## Rules
- The client sends an \`Idempotency-Key\` header and reuses it for retries.
- \`SET key value NX\` is atomic: exactly one of several concurrent requests wins.
- The write is synced to disk before Sider answers, so a crash cannot forget an accepted order.
- If Sider is unreachable, answer 503. Never accept an order that was not recorded.

## server.mjs
Run \`npm install redis\`, then \`node server.mjs\`.

\`\`\`js
import http from "node:http";
import { createClient } from "redis";

const auth = process.env.SIDER_TOKEN ? \`:\${process.env.SIDER_TOKEN}@\` : "";
const kv = createClient({
  url: \`redis://\${auth}\${process.env.SIDER_HOST ?? "localhost"}:4000\`,
  RESP: 2, // version 6 of the package would otherwise insist on RESP3
  disableOfflineQueue: true, // fail at once while disconnected
});
kv.on("error", (err) => console.error("sider:", err.message));
await kv.connect();

const DAY = 24 * 60 * 60;

http
  .createServer(async (req, res) => {
    const reply = (status, body) => {
      res.writeHead(status, { "Content-Type": "application/json" });
      res.end(JSON.stringify(body));
    };
    const id = req.headers["idempotency-key"];
    if (req.method !== "POST" || !id) return reply(400, { error: "POST with an Idempotency-Key header" });

    try {
      let text = "";
      for await (const chunk of req) {
        text += chunk;
        if (text.length > 65536) return reply(413, { error: "order is too large" });
      }
      const order = JSON.stringify({ ...JSON.parse(text), receivedAt: new Date().toISOString() });
      const first = await kv.set(\`order:\${id}\`, order, { NX: true, EX: DAY });
      if (first === "OK") return reply(201, JSON.parse(order));
      reply(200, JSON.parse(await kv.get(\`order:\${id}\`)));
    } catch (err) {
      reply(err instanceof SyntaxError ? 400 : 503, { error: err.message });
    }
  })
  .listen(3000, "127.0.0.1");
\`\`\`
${FOOTER}`,
  },
  {
    id: "kill-switch",
    level: "Blueprint 03",
    title: "Feature flags with a kill switch",
    badge: "Infrastructure",
    tagline: "Flip a flag once and every running process hears about it.",
    story:
      "Each process keeps the flags in memory and reloads them when a message arrives. Messages can be missed, so the client says when to reload everything.",
    stack: ["Go", "sider/v2/client", "Pub/Sub"],
    steps: [
      { title: "Store the flag", detail: "One key per flag, so that the state survives restarts." },
      { title: "Announce it", detail: "Publish the name of the flag after writing it." },
      { title: "Reload on messages", detail: "Treat a message as a hint and read the key again." },
      { title: "Resync after a gap", detail: "Reload every flag whenever the subscription is restored." },
    ],
    buildMd: `# Feature flags with a kill switch

## Goal
A Go package that answers \`Enabled(name)\` from memory and follows changes made by any other process.

## Rules
- The key \`flag:<name>\` is the truth. Pub/sub is only a hint: delivery is at most once.
- Reload all flags on \`KindResync\`, which arrives after connecting and after every interruption.
- While the subscription is down, keep the last known values.
- A missing flag is off, also when its key was deleted while the subscription was down.

## flags.go
Run \`go get github.com/AgnibhaRay/sider/v2\`.

\`\`\`go
package main

import (
	"context"
	"errors"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/AgnibhaRay/sider/v2/client"
)

type Flags struct {
	kv *client.Client
	mu sync.RWMutex
	on map[string]bool
}

func (f *Flags) Enabled(name string) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.on[name]
}

func (f *Flags) Set(ctx context.Context, name string, on bool) error {
	value := "off"
	if on {
		value = "on"
	}
	if _, err := f.kv.Set(ctx, "flag:"+name, []byte(value), client.SetOptions{}); err != nil {
		return err
	}
	_, err := f.kv.Publish(ctx, "flags", []byte(name))
	return err
}

func (f *Flags) read(ctx context.Context, name string) (bool, error) {
	value, err := f.kv.Get(ctx, "flag:"+name)
	if err != nil && !errors.Is(err, client.ErrNil) {
		return false, err
	}
	return string(value) == "on", nil
}

func (f *Flags) load(ctx context.Context, name string) error {
	on, err := f.read(ctx, name)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.on[name] = on
	return nil
}

// loadAll replaces the whole map, so that a flag whose key is gone turns off.
func (f *Flags) loadAll(ctx context.Context) error {
	all := map[string]bool{}
	for key, err := range f.kv.Scan(ctx, "flag:") {
		if err != nil {
			return err
		}
		name := strings.TrimPrefix(key, "flag:")
		if all[name], err = f.read(ctx, name); err != nil {
			return err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.on = all
	return nil
}

// Follow keeps the flags up to date until ctx ends.
func (f *Flags) Follow(ctx context.Context) error {
	sub, err := f.kv.Subscribe(ctx, "flags")
	if err != nil {
		return err
	}
	defer sub.Close()
	for m := range sub.Messages() {
		var err error
		switch m.Kind {
		case client.KindMessage:
			err = f.load(ctx, string(m.Payload))
		case client.KindResync:
			err = f.loadAll(ctx)
		case client.KindDown:
			err = m.Err // keep the last known values
		}
		if err != nil {
			log.Print("flags may be stale: ", err)
		}
	}
	return ctx.Err()
}

func main() {
	host := os.Getenv("SIDER_HOST")
	if host == "" {
		host = "localhost"
	}
	kv, err := client.New(client.Options{Addr: host + ":4000", Token: os.Getenv("SIDER_TOKEN")})
	if err != nil {
		log.Fatal(err)
	}
	defer kv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	flags := &Flags{kv: kv, on: map[string]bool{}}
	go flags.Follow(ctx)

	if err := flags.Set(ctx, "checkout", true); err != nil {
		log.Fatal(err)
	}
	time.Sleep(time.Second)
	log.Print("checkout enabled: ", flags.Enabled("checkout"))
}
\`\`\`
${FOOTER}`,
  },
  {
    id: "telemetry",
    level: "Blueprint 04",
    title: "Sensor readings with retention",
    badge: "Telemetry",
    tagline: "Write readings in batches and let old ones expire.",
    story:
      "Sensors send small readings all day. Keys that sort by time make it easy to read a range back, and a time to live keeps the disk from filling up.",
    stack: ["Go", "sider/v2/client", "Pipeline", "Scan"],
    steps: [
      { title: "Name keys by time", detail: "Sensor first, then a UTC timestamp that sorts as text." },
      { title: "Write batches", detail: "A pipeline sends many writes in one round trip." },
      { title: "Expire", detail: "Compaction reclaims the space of expired readings." },
      { title: "Read a range", detail: "Scan the prefix of a sensor and a day, then sort." },
    ],
    buildMd: `# Sensor readings with retention

## Goal
Store readings from many sensors for a week and print one sensor's readings for a day.

## Rules
- Keys: \`reading:<sensor>:<UTC time>\`, so a day is a prefix.
- A pipeline is not a transaction. After an error, send the whole batch again: the keys are the same, so nothing is stored twice.
- Keep batches to a few hundred writes.
- Scan does not promise an order. Sort the keys.

## telemetry.go
Run \`go get github.com/AgnibhaRay/sider/v2\`.

\`\`\`go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"slices"
	"time"

	"github.com/AgnibhaRay/sider/v2/client"
)

const retention = 7 * 24 * time.Hour

type Reading struct {
	Sensor string
	At     time.Time
	Value  float64
}

func (r Reading) key() string {
	return "reading:" + r.Sensor + ":" + r.At.UTC().Format("2006-01-02T15:04:05.000")
}

func store(ctx context.Context, kv *client.Client, batch []Reading) error {
	p := kv.Pipeline()
	for _, r := range batch {
		p.Set(r.key(), fmt.Appendf(nil, "%g", r.Value), client.SetOptions{TTL: retention})
	}
	return p.Exec(ctx)
}

func printDay(ctx context.Context, kv *client.Client, sensor string, day time.Time) error {
	var keys []string
	for key, err := range kv.Scan(ctx, "reading:"+sensor+":"+day.UTC().Format("2006-01-02")) {
		if err != nil {
			return err
		}
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for _, key := range slices.Compact(keys) {
		value, err := kv.Get(ctx, key)
		if err != nil {
			return err
		}
		fmt.Println(key, string(value))
	}
	return nil
}

func main() {
	host := os.Getenv("SIDER_HOST")
	if host == "" {
		host = "localhost"
	}
	kv, err := client.New(client.Options{Addr: host + ":4000", Token: os.Getenv("SIDER_TOKEN")})
	if err != nil {
		log.Fatal(err)
	}
	defer kv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	noon := time.Now().UTC().Truncate(24 * time.Hour).Add(12 * time.Hour)
	var batch []Reading
	for i := range 10 {
		batch = append(batch, Reading{"boiler", noon.Add(time.Duration(i) * time.Second), 60 + float64(i)/10})
	}
	if err := store(ctx, kv, batch); err != nil {
		log.Fatal(err)
	}
	if err := printDay(ctx, kv, "boiler", noon); err != nil {
		log.Fatal(err)
	}
}
\`\`\`
${FOOTER}`,
  },
];
