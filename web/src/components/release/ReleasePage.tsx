import React from "react";
import { Hanken_Grotesk, Source_Serif_4 } from "next/font/google";
import { benchmarks } from "@/data/benchmarks";
import { oneConnection } from "@/data/one-connection";
import { REPO_URL, SITES } from "@/lib/site";
import { Boxkeel } from "../Boxkeel";
import { Hat, Lights, SnowCap, SnowSwitch, Wood } from "../christmas/Decorations";
import { Fireworks } from "../christmas/Fireworks";
import { Countdown, Numerals } from "../christmas/NewYear";
import { Snow } from "../christmas/Snow";
import { SiderLogo } from "../SiderLogo";
import { BenchmarkTable, MixedChart, mixedRatio, OneConnectionChart, OneConnectionTable } from "./BenchmarkTable";
import { GetStarted } from "./GetStarted";
import { HeroVideo } from "./HeroVideo";
import { LsmTree } from "./LsmTree";
import { Machines } from "./Machines";
import styles from "./release.module.css";

const serif = Source_Serif_4({ subsets: ["latin"], variable: "--font-release-serif", style: ["normal", "italic"], display: "swap" });
const sans = Hanken_Grotesk({ subsets: ["latin"], variable: "--font-release-sans", display: "swap" });

const NAV = [
  { href: "#machines", label: "Machines" },
  { href: "#performance", label: "Performance" },
  { href: "#durability", label: "Durability" },
  { href: "#limitations", label: "Limitations" },
  { href: "/docs", label: "Docs" },
];

/* 2.1 against everything since. Every line is in CHANGELOG.md. */
const BEHAVIOUR = [
  {
    when: "Power fails while data moves from the log to tables",
    before: "Could lose data that had been acknowledged",
    after: "The log is removed only after the new tables are synced",
  },
  {
    when: "A write does not reach the disk",
    before: "Answered OK",
    after: "Answers with an error, and nothing is half applied",
  },
  {
    when: "A record on disk is damaged",
    before: "Could be read as if it were valid",
    after: "Fails its checksum and is reported as an error",
  },
  {
    when: "An HTTP request has no token",
    before: "Stats, keys and live commands were open to anyone",
    after: "Refused if a token is set, apart from two health checks",
  },
];

const WRITE_PATH = [
  { step: "Queue", body: "Concurrent writers line up and one commits for the group." },
  { step: "Log", body: "Each record is appended with a CRC32C checksum." },
  { step: "Sync", body: "One fsync covers the whole group." },
  { step: "OK", body: "Only now is the write visible and acknowledged." },
];

const LIMITS = [
  { title: "No automatic failover.", body: "A person has to promote a replica and point the clients to it. Replicas follow a moment behind, so losing the primary can lose its last few milliseconds. Without replicas you lose everything since the last backup you copied elsewhere." },
  { title: "No sharding.", body: "One server takes all writes, and every replica holds all of the data." },
  { title: "Strings only.", body: "No lists, hashes, sets, streams, scripts or MULTI." },
  { title: "No eviction.", body: "Old keys are not dropped when memory or disk runs low. Set a TTL on what should go away." },
  { title: "Pub/sub is at most once.", body: "A subscriber that disconnects or falls too far behind misses messages." },
];

export function ReleasePage() {
  return (
    <div className={`${serif.variable} ${sans.variable} ${styles.page}`} data-release>
      <a href="#main" className={styles.skip}>
        Skip to the announcement
      </a>
      <Snow />
      <header className={styles.header}>
        <a href="#top" className={styles.brand} aria-label="Sider home">
          <SiderLogo size={30} />
          <Hat />
          <span>Sider</span>
        </a>
        <p className={styles.from}>
          from <Boxkeel />
        </p>
        <nav aria-label="Main">
          {NAV.map((l) => (
            <a key={l.href} href={l.href}>
              {l.label}
            </a>
          ))}
        </nav>
        <a href="#get-started" className={styles.button}>
          Get Sider
        </a>
      </header>

      <main id="main" className={styles.main}>
        <div className={styles.opening}>
          <Fireworks />
          <Lights />
          <div className={styles.hero}>
            <p className={styles.meta}>
              Release <time dateTime="2026-12-26">December 26, 2026</time>
            </p>
            <h1>Introducing Sider 2.3</h1>
            <p className={styles.lede}>
              A key-value store that syncs every write to disk before it says OK. It now runs on several machines, and one
              connection can write as fast as many.
            </p>
            <div className={styles.actions}>
              <a href="#get-started" className={styles.button}>
                Get started
                <SnowCap height={7} drip={3} seed={3} inset={7} />
              </a>
              <a href={REPO_URL} className={styles.buttonQuiet}>
                View on GitHub
                <SnowCap height={6} drip={2} seed={8} inset={8} />
              </a>
            </div>
          </div>

          <div className={styles.ledge}>
            <div className={styles.grove}>
              <Wood clear={0.66} seed={21} />
            </div>
            <Numerals />
            <SnowCap height={22} drip={9} seed={5} inset={16} />
          </div>
        </div>
        <HeroVideo>
          <Countdown />
        </HeroVideo>

        <article className={styles.article}>
          <p>
            Sider is one Go binary with no dependencies, and your Redis client already speaks to it. It makes one promise:
            if Sider acknowledged your write, a crash or a power cut does not take it back, as far as the disk honours a
            sync.
          </p>
          <p>
            Sider 2.3 is available today under the MIT licence. It adds the two things that 2.2 lacked most: a second
            machine, and speed for a program that has only one connection.
          </p>

          <h2 id="machines">Several machines</h2>
          <p>
            Start another server with <code>--replica-of</code> and it becomes a replica. It gets a copy of everything
            while the primary goes on serving, and from then on every write as soon as it is on the primary&rsquo;s disk.
          </p>
        </article>

        <figure className={styles.figure}>
          <Machines />
          <figcaption>
            Every server can tell you this about its group. The record is on disk, so it survives restarts, and a machine
            that is away stays in it until you remove it.
          </figcaption>
        </figure>

        <article className={styles.article}>
          <ul className={styles.list}>
            <li>
              <strong>Replicas keep the order.</strong> Writes arrive whole and one after the other, so a replica always holds
              a state that the primary was in a moment ago.
            </li>
            <li>
              <strong>You can wait for a copy.</strong> <code>WAIT 1 1000</code> after a write tells you whether a replica
              has it on its own disk.
            </li>
            <li>
              <strong>Nothing disappears quietly.</strong> If an old primary comes back with writes that nobody else got,
              Sider sets a copy of its data aside before it follows the new one.
            </li>
          </ul>
          <p>
            You decide when a replica takes over; <code>REPLICAOF NO ONE</code> is all it takes.{" "}
            <a href={`${REPO_URL}/blob/main/docs/REPLICATION.md`}>Read what replication promises</a> before you depend on
            it.
          </p>

          <h2 id="performance">Performance</h2>
          <h3>One connection</h3>
          <p>
            In 2.2 each write of a pipeline waited for a disk sync of its own. Now they share one. A single client with 50
            writes in flight went from 2,500 to <strong>200,000 writes a second</strong>, and each is still on the disk
            before its reply.
          </p>
        </article>

        <figure className={styles.figure}>
          <h3>Writes from one client, 50 in flight, synced before the reply</h3>
          <OneConnectionChart />
          <figcaption>Operations per second on Linux. Higher is better.</figcaption>
        </figure>

        <figure className={styles.figure}>
          <OneConnectionTable />
          <figcaption>
            Operations per second with one client, every write synced; the fastest is bold. Each number is a single run
            of four seconds on Linux in Docker, on an {oneConnection.machine} laptop, with a build of 2.3 from just
            before the release, so small gaps mean nothing. Docker&rsquo;s virtual disk is quick to sync, so expect less
            on a real one, above all for writes one at a time. On macOS only pipelines get faster.
          </figcaption>
          <details className={styles.details}>
            <summary>Run it yourself</summary>
            <pre tabIndex={0}>
              <code>{oneConnection.reproduce}</code>
            </pre>
          </details>
        </figure>

        <article className={styles.article}>
          <p>
            Redis is still faster at reads in a pipeline. If both sync only once a second, it is ahead at everything in a
            pipeline, by a fifth to a half.
          </p>

          <h3 className={styles.apart}>Fifty connections</h3>
          <p>
            With 50 clients the difference is largest under mixed traffic with every write synced. Reads in Sider do not
            wait for the disk, so 2.2 completed <strong>{mixedRatio()} times as many operations</strong> as Redis. We have
            not repeated this comparison with 2.3 yet.
          </p>
        </article>

        <figure className={styles.figure}>
          <h3>Mixed traffic from 50 clients, every write synced before the reply</h3>
          <MixedChart />
          <figcaption>Operations per second on macOS, 80% reads and 20% writes. Higher is better.</figcaption>
        </figure>

        <article className={styles.article}>
          <p>
            It is not faster at everything. Redis was ahead on plain writes, by a factor of two when both sync once a
            second, and slightly ahead when reading keys that exist. If you can afford to lose a second of writes and your
            data fits in memory, Redis is the faster choice.
          </p>
        </article>

        <figure className={styles.figure}>
          <BenchmarkTable />
          <figcaption>
            Operations per second; the faster of each pair is bold. {benchmarks.method.split(". ").slice(0, 2).join(". ")}.
            Everything ran on one {benchmarks.machine} laptop on battery power, and single runs differed by up to 2.5
            times, so read small gaps as ties.
          </figcaption>
          <details className={styles.details}>
            <summary>Run it yourself</summary>
            <pre tabIndex={0}>
              <code>{benchmarks.reproduce}</code>
            </pre>
          </details>
        </figure>

        <article className={styles.article}>
          <h2 id="durability">What OK means</h2>
          <p>
            Version 2.1 broke its promises in ways that only show on a bad day. For 2.2 we reproduced each failure, fixed
            it and added tests for it.
          </p>
        </article>

        <figure className={styles.figure}>
          <div className={styles.tableScroll} tabIndex={0} role="region" aria-label="Behaviour of 2.1 and of later versions">
            <table className={`${styles.table} ${styles.prose}`}>
              <thead>
                <tr>
                  <td />
                  <th scope="col">Sider 2.1</th>
                  <th scope="col" className={styles.own}>
                    Since 2.2
                  </th>
                </tr>
              </thead>
              <tbody>
                {BEHAVIOUR.map((b) => (
                  <tr key={b.when}>
                    <th scope="row">{b.when}</th>
                    <td data-label="Sider 2.1">{b.before}</td>
                    <td data-label="Since 2.2" className={styles.own}>
                      {b.after}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </figure>

        <figure className={styles.figure}>
          <div className={styles.drawing}>
            <LsmTree />
          </div>
          <figcaption>
            A log-structured merge tree. New keys arrive as leaves. Underground they lie in sorted tables, which are
            merged into fewer and longer ones the deeper they go.
          </figcaption>
        </figure>

        <article className={styles.article}>
          <h3>The path of a write</h3>
          <ol className={styles.path}>
            {WRITE_PATH.map((s) => (
              <li key={s.step}>
                <strong>{s.step}</strong>
                <span>{s.body}</span>
              </li>
            ))}
          </ol>
          <p>
            The tests cut the simulated power at every disk operation of a workload, restart from what is left and check
            that nothing acknowledged is missing. Others fail syncs, fill the disk and tear writes in half, with
            thousands of random operations compared against a model. If the log ever fails to sync, Sider stops accepting
            writes and says so.
          </p>
          <p>
            Replication is tested the same way. Three servers crash, lose power and connections, and replace each other at
            random, while each state of each one is compared with what the primary had at that point.
          </p>
          <p>
            These are simulations. We have not pulled the plug on real hardware, we have run groups of servers only on one
            computer, and we have not run Sider on Windows beyond compiling it.
          </p>

          <h2>What else it does</h2>
          <ul className={styles.list}>
            <li>
              <strong>Redis clients work.</strong> Sider speaks RESP2 on the same port as its own line protocol. Point
              redis-cli, redis-py, go-redis or ioredis at port 4000. node-redis 6 needs the option <code>RESP: 2</code>.
            </li>
            <li>
              <strong>Backups while it runs.</strong> <code>BACKUP</code> copies the whole database as it was at one
              moment, without holding up other clients.
            </li>
            <li>
              <strong>A Go client and an embeddable engine.</strong> The client has pooling, pipelines and subscriptions
              that reconnect and tell you about gaps. The engine is an ordinary Go package.
            </li>
            <li>
              <strong>What is read most stays in memory.</strong> New in 2.3: a cache of 32 MiB, which{" "}
              <code>--cache-bytes</code> makes larger, smaller or turns off.
            </li>
            <li>
              <strong>Ready to operate.</strong> Prometheus metrics, a readiness check that explains itself, TLS,
              connection limits and structured logs.
            </li>
          </ul>

          <h2 id="limitations">Limitations</h2>
          <p>Sider does one job. Before you pick it, know what it leaves out.</p>
          <ul className={styles.list}>
            {LIMITS.map((l) => (
              <li key={l.title}>
                <strong>{l.title}</strong> {l.body}
              </li>
            ))}
          </ul>

          <h2 id="get-started">Get started</h2>
          <p>
            Download it for macOS or Linux, build it with Go 1.24 or newer, or run the container. It listens on this machine
            only until you tell it otherwise.
          </p>
        </article>

        <div className={styles.figure}>
          <GetStarted />
        </div>

        <article className={styles.article}>
          <p>
            <strong>Upgrading from 2.2?</strong> Replace the binary and restart; nothing is converted. It needs about 145 MB
            of memory instead of 80 because of the new cache. Whoever has the token can now make a server follow another
            one, which replaces its data. If you do not trust them with that, add <code>--replication=false</code>.
          </p>
          <p>
            <strong>Upgrading from 2.1?</strong> Your data is converted on the first start and 2.1 cannot read it
            afterwards, so back up first. The server now listens on loopback by default, and HTTP needs your token.{" "}
            <a href={`${REPO_URL}#upgrading-from-21`}>Read the upgrade notes</a> before you switch.
          </p>
        </article>
      </main>

      <footer className={styles.footer}>
        <Wood />
        <SnowCap height={14} drip={7} seed={12} />
        <Snow inside />
        <Fireworks inside />
        <div>
          <a href="#top" className={styles.brand} aria-label="Back to the top">
            <SiderLogo size={30} inverted />
            <span>Sider</span>
          </a>
          <nav aria-label="Project">
            <h2>Project</h2>
            <a href={REPO_URL}>Source code</a>
            <a href={`${REPO_URL}/blob/main/CHANGELOG.md`}>Changelog</a>
            <a href={`${REPO_URL}/issues`}>Report a problem</a>
          </nav>
          <nav aria-label="Documentation">
            <h2>Documentation</h2>
            <a href="/docs">Protocols and clients</a>
            <a href={`${REPO_URL}/blob/main/docs/REPLICATION.md`}>Several machines</a>
            <a href={`${REPO_URL}/blob/main/docs/ARCHITECTURE.md`}>Architecture</a>
            <a href={`${REPO_URL}/blob/main/docs/GO_CLIENT.md`}>Go client</a>
          </nav>
          <nav aria-label="More">
            <h2>More</h2>
            <a href={SITES.cloud.url}>Sider Cloud alpha</a>
            <a href="https://github.com/AgnibhaRay">Agnibha Ray on GitHub</a>
            <a href="https://www.linkedin.com/in/agnibharay">LinkedIn</a>
            <a href="https://www.instagram.com/agnibharay">Instagram</a>
          </nav>
        </div>
        <p className={styles.endorsement}>
          Sider is an open-source project from <Boxkeel inverted />, made and maintained by Agnibha Ray.
        </p>
        <p>&copy; {new Date().getFullYear()} Agnibha Ray. Open source under the MIT licence.</p>
      </footer>
      <SnowSwitch />
    </div>
  );
}
