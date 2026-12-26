import React from "react";
import { Hanken_Grotesk, Source_Serif_4 } from "next/font/google";
import { benchmarks } from "@/data/benchmarks";
import { REPO_URL, SITES } from "@/lib/site";
import { Boxkeel } from "../Boxkeel";
import { Hat, Lights, SnowCap, SnowSwitch, Wood } from "../christmas/Decorations";
import { Snow } from "../christmas/Snow";
import { SiderLogo } from "../SiderLogo";
import { BenchmarkTable, MixedChart, mixedRatio } from "./BenchmarkTable";
import { GetStarted } from "./GetStarted";
import { HeroVideo } from "./HeroVideo";
import { LsmTree } from "./LsmTree";
import styles from "./release.module.css";

const serif = Source_Serif_4({ subsets: ["latin"], variable: "--font-release-serif", style: ["normal", "italic"], display: "swap" });
const sans = Hanken_Grotesk({ subsets: ["latin"], variable: "--font-release-sans", display: "swap" });

const NAV = [
  { href: "#performance", label: "Performance" },
  { href: "#durability", label: "Durability" },
  { href: "#limitations", label: "Limitations" },
  { href: "/docs", label: "Docs" },
];

/* 2.1 against 2.2. Every line is in CHANGELOG.md. */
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
  { title: "No automatic failover.", body: "Replicas can take over since 2.3, but a person has to say so. They follow a moment behind, so losing the primary can lose its last few milliseconds. Without replicas you lose everything since the last backup you copied elsewhere." },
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
        <Lights />
        <div className={styles.hero}>
          <p className={styles.meta}>
            Release <time dateTime="2026-12-25">December 25, 2026</time>
          </p>
          <h1>Introducing Sider 2.2</h1>
          <p className={styles.lede}>
            A key-value store that syncs every write to disk before it says OK. It is one Go binary with no dependencies,
            and your Redis client already speaks to it.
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
          <SnowCap height={22} drip={9} seed={5} inset={16} />
        </div>
        <HeroVideo />

        <article className={styles.article}>
          <p>
            Sider 2.2 is available today under the MIT licence. The storage engine, the server and the clients have all
            been rewritten around one promise: if Sider acknowledged your write, a crash or a power cut does not take it
            back, as far as the disk honours a sync.
          </p>
          <p>
            It keeps TTLs, atomic counters, conditional writes, prefix deletes and pub/sub, and stores them in a
            log-structured merge tree, so your data can be larger than memory. This release also adds online backups,
            Prometheus metrics, TLS, a Go client and an engine you can embed in your own program.
          </p>

          <h2 id="new-in-2-3">New in 2.3</h2>
          <p>
            <time dateTime="2026-12-26">December 26, 2026</time>. Sider 2.3 adds two things that 2.2 lacked.
          </p>
          <ul className={styles.list}>
            <li>
              <strong>It runs on several machines.</strong> Start more servers with <code>--replica-of</code>. They keep
              a full copy, serve reads and can take over when you tell them to. The primary keeps a record of every
              machine that ever connected and how far behind it is.{" "}
              <a href={`${REPO_URL}/blob/main/docs/REPLICATION.md`}>How it works and what it promises</a>.
            </li>
            <li>
              <strong>One connection can write as fast as many.</strong> Writes in a pipeline now share a sync. In our
              test on Linux, one client with 50 writes in flight went from 2,500 to 200,000 a second, each one synced
              before its reply.
            </li>
          </ul>

          <h2 id="performance">Performance</h2>
          <p>
            We measured Sider 2.2 against Redis with the same durability on both sides. The difference is largest under mixed
            traffic with every write synced. Reads in Sider do not wait for the disk, so it completed{" "}
            <strong>{mixedRatio()} times as many operations</strong>.
          </p>
        </article>

        <figure className={styles.figure}>
          <h3>Mixed traffic, every write synced before the reply</h3>
          <MixedChart />
          <figcaption>Operations per second, 80% reads and 20% writes. Higher is better.</figcaption>
        </figure>

        <article className={styles.article}>
          <p>
            It is not faster at everything. Redis is ahead on plain writes, by a factor of two when both sync once a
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
          <h2 id="durability">What OK means now</h2>
          <p>
            Version 2.1 broke its promises in ways that only show on a bad day. We reproduced each failure, fixed it and
            added tests for it.
          </p>
        </article>

        <figure className={styles.figure}>
          <div className={styles.tableScroll} tabIndex={0} role="region" aria-label="Behaviour of 2.1 and 2.2">
            <table className={`${styles.table} ${styles.prose}`}>
              <thead>
                <tr>
                  <td />
                  <th scope="col">Sider 2.1</th>
                  <th scope="col" className={styles.own}>
                    Sider 2.2
                  </th>
                </tr>
              </thead>
              <tbody>
                {BEHAVIOUR.map((b) => (
                  <tr key={b.when}>
                    <th scope="row">{b.when}</th>
                    <td data-label="Sider 2.1">{b.before}</td>
                    <td data-label="Sider 2.2" className={styles.own}>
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
            These are simulations. We have not pulled the plug on real hardware, and we have not run Sider on Windows
            beyond compiling it.
          </p>

          <h2>What else is new</h2>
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
          <p>Build it from source with Go 1.24 or newer, or run the container. It listens on this machine only until you tell it otherwise.</p>
        </article>

        <div className={styles.figure}>
          <GetStarted />
        </div>

        <article className={styles.article}>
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
