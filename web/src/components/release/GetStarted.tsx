"use client";

import React, { useState } from "react";
import { BUILD_FROM_SOURCE, DOCKER, DOWNLOAD, REPLICAS, go, java, node, python, redisCli } from "@/data/snippets";
import { CodeBlock } from "../CodeBlock";
import styles from "./release.module.css";

const LOCAL = { host: "localhost", port: 4000 };
const SNIPPETS = [DOWNLOAD, BUILD_FROM_SOURCE, DOCKER, REPLICAS, redisCli(LOCAL), go(LOCAL), python(LOCAL), node(LOCAL), java(LOCAL)];

export function GetStarted() {
  const [snippet, setSnippet] = useState(SNIPPETS[0]);
  return (
    <div className={styles.code}>
      <div className={styles.tabs} role="group" aria-label="Example">
        {SNIPPETS.map((s) => (
          <button key={s.id} type="button" aria-pressed={snippet === s} onClick={() => setSnippet(s)}>
            {s.label}
          </button>
        ))}
      </div>
      <CodeBlock code={snippet.code} />
    </div>
  );
}
