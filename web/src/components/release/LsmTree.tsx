import React from "react";
import styles from "./release.module.css";

/* A log-structured merge tree, taken literally: new keys are the leaves, and the
   roots pass through sorted tables that get longer the deeper they lie.
   Drawn from a fixed seed, so every build gives the same picture. */

const W = 1200;
const H = 640;
const GROUND = 372;

function random(seed: number) {
  let s = seed;
  return () => {
    s = (s * 1664525 + 1013904223) % 4294967296;
    return s / 4294967296;
  };
}

interface Stroke {
  d: string;
  width: number;
  depth: number;
}

const n = (v: number) => v.toFixed(1);

function grow() {
  const rnd = random(22);
  const strokes: Stroke[] = [];
  const leaves: { x: number; y: number; r: number; filled: boolean }[] = [];

  const branch = (x: number, y: number, angle: number, length: number, width: number, depth: number, down: boolean) => {
    const bend = (rnd() - 0.5) * 0.7;
    const x2 = x + Math.cos(angle) * length;
    const y2 = y + Math.sin(angle) * length * (down ? 0.72 : 0.86);
    const cx = x + Math.cos(angle + bend) * length * 0.55;
    const cy = y + Math.sin(angle + bend) * length * 0.5;
    strokes.push({ d: `M${n(x)} ${n(y)}Q${n(cx)} ${n(cy)} ${n(x2)} ${n(y2)}`, width, depth });
    if (depth === (down ? 5 : 6)) {
      if (!down) leaves.push({ x: x2, y: y2, r: 3.5 + rnd() * 5, filled: rnd() > 0.42 });
      return;
    }
    const children = depth === 0 ? 3 : 2;
    const spread = down ? 0.95 : 0.86;
    for (let i = 0; i < children; i++) {
      const at = i / (children - 1) - 0.5;
      const next = angle + at * spread * (depth === 0 ? 1.7 : 1) + (rnd() - 0.5) * 0.34;
      branch(x2, y2, next, length * (0.74 + rnd() * 0.14), Math.max(1.4, width * 0.68), depth + 1, down);
    }
  };
  branch(600, GROUND, -Math.PI / 2, 96, 13, 0, false);
  branch(600, GROUND - 4, Math.PI / 2, 62, 11, 0, true);
  return { strokes, leaves };
}

/* Tables by level: many short ones on top, one long one at the bottom. */
const LEVELS = [
  { y: 418, tables: [[262, 96], [382, 74], [478, 104], [640, 88], [752, 112], [886, 70]] },
  { y: 486, tables: [[196, 288], [512, 236], [778, 262]] },
  { y: 554, tables: [[120, 960]] },
];

export function LsmTree() {
  const { strokes, leaves } = grow();
  return (
    <svg
      viewBox={`0 0 ${W} ${H}`}
      role="img"
      aria-label="Ink drawing of a tree. Its roots run down through three layers of storage tables: many short ones on top, one long one at the bottom."
      className={styles.tree}
    >
      <path
        d="M286 208C262 118 372 62 468 78 520 22 662 14 724 66 836 40 948 116 918 208 934 292 806 330 716 302 640 338 548 336 492 304 392 330 292 294 286 208Z"
        fill="var(--ivory)"
      />
      {LEVELS.map(({ y, tables }) =>
        tables.map(([x, width]) => (
          <g key={`${y}-${x}`}>
            <path
              d={`M${x + 5} ${y + 1}L${x + width - 6} ${y - 2}Q${x + width + 1} ${y} ${x + width} ${y + 7}L${x + width - 2} ${y + 35}Q${x + width - 3} ${y + 41} ${x + width - 9} ${y + 41}L${x + 6} ${y + 43}Q${x - 1} ${y + 42} ${x} ${y + 35}L${x - 1} ${y + 7}Q${x} ${y + 1} ${x + 5} ${y + 1}Z`}
              fill="var(--ivory)"
              stroke="var(--slate)"
              strokeWidth="2.5"
              strokeLinejoin="round"
            />
            {Array.from({ length: Math.floor(width / 24) - 1 }, (_, i) => (
              <path
                key={i}
                d={`M${x + 24 * (i + 1)} ${y + 12}l${(i % 3) - 1} 18`}
                stroke="var(--slate)"
                strokeWidth="1.5"
                strokeLinecap="round"
                opacity="0.45"
              />
            ))}
          </g>
        ))
      )}
      <path
        d={`M84 ${GROUND + 6}C240 ${GROUND - 4} 392 ${GROUND + 9} 600 ${GROUND}S968 ${GROUND - 5} 1116 ${GROUND + 5}`}
        fill="none"
        stroke="var(--slate)"
        strokeWidth="3"
        strokeLinecap="round"
      />
      <g fill="none" stroke="var(--slate)" strokeLinecap="round">
        {strokes.map((s, i) => (
          <path
            key={i}
            d={s.d}
            strokeWidth={n(s.width)}
            pathLength={1}
            className={styles.stroke}
            style={{ animationDelay: `${s.depth * 130}ms` }}
          />
        ))}
      </g>
      {leaves.map((l, i) => (
        <circle
          key={i}
          cx={n(l.x)}
          cy={n(l.y)}
          r={n(l.r)}
          fill={l.filled ? "var(--clay)" : "var(--ivory)"}
          stroke="var(--slate)"
          strokeWidth="1.8"
          className={styles.leaf}
          style={{ animationDelay: `${850 + (i % 16) * 35}ms` }}
        />
      ))}
    </svg>
  );
}
