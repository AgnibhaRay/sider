"use client";

import React, { useCallback, useState } from "react";
import { drift, PAPER, random } from "./paper";
import { useChristmas, useNewYear, useSnowing } from "./season";
import styles from "./christmas.module.css";

/* The width of the element that gets the ref, or 0 before it is known. */
function useWidth() {
  const [width, setWidth] = useState(0);
  const ref = useCallback((el: SVGSVGElement | null) => {
    if (!el) return;
    const observer = new ResizeObserver(() => setWidth(Math.round(el.getBoundingClientRect().width)));
    observer.observe(el);
    return () => observer.disconnect();
  }, []);
  return [ref, width] as const;
}

/* Snow that has settled on the upper edge of the parent, which has to be positioned. */
export function SnowCap({ height = 18, drip = 6, seed = 1, inset = 0 }: { height?: number; drip?: number; seed?: number; inset?: number }) {
  const [ref, width] = useWidth();
  if (!useChristmas()) return null;
  return (
    <svg ref={ref} className={styles.cap} style={{ left: inset, width: `calc(100% - ${2 * inset}px)`, height, top: -height }} aria-hidden="true">
      {width > 0 && <path d={drift(width, height, drip, seed)} transform={`translate(0 ${height})`} fill={PAPER.snow} />}
    </svg>
  );
}

const LAMPS = [PAPER.clay, PAPER.sand, PAPER.moss, PAPER.snow];

/* A string of lamps across the upper edge of the parent. */
export function Lights() {
  const [ref, width] = useWidth();
  if (!useChristmas()) return null;
  const swags = Math.max(2, Math.round(width / 230));
  const [span, sag] = [width / swags, 22];
  const each = 4;
  return (
    <svg ref={ref} className={styles.lights} aria-hidden="true">
      {width > 0 && (
        <>
          <defs>
            {LAMPS.map((color, i) => (
              <radialGradient key={color} id={`lamp-${i}`}>
                <stop offset="0.1" stopColor={i === 3 ? "#ffe9a8" : color} stopOpacity="0.7" />
                <stop offset="1" stopColor={i === 3 ? "#ffe9a8" : color} stopOpacity="0" />
              </radialGradient>
            ))}
          </defs>
          <path d={`M0 0${Array.from({ length: swags }, (_, i) => `Q${(i + 0.5) * span} ${2 * sag} ${(i + 1) * span} 0`).join("")}`} fill="none" stroke={PAPER.slate} strokeWidth="1.5" />
          {Array.from({ length: swags * each }, (_, i) => {
            const at = ((i % each) + 0.5) / each;
            const lamp = i % LAMPS.length;
            return (
              <g key={i} transform={`translate(${((Math.floor(i / each) + at) * span).toFixed(1)} ${(4 * sag * at * (1 - at)).toFixed(1)})`}>
                <g className={styles.lamp} style={{ animationDelay: `${(-i * 0.73) % 4}s` }}>
                  <circle className={styles.glow} style={{ animationDelay: `${(-i * 1.37) % 3}s` }} cy="11" r="22" fill={`url(#lamp-${lamp})`} />
                  <path d="M0 3C6 7 6.5 15 0 19C-6.5 15 -6 7 0 3Z" fill={LAMPS[lamp]} stroke={PAPER.slate} strokeWidth="1.3" />
                  <path d="M-2.5 -0.5H2.5V4H-2.5Z" fill={PAPER.slate} />
                </g>
              </g>
            );
          })}
        </>
      )}
    </svg>
  );
}

/* A hat for the logo it is put next to: Santa's, or one for the party at New Year. */
export function Hat() {
  const [christmas, party] = [useChristmas(), useNewYear() > 0];
  if (!christmas) return null;
  if (party)
    return (
      <svg className={styles.hat} viewBox="-74 -124 196 146" aria-hidden="true" stroke={PAPER.slate} strokeWidth="8" strokeLinejoin="round" strokeLinecap="round">
        <path d="M4 -96L-54 8Q2 30 62 8Z" fill={PAPER.moss} />
        <path d="M-15 -62Q4 -54 23 -62L34 -43Q4 -30 -26 -43ZM-38 -21Q4 -4 46 -21L55 -5Q4 14 -47 -5Z" fill={PAPER.sand} strokeWidth="5" />
        <path d="M4 -96L-22 -108M4 -96L-8 -120M4 -96L18 -120M4 -96L31 -106M4 -96L30 -90M4 -96L-22 -88" stroke={PAPER.clay} strokeWidth="11" />
      </svg>
    );
  return (
    <svg className={styles.hat} viewBox="-74 -124 196 146" aria-hidden="true" stroke={PAPER.slate} strokeWidth="8" strokeLinejoin="round">
      <path d="M-46 -8C-46 -62 -20 -108 28 -114C68 -118 94 -90 98 -56C84 -72 66 -72 52 -58C50 -40 48 -22 46 -8Z" fill={PAPER.clay} />
      <path d="M-54 -18C-20 -28 24 -28 54 -16C66 -8 64 12 52 14C20 4 -20 4 -50 12C-66 10 -66 -10 -54 -18Z" fill={PAPER.snow} />
      <circle cx="98" cy="-46" r="17" fill={PAPER.snow} />
    </svg>
  );
}

/* The fir of the film: four tiers with snow on their shoulders, 440 tall at scale 1. */
const TIERS = [[-40, -205, 142], [-125, -285, 116], [-215, -365, 90], [-300, -440, 62]].map(([low, high, half]) => {
  const tall = high - low;
  const x = (k: number) => (half * k).toFixed(1);
  const y = (k: number) => (tall * k).toFixed(1);
  return {
    low,
    tier: `M0 ${tall}C${x(0.2)} ${y(0.62)} ${x(0.62)} ${y(0.3)} ${half} 0C${x(0.8)} 14 ${x(0.62)} 13 ${x(0.48)} 3C${x(0.3)} 20 ${x(0.12)} 19 0 6C${x(-0.14)} 21 ${x(-0.3)} 19 ${x(-0.5)} 4C${x(-0.64)} 14 ${x(-0.82)} 13 ${-half} 0C${x(-0.62)} ${y(0.3)} ${x(-0.2)} ${y(0.62)} 0 ${tall}Z`,
    snow: `M0 ${tall}C${x(0.17)} ${y(0.66)} ${x(0.36)} ${y(0.48)} ${x(0.52)} ${y(0.32)}C${x(0.4)} ${y(0.3)} ${x(0.34)} ${y(0.44)} ${x(0.22)} ${y(0.42)}C${x(0.12)} ${y(0.32)} ${x(-0.04)} ${y(0.34)} ${x(-0.1)} ${y(0.44)}C${x(-0.22)} ${y(0.36)} ${x(-0.38)} ${y(0.28)} ${x(-0.52)} ${y(0.32)}C${x(-0.36)} ${y(0.48)} ${x(-0.17)} ${y(0.66)} 0 ${tall}Z`,
  };
});

/* A wood that stands on the upper edge of the parent, tall at the sides and low in the middle.
   clear: the middle part of it, from 0 to 1, that stays free. */
export function Wood({ clear = 0, seed = 7 }: { clear?: number; seed?: number }) {
  const [ref, width] = useWidth();
  if (!useChristmas()) return null;
  const size = Math.min(1, 0.42 + width / 2400);
  const rnd = random(seed);
  const count = Math.round(width / (78 * size));
  const firs = Array.from({ length: count }, (_, i) => {
    const at = (i + 0.2 + rnd() * 0.6) / count;
    const scale = (0.1 + 0.22 * Math.abs(2 * at - 1) ** 1.6 + 0.07 * rnd()) * size;
    return { x: at * width, scale, fill: rnd() < 0.45 ? PAPER.moss : PAPER.pine };
  })
    .filter(({ x }) => Math.abs((2 * x) / width - 1) >= clear)
    .sort((a, b) => b.scale - a.scale);
  return (
    <svg ref={ref} className={styles.wood} aria-hidden="true">
      {firs.map(({ x, scale, fill }) => (
        <g key={x} transform={`translate(${x.toFixed(1)} 180) scale(${scale.toFixed(3)})`}>
          <path d="M-15 -60H15L18 0H-18Z" fill={PAPER.rust} />
          {TIERS.map(({ low, tier, snow }) => (
            <g key={low} transform={`translate(0 ${low})`}>
              <path d={tier} fill={fill} />
              <path d={snow} fill={PAPER.snow} />
            </g>
          ))}
        </g>
      ))}
    </svg>
  );
}

/* Anything that moves for longer than a few seconds needs a way to stop it. */
export function SnowSwitch() {
  const christmas = useChristmas();
  const party = useNewYear() > 0;
  const [snowing, setSnowing] = useSnowing();
  if (!christmas) return null;
  const label = snowing ? `Stop the snow${party ? " and fireworks" : ""}` : "Let it snow";
  return (
    <button type="button" className={styles.switch} onClick={() => setSnowing(!snowing)} aria-label={label} title={label}>
      <svg width="20" height="20" viewBox="-12 -12 24 24" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" aria-hidden="true">
        {[0, 60, 120, 180, 240, 300].map((a) => (
          <path key={a} d="M0 0V-10M-3 -8.5L0 -6L3 -8.5" transform={`rotate(${a})`} />
        ))}
        {!snowing && <path d="M-10 10L10 -10" stroke={PAPER.clay} strokeWidth="2.6" />}
      </svg>
    </button>
  );
}
