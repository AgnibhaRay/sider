"use client";

import React from "react";
import { setOff } from "./Fireworks";
import { PAPER } from "./paper";
import { useNewYear, useSecondsLeft } from "./season";
import styles from "./christmas.module.css";

const COLORS = [PAPER.clay, PAPER.sand, PAPER.moss, PAPER.rust];

/* The new year, cut from paper and standing in the snow on the upper edge of the parent. */
export function Numerals() {
  const year = useNewYear();
  const left = useSecondsLeft();
  if (!year) return null;
  return (
    <div className={styles.numerals} aria-hidden="true">
      {[...String(year)].map((digit, i) => (
        /* Another key, so that they jump once more when the year begins */
        <span key={`${i}-${left > 0}`} style={{ color: COLORS[i % COLORS.length], animationDelay: `${0.5 + i * 0.14}s` }}>
          {digit}
        </span>
      ))}
    </div>
  );
}

const two = (n: number) => String(n).padStart(2, "0");

/* Counts down to midnight where the reader is, then wishes them well. */
export function Countdown() {
  const year = useNewYear();
  const left = useSecondsLeft();
  if (!year) return null;
  const text = left ? `${year} in ${Math.floor(left / 3600)}:${two(Math.floor(left / 60) % 60)}:${two(left % 60)}` : `Happy ${year}`;
  return (
    <div className={styles.countdown}>
      <button type="button" onClick={() => setOff(7)} title="Set off fireworks" aria-label={left ? `${year} is close. Set off fireworks` : `Happy ${year}. Set off fireworks`}>
        <svg width="20" height="20" viewBox="-12 -12 24 24" stroke="currentColor" strokeWidth="1.9" strokeLinecap="round" aria-hidden="true">
          {[0, 45, 90, 135, 180, 225, 270, 315].map((a) => (
            <path key={a} d={a % 90 ? "M0 -4.5V-8" : "M0 -4.5V-10.5"} stroke={a % 90 ? PAPER.moss : PAPER.clay} transform={`rotate(${a})`} />
          ))}
        </svg>
        {text}
      </button>
    </div>
  );
}
