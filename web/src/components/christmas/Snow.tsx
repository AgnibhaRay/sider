"use client";

import React, { useEffect, useRef } from "react";
import { PAPER, random } from "./paper";
import { useChristmas, useNewYear, useSnowing } from "./season";
import styles from "./christmas.module.css";

interface Flake {
  x: number;
  y: number;
  near: number; // 0 far to 1 close: bigger, faster and moved more by scrolling
  size: number;
  kind: number;
  phase: number;
  turn: number;
  /* Speed given by the pointer; it wears off. */
  vx: number;
  vy: number;
}

const SPRITE = 96;

const CONFETTI = [PAPER.clay, PAPER.sand, PAPER.moss];

/* One round flake, three cut ones and strips of confetti, each with the shadow that makes it paper. */
function cutFlakes(snow: string): HTMLCanvasElement[] {
  const sprite = (draw: (g: CanvasRenderingContext2D) => void, color = snow) => {
    const canvas = Object.assign(document.createElement("canvas"), { width: SPRITE, height: SPRITE });
    const g = canvas.getContext("2d")!;
    g.translate(SPRITE / 2, SPRITE / 2);
    Object.assign(g, { fillStyle: color, strokeStyle: color, lineWidth: 6, lineCap: "round" });
    Object.assign(g, { shadowColor: "rgba(20,20,19,.3)", shadowBlur: 4, shadowOffsetY: 2.5 });
    g.beginPath();
    draw(g);
    return canvas;
  };
  const star = (barbs: [at: number, long: number][]) =>
    sprite((g) => {
      for (let i = 0; i < 6; i++) {
        g.rotate(Math.PI / 3);
        g.moveTo(0, 0);
        g.lineTo(0, -34);
        for (const [at, long] of barbs) {
          g.moveTo(-long, -at - long * 0.75);
          g.lineTo(0, -at);
          g.lineTo(long, -at - long * 0.75);
        }
      }
      g.stroke();
    });
  const round = sprite((g) => {
    g.arc(0, 0, 30, 0, 7);
    g.fill();
  });
  const strips = CONFETTI.map((color) => sprite((g) => g.fillRect(-13, -30, 26, 60), color));
  return [round, star([[19, 9]]), star([[12, 7], [23, 8]]), star([[10, 12]]), ...strips];
}

function fall(canvas: HTMLCanvasElement, color: string, confetti: boolean): () => void {
  const g = canvas.getContext("2d");
  if (!g) return () => {};
  const kinds = cutFlakes(color);
  const rnd = random(1225);
  let [width, height, frame, last, scrolled] = [0, 0, 0, 0, window.scrollY];
  let flakes: Flake[] = [];
  const pointer = { x: -999, y: -999, vx: 0, vy: 0 };

  const flake = (i: number): Flake => {
    const near = rnd();
    const cut = i % 4 === 0;
    const strip = confetti && i % 4 === 2;
    const size = cut ? 13 + near * 17 : strip ? 10 + near * 9 : 4 + near * 6;
    const kind = cut ? 1 + ((i / 4) % 3) : strip ? 4 + (((i - 2) / 4) % CONFETTI.length) : 0;
    return { x: rnd() * width, y: rnd() * height, near, size, kind, phase: rnd() * 6.28, turn: rnd() - 0.5, vx: 0, vy: 0 };
  };

  const resize = new ResizeObserver(() => {
    const scale = Math.min(window.devicePixelRatio || 1, 2);
    [width, height] = [canvas.clientWidth, canvas.clientHeight];
    [canvas.width, canvas.height] = [width * scale, height * scale];
    const count = Math.min(160, Math.round((width * height) / 9000));
    flakes = Array.from({ length: count }, (_, i) => flakes[i] ?? flake(i));
  });

  const draw = (now: number) => {
    frame = requestAnimationFrame(draw);
    const dt = Math.min((now - last) / 1000, 0.05); // a tab that was hidden does not jump
    const t = now / 1000;
    last = now;
    const dy = window.scrollY - scrolled;
    scrolled += dy;
    const scale = canvas.width / (width || 1);
    g.setTransform(1, 0, 0, 1, 0, 0);
    g.clearRect(0, 0, canvas.width, canvas.height);
    for (const f of flakes) {
      const reach = Math.hypot(f.x - pointer.x, f.y - pointer.y);
      if (reach < 110) {
        f.vx += pointer.vx * (1 - reach / 110) * 0.5;
        f.vy += pointer.vy * (1 - reach / 110) * 0.5;
      }
      const wear = Math.exp(-2.5 * dt);
      f.vx *= wear;
      f.vy *= wear;
      f.x += (8 + Math.sin(t * (0.5 + f.near * 0.5) + f.phase) * 16 + f.vx) * dt;
      f.y += (26 + f.near * 44 + f.vy) * dt - dy * (0.15 + f.near * 0.35);
      const wrap = (v: number, max: number) => ((((v + 30) % (max + 60)) + max + 60) % (max + 60)) - 30;
      f.x = wrap(f.x, width);
      f.y = wrap(f.y, height);
      const [k, angle] = [(f.size / 60) * scale, f.phase + f.turn * t];
      const [cos, sin] = [k * Math.cos(angle), k * Math.sin(angle)];
      const strip = f.kind > 3;
      const tumble = strip ? Math.cos(t * (1.5 + f.near) + f.phase) : 1;
      /* Fainter behind the column of text, half of which is 340 wide */
      const faint = strip ? 0.3 : 0.5;
      g.globalAlpha = faint + (1 - faint) * Math.max(0, Math.min(1, (Math.abs(f.x - width / 2) - 340) / 80));
      g.setTransform(cos * tumble, sin * tumble, -sin, cos, f.x * scale, f.y * scale);
      g.drawImage(kinds[f.kind], -SPRITE / 2, -SPRITE / 2);
    }
    pointer.vx *= 0.8;
    pointer.vy *= 0.8;
  };

  const blow = (e: PointerEvent) => {
    const box = canvas.getBoundingClientRect();
    const limit = (v: number) => Math.max(-60, Math.min(60, v));
    Object.assign(pointer, { x: e.clientX - box.x, y: e.clientY - box.y, vx: limit(e.movementX * 3), vy: limit(e.movementY * 3) });
  };

  /* Nobody sees the snow of the footer while they read the top. */
  const seen = new IntersectionObserver(([entry]) => {
    cancelAnimationFrame(frame);
    if (!entry.isIntersecting) return;
    last = performance.now();
    scrolled = window.scrollY;
    frame = requestAnimationFrame(draw);
  });

  resize.observe(canvas);
  seen.observe(canvas);
  window.addEventListener("pointermove", blow, { passive: true });
  return () => {
    cancelAnimationFrame(frame);
    resize.disconnect();
    seen.disconnect();
    window.removeEventListener("pointermove", blow);
  };
}

/* Falling snow behind the page, or behind the content of its parent, which is dark.
   At New Year there is confetti in it.
   White flakes would be lost on ivory, so those behind the page have a tint of frost. */
export function Snow({ inside = false }: { inside?: boolean }) {
  const ref = useRef<HTMLCanvasElement>(null);
  const christmas = useChristmas();
  const [snowing] = useSnowing();
  const confetti = useNewYear() > 0;
  const on = christmas && snowing;
  useEffect(() => {
    if (on && ref.current) return fall(ref.current, inside ? PAPER.snow : PAPER.frost, confetti);
  }, [on, inside, confetti]);
  return on ? <canvas ref={ref} className={inside ? styles.snowInside : styles.snow} aria-hidden="true" /> : null;
}
