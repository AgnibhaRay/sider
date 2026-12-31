"use client";

import React, { useEffect, useRef } from "react";
import { PAPER, random } from "./paper";
import { useNewYear, useSnowing } from "./season";
import styles from "./christmas.module.css";

/* Fireworks cut from paper: a rocket climbs, opens into petals, and they tumble down. */

interface Rocket {
  x: number;
  y: number; // where it opens
  born: number;
  reach: number;
  petals: { angle: number; far: number; size: number; sprite: number; spin: number }[];
}

const CLIMB = 0.8; // seconds
const LIFE = 2.8; // after it has opened
const SPRITE = 72;
const clamp = (v: number) => Math.max(0, Math.min(1, v));

/* For each color a petal that points up and a dot. */
function cut(colors: string[]): HTMLCanvasElement[] {
  return colors.flatMap((color) =>
    ["M0 -30C12 -14 11 16 0 28C-11 16 -12 -14 0 -30Z", "M0 -13A13 13 0 1 0 0.1 -13Z"].map((shape) => {
      const canvas = Object.assign(document.createElement("canvas"), { width: SPRITE, height: SPRITE });
      const g = canvas.getContext("2d")!;
      g.translate(SPRITE / 2, SPRITE / 2);
      Object.assign(g, { fillStyle: color, shadowColor: "rgba(20,20,19,.32)", shadowBlur: 3, shadowOffsetY: 2 });
      g.fill(new Path2D(shape));
      return canvas;
    })
  );
}

const crowd = new Set<(rockets: number) => void>();
/* Sets off a few rockets wherever fireworks can be seen. */
export const setOff = (rockets: number) => crowd.forEach((tell) => tell(rockets));

function show(canvas: HTMLCanvasElement, dark: boolean, byThemselves: boolean): () => void {
  const g = canvas.getContext("2d");
  const parent = canvas.parentElement;
  if (!g || !parent) return () => {};
  const sprites = cut(dark ? [PAPER.sand, PAPER.clay, PAPER.moss, PAPER.sand] : [PAPER.clay, PAPER.sand, PAPER.moss, PAPER.rust]);
  const rnd = random(2027);
  let [width, height, frame, last, t, next, visible] = [0, 0, 0, 0, 0, 0.6, false];
  let rockets: Rocket[] = [];

  /* Where they do not disturb readers: on both sides of the text, and in the footer left of
     the links. Without room for that they go off behind the text, and are faint there. */
  const roomy = () => width > (dark ? 820 : 980);
  const place = () => {
    if (!roomy()) return width * (0.06 + 0.88 * rnd());
    if (dark) return width * (0.15 + 0.16 * rnd());
    return width / 2 + (rnd() < 0.5 ? -1 : 1) * (440 + rnd() * Math.max(0, width / 2 - 530));
  };
  const launch = (x?: number, y?: number, delay = 0) => {
    const small = width < 700;
    const color = 2 * Math.floor(rnd() * 4);
    const other = 2 * Math.floor(rnd() * 4);
    const outer = small ? 14 : 18;
    const ring = (count: number, far: number, size: number, sprite: number) =>
      Array.from({ length: count }, (_, i) => ({ angle: ((i + rnd() * 0.25) / count) * 2 * Math.PI, far: far * (0.92 + rnd() * 0.16), size: size * (0.85 + rnd() * 0.3), sprite, spin: (rnd() - 0.5) * 7 }));
    rockets.push({
      x: x ?? place(),
      y: y ?? height * (dark ? 0.12 + 0.55 * rnd() : 0.1 + 0.5 * rnd()),
      born: t + delay,
      reach: (small ? 50 : 84) + rnd() * (small ? 26 : 52),
      petals: [...ring(outer, 1, 1, color), ...ring(outer - 4, 0.66, 0.72, other), ...ring(7, 0.34, 0.55, color + 1)],
    });
  };

  const paint = (sprite: number, x: number, y: number, angle: number, size: number, flat: number, scale: number) => {
    const [cos, sin] = [Math.cos(angle) * size * scale, Math.sin(angle) * size * scale];
    const free = dark ? (roomy() ? clamp((width * 0.42 - x) / 60) : 0) : clamp((Math.abs(x - width / 2) - 360) / 80);
    g.globalAlpha = 0.3 + (dark ? 0.55 : 0.7) * free;
    g.setTransform(cos * flat, sin * flat, -sin, cos, x * scale, y * scale);
    g.drawImage(sprites[sprite], -SPRITE / 2, -SPRITE / 2);
  };

  const draw = (now: number) => {
    const dt = Math.min((now - last) / 1000, 0.05); // a tab that was hidden does not jump
    last = now;
    t += dt;
    if (byThemselves && t > next) {
      launch();
      const clock = new Date();
      const midnight = clock.getMonth() + clock.getHours() + clock.getMinutes() === 0 && clock.getDate() === 1;
      next = t + (midnight ? 0.18 : (width < 700 ? 2.6 : 1.3) + rnd());
    }
    const scale = canvas.width / (width || 1);
    g.setTransform(1, 0, 0, 1, 0, 0);
    g.clearRect(0, 0, canvas.width, canvas.height);
    rockets = rockets.filter((r) => t - r.born < CLIMB + LIFE);
    for (const r of rockets) {
      const age = t - r.born;
      if (age < 0) continue;
      if (age < CLIMB) {
        /* The rocket and the sparks it leaves behind */
        for (let i = 5; i >= 0; i--) {
          const k = clamp((age - i * 0.045) / CLIMB);
          if (k > 0) paint(r.petals[0].sprite + (i ? 1 : 0), r.x + Math.sin(k * 9 + i) * i * 0.8, height + 20 - (height + 20 - r.y) * (1 - (1 - k) ** 2), 0, i ? 0.24 - i * 0.03 : 0.5, 1, scale);
        }
        continue;
      }
      const s = age - CLIMB;
      const open = 1 - Math.exp(-5 * s);
      const loose = clamp((s - 0.7) / 0.8); // from then on each petal falls by itself
      for (const p of r.petals) {
        const far = r.reach * p.far * open;
        const x = r.x + Math.cos(p.angle) * far + Math.sin(s * 3 + p.angle * 5) * 7 * loose;
        const y = r.y + Math.sin(p.angle) * far + 20 * s * s;
        const size = p.size * (r.reach / 116) * clamp(s * 9) * (1 - clamp((s - 1.5) / (LIFE - 1.5)) ** 2);
        paint(p.sprite, x, y, p.angle + Math.PI / 2 + p.spin * loose * (s - 0.7), size, 1 - loose * (0.5 + 0.5 * Math.cos(s * 6 + p.angle * 3)) * 0.85, scale);
      }
    }
    if (visible && (byThemselves || rockets.length)) frame = requestAnimationFrame(draw);
    else frame = 0;
  };
  const start = () => {
    if (frame || !visible) return;
    last = performance.now();
    frame = requestAnimationFrame(draw);
  };

  const salute = (count: number) => {
    if (!visible) return;
    for (let i = 0; i < count; i++) launch(undefined, undefined, i * 0.16);
    start();
  };
  /* One where the reader clicks, unless they meant a link or selected some text */
  const click = (e: MouseEvent) => {
    if ((e.target as Element).closest("a, button, summary, figure") || getSelection()?.toString()) return;
    const box = canvas.getBoundingClientRect();
    launch(e.clientX - box.x, e.clientY - box.y, -CLIMB * 0.6);
    start();
  };

  const resize = new ResizeObserver(() => {
    const scale = Math.min(window.devicePixelRatio || 1, 2);
    [width, height] = [canvas.clientWidth, canvas.clientHeight];
    [canvas.width, canvas.height] = [width * scale, height * scale];
  });
  const seen = new IntersectionObserver(([entry]) => {
    visible = entry.isIntersecting;
    if (visible && byThemselves) start();
  });
  resize.observe(canvas);
  seen.observe(canvas);
  parent.addEventListener("click", click);
  crowd.add(salute);
  return () => {
    cancelAnimationFrame(frame);
    resize.disconnect();
    seen.disconnect();
    parent.removeEventListener("click", click);
    crowd.delete(salute);
  };
}

/* Behind the content of its parent, which has to be positioned. They go off by themselves
   while it snows. Without snow they wait until somebody sets them off. */
export function Fireworks({ inside = false }: { inside?: boolean }) {
  const ref = useRef<HTMLCanvasElement>(null);
  const party = useNewYear() > 0;
  const [snowing] = useSnowing();
  useEffect(() => {
    if (party && ref.current) return show(ref.current, inside, snowing);
  }, [party, inside, snowing]);
  return party ? <canvas ref={ref} className={inside ? styles.fireworksInside : styles.fireworks} aria-hidden="true" /> : null;
}
