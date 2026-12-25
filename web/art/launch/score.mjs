/* The music and sounds of the launch film, synthesised from nothing: no samples and
   no licences. Usage: node score.mjs out.wav [--tall] [--christmas] */
import { writeFileSync } from "node:fs";
import "./cues.js";

const C = globalThis.CUES;
const SR = 48000;
const TEMPO = process.argv.includes("--tall") ? C.TALL_TEMPO : 1; // cues move, instruments keep their sound
const CHRISTMAS = process.argv.includes("--christmas");
const LENGTH = Math.ceil(C.END * TEMPO * SR);
const BEAT = C.BAR / 4;
const TAU = Math.PI * 2;
const hz = (midi) => 440 * 2 ** ((midi - 69) / 12);
let state = 2200;
const rnd = () => (state = (state * 1664525 + 1013904223) % 4294967296) / 4294967296;
const noise = () => rnd() * 2 - 1;

/* A bus holds a dry and a reverberated part. */
const bus = () => ({ dry: [new Float32Array(LENGTH), new Float32Array(LENGTH)], wet: [new Float32Array(LENGTH), new Float32Array(LENGTH)] });
const before = bus(); // everything the power cut silences
const after = bus();
const at = (t) => (t < C.cut ? before : after);
/* Writes one voice: sample(i) for n samples from t, panned, with some of it sent to the room. */
function voice(b, t, n, pan, send, sample) {
  const start = Math.round(t * TEMPO * SR);
  const l = Math.cos(((pan + 1) * Math.PI) / 4) * Math.SQRT2;
  const r = Math.sin(((pan + 1) * Math.PI) / 4) * Math.SQRT2;
  for (let i = 0; i < n && start + i < LENGTH; i++) {
    const v = sample(i);
    if (start + i < 0) continue;
    b.dry[0][start + i] += v * l;
    b.dry[1][start + i] += v * r;
    b.wet[0][start + i] += v * l * send;
    b.wet[1][start + i] += v * r * send;
  }
}
/* sin(w i + phase) without calling sin for every sample */
function osc(f, phase = 0) {
  const w = (TAU * f) / SR;
  const k = 2 * Math.cos(w);
  let a = Math.sin(phase - 2 * w);
  let b = Math.sin(phase - w);
  return () => {
    const c = k * b - a;
    a = b;
    return (b = c);
  };
}

/* ---- instruments ---- */
/* A piano with felt between hammers and strings. */
function piano(midi, t, vel = 0.5, dur = 3, send = 0.42) {
  const f = hz(midi);
  const n = Math.round((dur + 0.9) * SR);
  const out = new Float32Array(n);
  const partials = Math.min(14, Math.floor(8500 / f));
  const B = 0.00032 * (f / 261) ** 1.1;
  const slow = 3.4 * (261 / f) ** 0.55;
  for (let k = 1; k <= partials; k++) {
    const amp = k ** -1.15 * Math.exp(-(k - 1) * (0.52 - 0.34 * vel)) * (0.35 + 0.65 * Math.abs(Math.sin((Math.PI * k) / 7.6)));
    const fk = k * f * Math.sqrt(1 + B * k * k);
    const tau = slow / (1 + 0.32 * (k - 1));
    const [o1, o2] = [osc(fk * 1.00022, rnd() * 0.5), osc(fk * 0.99981, rnd() * 0.5)];
    const [d1, d2] = [Math.exp(-1 / (tau * 0.32 * SR)), Math.exp(-1 / (tau * SR))];
    let [e1, e2] = [amp * 0.62, amp * 0.38];
    for (let i = 0; i < n; i++) {
      out[i] += (e1 + e2) * (o1() + o2()) * 0.5;
      e1 *= d1;
      e2 *= d2;
    }
  }
  let low = 0;
  const hold = dur * SR;
  const soft = (0.011 - 0.006 * vel) * SR;
  voice(at(t), t, n, Math.max(-0.45, Math.min(0.45, (midi - 64) / 44)), send, (i) => {
    low += 0.11 * (noise() - low);
    const felt = low * Math.exp(-i / (0.014 * SR)) * 0.22;
    const attack = i < soft ? 0.5 - 0.5 * Math.cos((Math.PI * i) / soft) : 1;
    const damper = i > hold ? Math.exp(-(i - hold) / (0.2 * SR)) : 1;
    return (out[i] * attack + felt) * damper * vel * 0.21;
  });
}
/* Bowed, wide and slow. swell: from silence to full over the whole note. */
function pad(notes, t, dur, amp = 0.5, { swell = false, bright = 0.5, attack = 1.3, release = 2.0 } = {}) {
  dur *= TEMPO;
  for (const midi of notes)
    for (const [cents, pan] of [[-6, -0.8], [1, 0], [7, 0.8]]) {
      const f = hz(midi) * 2 ** (cents / 1200);
      const n = Math.round((dur + release) * SR);
      const parts = Array.from({ length: Math.min(9, Math.floor(6000 / f)) }, (_, k) => [osc(f * (k + 1), rnd() * TAU), (k + 1) ** -(2.5 - bright)]);
      const wobble = osc(0.13 + rnd() * 0.12, rnd() * TAU);
      const peak = ((amp * 0.034) / Math.sqrt(notes.length / 4)) * (midi < 48 ? 0.6 : 1);
      voice(at(t), t, n, pan, 0.55, (i) => {
        const s = i / SR;
        const env = swell ? Math.min(1, s / dur) ** 2.4 : s < attack ? 0.5 - 0.5 * Math.cos((Math.PI * s) / attack) : 1;
        const end = s > dur ? 0.5 + 0.5 * Math.cos((Math.PI * (s - dur)) / release) : 1;
        let v = 0;
        for (const [o, a] of parts) v += o() * a;
        return v * env * end * peak * (1 + 0.16 * wobble());
      });
    }
}
function bass(midi, t, dur, amp = 0.5) {
  dur *= TEMPO;
  const f = hz(midi);
  const [a, b, c] = [osc(f), osc(f * 2), osc(f * 3)];
  voice(at(t), t, Math.round((dur + 0.4) * SR), 0, 0.06, (i) => {
    const s = i / SR;
    const env = Math.min(1, s / 0.03) * (0.55 + 0.45 * Math.exp(-s / 0.7)) * (s > dur ? Math.exp(-(s - dur) / 0.1) : 1);
    return (a() + 0.42 * b() + 0.16 * c() * Math.exp(-s / 0.4)) * env * amp * 0.19;
  });
}
/* A soft mallet, for the pulse and for everything that lands. */
function mallet(midi, t, vel = 0.4, pan = 0, send = 0.4) {
  const f = hz(midi);
  const [a, b, c] = [osc(f), osc(f * 3.98), osc(f * 9.4)];
  const tau = 0.34 * (440 / f) ** 0.4;
  voice(at(t), t, Math.round(1.4 * SR), pan, send, (i) => {
    const s = i / SR;
    return (a() * Math.exp(-s / tau) + 0.2 * b() * Math.exp(-s / 0.07) + 0.05 * c() * Math.exp(-s / 0.02)) * Math.min(1, s / 0.003) * vel * 0.17;
  });
}
function kick(t, amp = 0.5) {
  let phase = 0;
  voice(at(t), t, Math.round(0.4 * SR), 0, 0.05, (i) => {
    const s = i / SR;
    phase += (TAU * (46 + 66 * Math.exp(-s / 0.028))) / SR;
    return Math.sin(phase) * Math.exp(-s / 0.12) * Math.min(1, s / 0.002) * amp * 0.42;
  });
}
function shaker(t, amp = 0.3, pan = 0.25) {
  let [p, q] = [0, 0];
  voice(at(t), t, Math.round(0.12 * SR), pan, 0.15, (i) => {
    const s = i / SR;
    const x = noise();
    p += 0.55 * (x - p);
    q = x - p;
    return q * Math.min(1, s / 0.012) * Math.exp(-s / 0.028) * amp * 0.085;
  });
}

/* ---- sounds of the picture ---- */
function key(t, amp = 1, send = 0.12) {
  let [p, q] = [0, 0];
  const pitch = 165 + rnd() * 40;
  const thock = osc(pitch, 1);
  const level = amp * (0.5 + rnd() * 0.35);
  voice(at(t), t, Math.round(0.09 * SR), (rnd() - 0.5) * 0.24, send, (i) => {
    const s = i / SR;
    const x = noise();
    p += 0.42 * (x - p);
    q += 0.12 * (p - q);
    return ((p - q) * Math.exp(-s / 0.0045) * 0.3 + thock() * Math.exp(-s / 0.016) * 0.1) * level * 0.5;
  });
}
/* A sheet of paper drawn across another. */
function sheet(t, dur, amp = 0.5, from = -0.7, to = 0.7) {
  dur *= TEMPO;
  for (const side of [-1, 1]) {
    let [p, q, r] = [0, 0, 0];
    voice(at(t), t, Math.round(dur * SR), side * 0.7, 0.3, (i) => {
      const x = i / (dur * SR);
      const env = Math.sin(Math.PI * x ** 0.7) ** 2;
      const c = 0.05 + 0.2 * Math.sin(Math.PI * x);
      p += c * (noise() - p);
      q += c * (p - q);
      r += 0.012 * (q - r);
      const pan = 0.6 + 0.4 * side * (from + (to - from) * x);
      return (q - r) * env * amp * pan * 0.42;
    });
  }
}
function chirp(t, f, pan) {
  for (const [d, k] of [[0, 1], [0.11, 1.18], [0.19, 0.94]]) {
    let phase = 0;
    voice(at(t), t + d, Math.round(0.07 * SR), pan, 0.5, (i) => {
      const x = i / (0.07 * SR);
      phase += (TAU * f * k * (1 + 0.24 * Math.sin(Math.PI * x))) / SR;
      return Math.sin(phase) * Math.sin(Math.PI * x) ** 2 * 0.03;
    });
  }
}
function powerCut(t) {
  let phase = 0;
  let whine = 0;
  let p = 0;
  voice(after, t, Math.round(2.4 * SR), 0, 0.5, (i) => {
    const s = i / SR;
    phase += (TAU * (32 + 60 * Math.exp(-s / 0.05))) / SR;
    whine += (TAU * (38 + 190 * Math.exp(-s / 0.42))) / SR;
    p += 0.2 * (noise() - p);
    return (
      Math.sin(phase) * Math.exp(-s / 0.34) * 0.62 +
      p * Math.exp(-s / 0.011) * 0.75 +
      (Math.sin(whine) + 0.4 * Math.sin(2 * whine)) * Math.exp(-s / 0.45) * 0.09
    ) * Math.min(1, s / 0.0015);
  });
}

/* ---- the piece, in D ---- */
const bar = (n, beat = 0) => n * C.BAR + beat * BEAT;
const CHORDS = {
  D: { low: 38, notes: [50, 57, 62, 66] },
  "D/F#": { low: 42, notes: [54, 57, 62, 69] },
  Bm: { low: 35, notes: [54, 57, 62, 66] },
  G: { low: 43, notes: [55, 59, 62, 66] },
  Em: { low: 40, notes: [55, 59, 62, 66] },
  Asus: { low: 45, notes: [52, 57, 62, 64] },
  A: { low: 45, notes: [52, 57, 61, 64] },
};
/* [chord, bar, beats] from the title to the end */
const HARMONY = [
  ["D", 6, 4], ["Bm", 7, 4], ["G", 8, 4], ["Asus", 9, 2], ["A", 9.5, 2], ["D", 10, 4], ["Bm", 11, 4], ["G", 12, 4], ["Asus", 13, 2], ["A", 13.5, 2],
  ["D/F#", 14, 4], ["G", 15, 4], ["Em", 16, 2], ["Asus", 16.5, 2], ["D", 17, 4], ["G", 18, 4], ["D", 19, 4],
];

/* 1. a promise */
pad([38, 45, 50, 57], 0.1, bar(3) - 0.1, 0.55, { bright: 0.2, attack: 2.6 });
C.setKeys.forEach((t) => key(t));
key(C.ok - 0.16, 1.5);
[38, 50, 57, 66, 69].forEach((m, i) => piano(m, C.ok + i * 0.014, i > 2 ? 0.5 : 0.42, 4.4));
piano(76, bar(1, 1.5), 0.34, 2.4);
piano(74, bar(1, 2.5), 0.36, 2.2);
piano(69, bar(1, 3.5), 0.3, 2);
pad([43, 55, 59, 66], bar(2) - 0.3, C.BAR + 0.3, 0.6, { bright: 0.35, attack: 0.9 });
[31, 43, 55, 62, 66, 71].forEach((m, i) => piano(m, bar(2) + i * 0.016, i > 3 ? 0.56 : 0.46, 3.4));
piano(74, bar(2, 1), 0.44, 2.4);
piano(76, bar(2, 2), 0.42, 2);
piano(78, bar(2, 3), 0.5, 1.6); // left hanging

/* 2. the dark */
powerCut(C.cut);
pad([33, 45], C.dark + 0.2, C.flood - C.dark, 0.42, { bright: 0, attack: 2.4, release: 2.6 });
C.getKeys.forEach((t) => key(t, 0.85, 0.5));
key(C.paid - 0.16, 1.2, 0.5);
piano(69, C.paid, 0.42, 3, 0.8);
piano(74, C.paid + 0.02, 0.46, 3, 0.8);
piano(78, bar(5), 0.5, 2.8, 0.7);

/* paper, light */
pad([45, 52, 57, 62, 64, 67], C.flood - 0.4, C.title - C.flood + 0.4, 1.25, { swell: true, bright: 0.95, release: 0.5 });
sheet(C.flood, 1.5, 0.75);
sheet(C.flood + 0.5, 1.5, 0.75, 0.7, -0.7);
sheet(C.flood + 1.0, 1.8, 0.9);
[57, 62, 64, 67, 69, 71, 74, 76, 78, 79, 81, 83].forEach((m, i) => piano(m, C.title - (12 - i) * BEAT / 4, 0.2 + i * 0.024, 0.8, 0.6));

/* 3. from the title on */
for (const [name, n, beats] of HARMONY) {
  const { low, notes } = CHORDS[name];
  const t = bar(n);
  const dur = beats * BEAT;
  const loud = n === 6 || n === 17;
  const quiet = n >= 7 && n < 10;
  pad([low, ...notes], t - 0.12, dur, loud ? 1.05 : quiet ? 0.6 : 0.78, { bright: loud ? 0.75 : 0.5, attack: loud ? 0.25 : 0.7, release: n === 19 ? 3 : 1.3 });
  bass(low - (low > 40 ? 12 : 0), t, dur - 0.05, loud ? 0.95 : quiet ? 0.5 : 0.75);
  notes.forEach((m, i) => piano(m, t + i * 0.012, loud ? 0.56 : 0.36, dur + 0.5));
  if (loud) [26, 74].forEach((m) => piano(m, t, 0.6, 5));
}
/* [bar, beat, note, loudness, beats] */
const MELODY = [
  [6, 0, 78, 0.68, 1.5], [6, 1.5, 76, 0.5, 0.5], [6, 2, 74, 0.56, 1], [6, 3, 69, 0.46, 1],
  [7, 0, 71, 0.52, 1.5], [7, 1.5, 74, 0.46, 0.5], [7, 2, 73, 0.46, 1], [7, 3, 69, 0.4, 1],
  [8, 0, 71, 0.42, 2], [8, 2, 66, 0.36, 2], [9, 0, 64, 0.38, 2], [9, 2, 69, 0.36, 2],
  [10, 0, 78, 0.56, 1.5], [10, 1.5, 76, 0.44, 0.5], [10, 2, 74, 0.5, 1], [10, 3, 81, 0.46, 1],
  [11, 0, 78, 0.54, 1.5], [11, 1.5, 76, 0.42, 0.5], [11, 2, 74, 0.46, 1], [11, 3, 73, 0.42, 1],
  [12, 0, 71, 0.56, 1], [12, 1, 74, 0.5, 1], [12, 2, 78, 0.56, 1.5], [12, 3.5, 76, 0.44, 0.5],
  [13, 0, 76, 0.54, 2], [13, 2, 73, 0.46, 1], [13, 3, 76, 0.46, 1],
  [14, 0, 81, 0.6, 1.5], [14, 1.5, 78, 0.48, 0.5], [14, 2, 76, 0.5, 1], [14, 3, 74, 0.46, 1],
  [15, 0, 78, 0.58, 1.5], [15, 1.5, 74, 0.46, 0.5], [15, 2, 71, 0.5, 1], [15, 3, 74, 0.46, 1],
  [16, 0, 76, 0.54, 2], [16, 2, 76, 0.42, 1], [16, 3, 73, 0.46, 1],
  [17, 0, 78, 0.68, 1.5], [17, 1.5, 76, 0.5, 0.5], [17, 2, 74, 0.56, 1], [17, 3, 69, 0.46, 1],
  [18, 0, 71, 0.5, 1.5], [18, 1.5, 74, 0.44, 0.5], [18, 2, 78, 0.46, 2],
  [19, 0, 74, 0.5, 5], [19, 1, 81, 0.34, 4], [19, 2, 88, 0.24, 3],
];
for (const [n, beat, m, vel, beats] of MELODY) if (!CHRISTMAS || n < 17 || n > 18) piano(m, bar(n, beat), vel, beats * BEAT + 0.7, 0.5);

/* the pulse: it starts with the log and stops for the seed */
const PATTERN = [0, 2, 1, 3, 2, 4, 3, 1];
for (const [name, n, beats] of HARMONY) {
  if (n < 8 || n >= 17) continue;
  const tones = CHORDS[name].notes.flatMap((m) => [m + 12]).concat(CHORDS[name].notes[1] + 24);
  for (let i = 0; i < beats * 4; i++) {
    const level = (n < 10 ? 0.17 : n < 12 ? 0.24 : 0.3) * (i % 4 === 0 ? 1.25 : i % 2 ? 0.72 : 0.95);
    mallet(tones[PATTERN[i % 8]], bar(n) + (i * BEAT) / 4, level, i % 2 ? 0.45 : -0.45, 0.35);
  }
}
for (let n = 10; n < 16.5; n += 0.5) kick(bar(n), n < 12 ? 0.42 : 0.6);
for (let i = 0; i < 4 * 4.5; i++) for (const [off, a] of [[0.5, 0.8], [0.75, 0.4]]) shaker(bar(12, i + off), a * (i < 4 ? 0.7 : 1), i % 2 ? 0.3 : -0.3);
sheet(bar(17) - 1.6, 1.7, 0.6); // the lift into the end card

/* ---- what lands, on its cue ---- */
[74, 76, 78, 81, 83, 86].forEach((m, i) => {
  mallet(m - 12, C.log + i * 0.1 + 0.4, 0.5, -0.1 + i * 0.12);
  mallet(m + 12, C.ack + i * 0.1 + 0.04, 0.34, -0.1 + i * 0.12, 0.6);
});
sheet(C.sync - 0.1, 1.4, 0.55, -0.2, 0.7);
kick(C.sync, 0.4);
for (const t of [C.tree - 0.35, C.numbers - 0.5, C.birds - 0.5, C.copy - 0.5, C.seed - 0.5]) sheet(t, 1.3, 0.62, t === C.copy - 0.5 ? 0.9 : -0.5, t === C.copy - 0.5 ? -0.9 : 0.5);
for (let i = 0; i < 26; i++) mallet([86, 88, 90, 93, 95, 98][Math.floor(rnd() * 6)], C.tree + 3.4 + rnd() * 1.9, 0.07 + rnd() * 0.07, rnd() * 1.2 - 0.3, 0.7); // leaves
[[3100, -0.6], [3500, -0.2], [2800, 0.2], [3800, 0.55]].forEach(([f, pan], i) => chirp(C.birds + 0.95 + i * 0.2, f, pan));
mallet(93, C.copy + 1.75, 0.3, -0.2, 0.8); // glass
mallet(98, C.copy + 1.78, 0.2, -0.2, 0.8);
[[81, 0], [86, 0.2], [90, 0.4]].forEach(([m, d]) => mallet(m, C.split + d, 0.4, 0, 0.7)); // the mark comes apart
[69, 74, 78].forEach((m, i) => mallet(m, C.seed + 1.2 + i * 0.15, 0.4, 0.3, 0.6)); // three leaves

/* ---- Christmas ---- */
/* A strap of small bells, shaken: every bell rings at its own high pitch, a little late. */
function sleigh(t, amp = 0.5, pan = 0.2) {
  const bells = Array.from({ length: 11 }, () => ({ o: osc(3100 + rnd() * 6400, rnd() * TAU), late: rnd() * 0.022 * SR, tau: 0.045 + rnd() * 0.12, a: 0.4 + rnd() * 0.6 }));
  let p = 0;
  voice(at(t), t, Math.round(0.6 * SR), pan, 0.3, (i) => {
    const x = noise();
    p += 0.6 * (x - p);
    let v = (x - p) * Math.exp(-i / (0.016 * SR)) * 0.5;
    for (const b of bells) if (i > b.late) v += b.o() * b.a * Math.exp(-(i - b.late) / (b.tau * SR));
    return v * amp * 0.02;
  });
}
/* Struck metal plates, an octave above the piano. */
function celesta(midi, t, vel = 0.5, pan = 0.1) {
  const f = hz(midi);
  const [a, b, c] = [osc(f), osc(f * 2.001), osc(f * 4.02)];
  voice(at(t), t, Math.round(2 * SR), pan, 0.55, (i) => {
    const s = i / SR;
    return (a() * Math.exp(-s / 0.75) + 0.3 * b() * Math.exp(-s / 0.4) + 0.14 * c() * Math.exp(-s / 0.1)) * Math.min(1, s / 0.002) * vel * 0.13;
  });
}
if (CHRISTMAS) {
  for (let i = 0; i < 13 * 8; i++) {
    const n = 6 + i / 8; // in bars; two shakes to the beat
    const level = n < 8 ? 0.8 : n < 10 ? 0.45 : n < 17 ? 0.75 : 0.95;
    sleigh(bar(n), level * (i % 2 ? 0.55 : 1), i % 2 ? 0.35 : 0.1);
  }
  sleigh(bar(19), 1.1);
  /* the refrain of "Jingle Bells" (James Pierpont, 1857) as the logo appears */
  const REFRAIN = [[17, 0, 78, 0.5], [17, 0.5, 78, 0.5], [17, 1, 78, 1], [17, 2, 78, 0.5], [17, 2.5, 78, 0.5], [17, 3, 78, 1], [18, 0, 78, 0.5], [18, 0.5, 81, 0.5], [18, 1, 74, 0.75], [18, 1.75, 76, 0.25], [18, 2, 78, 2]];
  for (const [n, beat, m, beats] of REFRAIN) {
    const strong = beat % 1 === 0;
    piano(m, bar(n, beat), strong ? 0.6 : 0.5, beats * BEAT + 0.5, 0.5);
    celesta(m + 12, bar(n, beat), strong ? 0.6 : 0.48);
  }
  [86, 90, 93, 98].forEach((m, i) => celesta(m, C.title + 0.1 + i * 0.1, 0.4 - i * 0.05, -0.3 + i * 0.2)); // the wood stands up
  [86, 90, 93].forEach((m, i) => celesta(m, C.seed + 1.1 + i * 0.15, 0.4, 0.3)); // and the fir
  celesta(98, C.seed + 1.8, 0.45, 0.3); // its star
  celesta(93, C.hat, 0.4, -0.2);
}

/* ---- the room ---- */
function fft(re, im, inverse) {
  const n = re.length;
  for (let i = 1, j = 0; i < n; i++) {
    let bit = n >> 1;
    for (; j & bit; bit >>= 1) j ^= bit;
    j ^= bit;
    if (i < j) {
      [re[i], re[j]] = [re[j], re[i]];
      [im[i], im[j]] = [im[j], im[i]];
    }
  }
  for (let len = 2; len <= n; len <<= 1) {
    const half = len >> 1;
    const cos = new Float64Array(half);
    const sin = new Float64Array(half);
    for (let k = 0; k < half; k++) {
      cos[k] = Math.cos((TAU * k) / len);
      sin[k] = (inverse ? 1 : -1) * Math.sin((TAU * k) / len);
    }
    for (let i = 0; i < n; i += len)
      for (let k = 0; k < half; k++) {
        const a = i + k;
        const b = a + half;
        const x = re[b] * cos[k] - im[b] * sin[k];
        const y = re[b] * sin[k] + im[b] * cos[k];
        re[b] = re[a] - x;
        im[b] = im[a] - y;
        re[a] += x;
        im[a] += y;
      }
  }
}
/* A hall of 2.8 seconds: noise that dies away, the treble first. */
function hall() {
  const n = Math.round(3.4 * SR);
  const ir = new Float32Array(n);
  let low = 0;
  let energy = 0;
  const gap = Math.round(0.018 * SR);
  for (let i = gap; i < n; i++) {
    const s = (i - gap) / SR;
    low += (0.06 + 0.42 * Math.exp(-s / 0.35)) * (noise() - low);
    ir[i] = low * Math.exp((-6.9 * s) / 2.8) * Math.min(1, s / 0.012);
    energy += ir[i] ** 2;
  }
  return ir.map((v) => v / Math.sqrt(energy));
}
const SIZE = 2 ** Math.ceil(Math.log2(LENGTH + 3.4 * SR));
const irs = [hall(), hall()].map((ir) => {
  const re = new Float64Array(SIZE);
  const im = new Float64Array(SIZE);
  re.set(ir);
  fft(re, im, false);
  return [re, im];
});
function reverberate(x, [hr, hi]) {
  const re = new Float64Array(SIZE);
  const im = new Float64Array(SIZE);
  re.set(x);
  fft(re, im, false);
  for (let i = 0; i < SIZE; i++) [re[i], im[i]] = [re[i] * hr[i] - im[i] * hi[i], re[i] * hi[i] + im[i] * hr[i]];
  fft(re, im, true);
  return re.map((v) => v / SIZE);
}

/* ---- mix ---- */
function shelf(x, f, db, high) {
  const A = 10 ** (db / 40);
  const w = (TAU * f) / SR;
  const c = high ? -Math.cos(w) : Math.cos(w);
  const q = Math.sin(w) * Math.SQRT2 * Math.sqrt(A);
  const sign = high ? -1 : 1;
  const a0 = A + 1 + (A - 1) * c + q;
  const [b0, b1, b2] = [A * (A + 1 - (A - 1) * c + q), sign * 2 * A * (A - 1 - (A + 1) * c), A * (A + 1 - (A - 1) * c - q)].map((v) => v / a0);
  const [a1, a2] = [sign * -2 * (A - 1 + (A + 1) * c), A + 1 + (A - 1) * c - q].map((v) => v / a0);
  let [x1, x2, y1, y2] = [0, 0, 0, 0];
  for (let i = 0; i < x.length; i++) {
    const y = b0 * x[i] + b1 * x1 + b2 * x2 - a1 * y1 - a2 * y2;
    [x2, x1, y2, y1] = [x1, x[i], y1, y];
    x[i] = y;
  }
}
const cut = Math.round(C.cut * TEMPO * SR);
const mix = [0, 1].map((ch) => {
  const b = reverberate(before.wet[ch], irs[ch]);
  const a = reverberate(after.wet[ch], irs[ch]);
  const out = new Float64Array(LENGTH);
  for (let i = 0; i < LENGTH; i++) {
    const power = i < cut ? 1 : Math.max(0, 1 - (i - cut) / (0.012 * SR));
    out[i] = (before.dry[ch][i] + b[i]) * power + after.dry[ch][i] + a[i];
  }
  let [x1, y1] = [0, 0]; // no rumble below 28 Hz
  const k = Math.exp((-TAU * 28) / SR);
  for (let i = 0; i < LENGTH; i++) {
    const x = out[i];
    y1 = k * (y1 + x - x1);
    x1 = x;
    out[i] = y1;
  }
  shelf(out, 80, -3, false);
  shelf(out, 1500, 4.5, true);
  return out;
});
const GAIN = Number(process.env.GAIN ?? 1);
let peak = 0;
const pcm = Buffer.alloc(LENGTH * 4);
for (let i = 0; i < LENGTH; i++)
  for (const ch of [0, 1]) {
    const fade = Math.min(1, (LENGTH - i) / (2.2 * SR));
    const x = mix[ch][i] * GAIN * fade;
    peak = Math.max(peak, Math.abs(x));
    const limited = Math.abs(x) < 0.6 ? x : Math.sign(x) * (0.6 + 0.27 * Math.tanh((Math.abs(x) - 0.6) / 0.27));
    pcm.writeInt16LE(Math.round(limited * 32767 + (Math.random() + Math.random() - 1)), i * 4 + ch * 2);
  }
const head = Buffer.alloc(44);
head.write("RIFF", 0);
head.writeUInt32LE(36 + pcm.length, 4);
head.write("WAVEfmt ", 8);
head.writeUInt32LE(16, 16);
head.writeUInt16LE(1, 20);
head.writeUInt16LE(2, 22);
head.writeUInt32LE(SR, 24);
head.writeUInt32LE(SR * 4, 28);
head.writeUInt16LE(4, 32);
head.writeUInt16LE(16, 34);
head.write("data", 36);
head.writeUInt32LE(pcm.length, 40);
writeFileSync(process.argv[2], Buffer.concat([head, pcm]));
console.log("peak before the limiter", peak.toFixed(2));
