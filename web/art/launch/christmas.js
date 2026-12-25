/* What film.html?christmas adds: snow that falls and settles, firs, lights, hats and
   stars, cut from the same paper. film.js calls these while it builds its scenes, so
   everything here may use its helpers, but only from inside a function. */
const FESTIVE = ["clay", "sand", "moss", "ivory"];
const ink = (width = 5) => ({ stroke: COLOR.slate, "stroke-width": width, "stroke-linejoin": "round", "stroke-linecap": "round" });
/* Wide SVG layer for cut paper that lies on the picture and throws a shadow. */
function cutout(s) {
  const root = svg("svg", { width: W, height: H, viewBox: `0 0 ${W} ${H}`, fill: "none" }, s.el);
  root.style.filter = "drop-shadow(0 9px 12px rgba(20,20,19,.3))";
  return root;
}

/* ---- falling snow: the flakes follow the film's clock, so they carry on from scene to scene ---- */
let flakes;
function cutFlakes() {
  const sprite = (draw) => {
    const c = Object.assign(document.createElement("canvas"), { width: 160, height: 160 });
    const g = c.getContext("2d");
    g.translate(80, 80);
    Object.assign(g, { fillStyle: "#fffefb", strokeStyle: "#fffefb", lineWidth: 7.5, lineCap: "round", shadowColor: "rgba(20,20,19,.42)", shadowBlur: 13, shadowOffsetY: 6 });
    draw(g);
    return c;
  };
  const star = (arm) => sprite((g) => {
    g.beginPath();
    for (let i = 0; i < 6; i++) {
      g.save();
      g.rotate((i * Math.PI) / 3);
      arm(g);
      g.restore();
    }
    g.stroke();
  });
  const barb = (g, at, long) => (g.moveTo(-long, -at - long * 0.75), g.lineTo(0, -at), g.lineTo(long, -at - long * 0.75));
  const kinds = [
    sprite((g) => (g.beginPath(), g.arc(0, 0, 46, 0, 7), g.fill())),
    star((g) => (g.moveTo(0, 0), g.lineTo(0, -56), barb(g, 32, 15))),
    star((g) => (g.moveTo(0, 0), g.lineTo(0, -54), barb(g, 20, 11), barb(g, 37, 12))),
    star((g) => (g.moveTo(0, 0), g.lineTo(0, -48), g.moveTo(0, -22), g.lineTo(19, -33), g.lineTo(0, -48), g.lineTo(-19, -33), g.lineTo(0, -22))),
  ];
  const rnd = random(1225);
  const all = Array.from({ length: 220 }, (_, i) => {
    const near = rnd();
    const cut = i % 4 === 0;
    return { x: (i * 0.7548777) % 1, y: (i * 0.5698403) % 1, kind: cut ? 1 + (i / 4) % 3 : 0, size: cut ? 26 + near * 42 : 6 + near * 13, speed: (cut ? 62 : 70) + near * 95, sway: 14 + rnd() * 30, rate: 0.5 + rnd() * 0.9, turn: (rnd() - 0.5) * 1.3, phase: rnd() * 6.28 };
  });
  return { kinds, all };
}
/* Where a scene has words, measured once the fonts are there: no flake may disturb them. */
function wordsOf(s) {
  return [...s.el.querySelectorAll(".t")].map((el) => {
    const range = document.createRange();
    range.selectNodeContents(el);
    const b = range.getBoundingClientRect();
    const width = el.dataset.full ? el.dataset.full.length * 0.58 * parseFloat(el.style.fontSize) : b.width; // typed later
    return [b.x, b.y, b.x + width, b.y + b.height];
  });
}
/* Behind everything else in the scene. floor: where it lands, if there is a ground.
   words: boxes to keep free, if the scene moves its text about. also: more of them. */
function snow(s, { amount = 90, start = s.from, fade = 1.2, floor = Infinity, strength = 1, words, also = [] } = {}) {
  let boxes = [];
  const measured = s.ready;
  s.ready = () => {
    measured?.();
    boxes = [...(words ?? wordsOf(s)), ...also];
  };
  flakes ??= cutFlakes();
  const c = Object.assign(document.createElement("canvas"), { width: W, height: H });
  c.style.cssText = "position:absolute;inset:0";
  s.el.prepend(c);
  const g = c.getContext("2d");
  s.parts.push((t) => {
    g.setTransform(1, 0, 0, 1, 0, 0);
    g.clearRect(0, 0, W, H);
    const seen = seg(t, start, fade) * strength;
    if (!seen) return;
    for (const f of flakes.all.slice(0, amount)) {
      const y = ((f.y * (H + 160) + f.speed * t) % (H + 160)) - 80;
      const x = ((f.x * (W + 200) + 14 * t + Math.sin(t * f.rate + f.phase) * f.sway + W + 200) % (W + 200)) - 100;
      const angle = f.phase + f.turn * t;
      const near = Math.min(...boxes.map(([a, b, c, d]) => Math.hypot(Math.max(a - x, x - c, 0), Math.max(b - y, y - d, 0))));
      g.globalAlpha = seen * clamp((floor - y) / 26) * clamp((near - f.size * 0.6) / 40);
      if (!g.globalAlpha) continue;
      const k = f.size / 100;
      g.setTransform(k * Math.cos(angle), k * Math.sin(angle), -k * Math.sin(angle), k * Math.cos(angle), x, y);
      g.drawImage(flakes.kinds[f.kind], -80, -80);
    }
  });
}

/* ---- snow that has settled on an edge from x0 to x1 ---- */
let drifts = 0;
function settled(s, parent, x0, x1, y, { start, dur = 3, height = 24, drip = 9, step = 46, outline = 0 }) {
  const rnd = random(77 + drifts++ * 31);
  const n = Math.max(3, Math.round((x1 - x0) / step));
  const at = (i) => lerp(x0, x1, i / n);
  const tops = Array.from({ length: n + 1 }, (_, i) => (i === 0 || i === n ? 0.12 : 0.62 + 0.38 * rnd()));
  const drips = Array.from({ length: n + 1 }, (_, i) => (i === 0 || i === n ? 0 : rnd()));
  const curve = (points) => points.slice(1).map(([x, v], i) => `Q${points[i][0]} ${points[i][1]} ${(points[i][0] + x) / 2} ${(points[i][1] + v) / 2}`).join("");
  const el = svg("path", { fill: COLOR.ivory, ...(outline ? ink(outline) : {}) }, parent);
  s.parts.push((t) => {
    const p = sine(seg(t, start, dur));
    el.style.visibility = p > 0 ? "visible" : "hidden";
    const upper = tops.map((v, i) => [at(i), y - v * height * p]);
    const lower = drips.map((v, i) => [at(i), y + 3 + v * drip * p]).reverse();
    el.setAttribute("d", `M${x0} ${y}${curve(upper)}L${x1} ${y}${curve(lower)}L${x0} ${y}Z`);
  });
  return el;
}

/* ---- things to put up ---- */
const STAR = Array.from({ length: 10 }, (_, i) => {
  const [r, a] = [i % 2 ? 20 : 46, (i * Math.PI) / 5 - Math.PI / 2];
  return `${i ? "L" : "M"}${(r * Math.cos(a)).toFixed(1)} ${(r * Math.sin(a)).toFixed(1)}`;
}).join("") + "Z";
/* Light around a lamp, breathing at its own pace. */
function glow(s, parent, x, y, r, color, i, start) {
  const id = `glow-${color}`;
  if (!document.getElementById(id)) {
    const defs = svg("defs", {}, svg("svg", { width: 0, height: 0, style: "position:absolute" }, stage));
    const g = svg("radialGradient", { id }, defs);
    svg("stop", { offset: 0.1, "stop-color": color === "ivory" ? "#fff3cf" : COLOR[color], "stop-opacity": 0.75 }, g);
    svg("stop", { offset: 1, "stop-color": color === "ivory" ? "#fff3cf" : COLOR[color], "stop-opacity": 0 }, g);
  }
  const el = svg("circle", { cx: x, cy: y, r, fill: `url(#${id})` }, parent);
  s.parts.push((t) => el.setAttribute("opacity", seg(t, start, 0.4) * (0.5 + 0.5 * Math.sin(t * 3.1 + i * 2.4)) ** 1.5));
}
function star(s, parent, x, y, scale, start) {
  const g = svg("g", {}, parent);
  glow(s, g, 0, 0, 120, "sand", 0, start + 0.3);
  svg("path", { d: STAR, fill: COLOR.sand, ...ink(4.5) }, g);
  pop(s, g, x, y, start, { dur: 0.7, scale, extra: (t) => ` rotate(${Math.sin(t * 1.7) * 5})` });
}
/* A string of lamps along a path. skip: stretches of x that stay free. */
function lights(s, parent, d, { start, gap = 92, skip = [], wire = 4, scale = 1 }) {
  const path = wire ? line(s, parent, d, { width: wire, start, dur: 1.1 }) : svg("path", { d }, parent);
  const length = path.getTotalLength();
  for (let i = 0, at = gap / 2; at < length; i++, at += gap) {
    const { x, y } = path.getPointAtLength(at);
    if (skip.some(([a, b]) => x > a && x < b)) continue;
    const color = FESTIVE[i % 4];
    const g = svg("g", {}, parent);
    glow(s, g, 0, 27, 62, color, i, start + 0.8);
    svg("path", { d: "M0 6C16 15 17 38 0 48C-17 38 -16 15 0 6Z", fill: COLOR[color], ...ink(3.5) }, g);
    svg("path", { d: "M-6 -1H6V9H-6Z", fill: COLOR.slate, ...ink(2) }, g);
    pop(s, g, x, y, start + 0.25 + (at / length) * 0.9, { dur: 0.45, scale, extra: (t) => ` rotate(${Math.sin(t * 1.6 + i) * 6})` });
  }
}
/* A fir of four tiers that stands up from its foot; 440 units tall at scale 1. */
function fir(s, parent, x, y, scale, { start, end = Infinity, fill = COLOR.moss, lines = 0, trunk = true, tiers = 4 }) {
  const g = svg("g", {}, parent);
  const edge = lines ? ink(lines) : {};
  if (trunk) {
    const foot = svg("path", { d: "M-15 -60H15L18 0H-18Z", fill: COLOR.rust, ...edge }, g);
    pop(s, foot, 0, 0, start, { dur: 0.4 });
  }
  for (const [i, [low, high, half]] of [[-40, -205, 142], [-125, -285, 116], [-215, -365, 90], [-300, -440, 62]].slice(4 - tiers).entries()) {
    const tier = svg("g", {}, g);
    const tall = high - low;
    svg("path", { d: `M0 ${tall}C${half * 0.2} ${tall * 0.62} ${half * 0.62} ${tall * 0.3} ${half} 0C${half * 0.8} 14 ${half * 0.62} 13 ${half * 0.48} 3C${half * 0.3} 20 ${half * 0.12} 19 0 6C${-half * 0.14} 21 ${-half * 0.3} 19 ${-half * 0.5} 4C${-half * 0.64} 14 ${-half * 0.82} 13 ${-half} 0C${-half * 0.62} ${tall * 0.3} ${-half * 0.2} ${tall * 0.62} 0 ${tall}Z`, fill, ...edge }, tier);
    /* snow on the tip and the shoulders */
    svg("path", { d: `M0 ${tall}C${half * 0.17} ${tall * 0.66} ${half * 0.36} ${tall * 0.48} ${half * 0.52} ${tall * 0.32}C${half * 0.4} ${tall * 0.3} ${half * 0.34} ${tall * 0.44} ${half * 0.22} ${tall * 0.42}C${half * 0.12} ${tall * 0.32} ${-half * 0.04} ${tall * 0.34} ${-half * 0.1} ${tall * 0.44}C${-half * 0.22} ${tall * 0.36} ${-half * 0.38} ${tall * 0.28} ${-half * 0.52} ${tall * 0.32}C${-half * 0.36} ${tall * 0.48} ${-half * 0.17} ${tall * 0.66} 0 ${tall}Z`, fill: COLOR.ivory }, tier);
    pop(s, tier, 0, low, start + 0.12 + i * 0.15, { dur: 0.6 });
  }
  s.parts.push((t) => g.setAttribute("transform", `translate(${x} ${y + inout(seg(t, end, 0.8)) * 560 * scale}) scale(${scale}) rotate(${Math.sin(t * 1.1 + x) * 0.8})`));
}
/* A wood in both lower corners; size: how tall it stands. */
function wood(s, { start, end, size = 1 }) {
  const layer = cutout(s);
  const FIRS = pick(
    [[254, 0.74, "moss"], [104, 1.06, "pine"], [390, 0.5, "pine"], [1684, 0.72, "moss"], [1830, 1.1, "pine"], [1550, 0.48, "pine"]],
    [[254, 1, "moss"], [84, 1.32, "pine"], [438, 0.67, "pine"], [848, 0.95, "moss"], [1010, 1.38, "pine"], [668, 0.6, "moss"]],
  );
  FIRS.forEach(([x, k, color], i) => fir(s, layer, x, H + 20 + 40 * k, k * size, { start: start + (i % 3) * 0.16, end, fill: COLOR[color], trunk: false }));
}
/* On a foot and with snow in it, the bell jar of the backup is a snow globe. */
function globe(s, jar, start) {
  const clip = svg("clipPath", { id: "globe" }, svg("defs", {}, jar));
  svg("path", { d: "M563 890V740C563 603 923 603 923 740V890Z" }, clip);
  const inside = svg("g", { "clip-path": "url(#globe)" }, jar);
  settled(s, inside, 548, 938, 892, { start, dur: 1, height: 30, drip: 0, step: 60 });
  const rnd = random(24);
  for (let i = 0; i < 52; i++) {
    const f = svg("circle", { r: 2.6 + rnd() * 3.8, fill: "#fffefb" }, inside);
    const [x, y, v, a] = [570 + rnd() * 346, rnd() * 280, 40 + rnd() * 50, rnd() * 6.28];
    s.parts.push((t) => {
      f.setAttribute("opacity", seg(t, start + 0.3, 0.4));
      f.setAttribute("transform", `translate(${x + Math.sin(t * 1.7 + a) * 22} ${612 + ((y + v * t) % 280)})`);
    });
  }
  const foot = svg("path", { d: "M-196 0H196L218 44H-218Z", fill: COLOR.clay, ...ink(5) }, jar);
  pop(s, foot, 743, 896, start + 0.05, { dur: 0.5 });
}
/* A hat whose brim sits around (0, 0), 110 wide; the tip falls to the right. */
function hat(parent, color = COLOR.clay, width = 5) {
  const g = svg("g", {}, parent);
  svg("path", { d: "M-46 -8C-46 -62 -20 -108 28 -114C68 -118 94 -90 98 -56C84 -72 66 -72 52 -58C50 -40 48 -22 46 -8Z", fill: color, ...ink(width) }, g);
  svg("path", { d: "M-54 -18C-20 -28 24 -28 54 -16C66 -8 64 12 52 14C20 4 -20 4 -50 12C-66 10 -66 -10 -54 -18Z", fill: COLOR.ivory, ...ink(width) }, g);
  svg("circle", { cx: 98, cy: -46, r: 17, fill: COLOR.ivory, ...ink(width) }, g);
  return g;
}
/* The hook of a bauble, for a circle of radius r. */
const hook = (parent, r, width = 4) => svg("path", { d: `M-6 ${-r + 1}V${-r - 6}H6V${-r + 1}M0 ${-r - 6}C-8 ${-r - 12} -5 ${-r - 19} 0 ${-r - 19}S8 ${-r - 12} 0 ${-r - 6}`, fill: "none", ...ink(width) }, parent);
