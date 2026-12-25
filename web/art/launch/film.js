/* The launch film as a function of time: seek(t) draws the frame at t seconds.
   Numbers and claims come from src/data/benchmarks.ts and the README; the terminal
   text is what redis-cli printed when a server was killed and started again. */
const C = globalThis.CUES;
/* W, H, TALL, CHRISTMAS and COLOR come from film.html. Every scene has its own layout for
   each format. The lines marked with if (CHRISTMAS) call christmas.js. */
const pick = (wide, tall) => (TALL ? tall : wide);
const EDGE = pick(160, 90);
const PROMPT = pick({ x: 510, y: 440 }, { x: 102, y: 850 });
const stage = document.getElementById("stage");
const canvas = document.getElementById("paper");

/* ---- time ---- */
const clamp = (x) => Math.min(1, Math.max(0, x));
const seg = (t, a, d) => clamp((t - a) / d);
const out = (x) => 1 - (1 - x) ** 3;
const outq = (x) => 1 - (1 - x) ** 5;
const sine = (x) => 0.5 - Math.cos(Math.PI * x) / 2;
const inout = (x) => (x < 0.5 ? 4 * x ** 3 : 1 - (-2 * x + 2) ** 3 / 2);
const back = (x) => 1 + 2.2 * (x - 1) ** 3 + 1.2 * (x - 1) ** 2;
const lerp = (a, b, x) => a + (b - a) * x;
function random(seed) {
  let s = seed;
  return () => (s = (s * 1664525 + 1013904223) % 4294967296) / 4294967296;
}

/* ---- pieces ---- */
const scenes = [];
/* A scene is drawn from `from` to `to`; later scenes lie on top. One that came in on
   a sheet of paper needs a ground of the same colour when the next sheet arrives. */
function scene(from, to, background, build, ground) {
  const el = document.createElement("div");
  el.className = "scene";
  el.style.zIndex = scenes.length * 2 + 2;
  if (background) el.style.background = background;
  stage.append(el);
  const parts = [];
  const s = { el, from, to, parts, ground };
  build(s);
  scenes.push(s);
  return s;
}
/* Words that settle in one after another. align: left, center or right of x. */
function text(s, str, { x, y, size, cls = "", start, end = Infinity, stagger = 0.07, align = "left", weight, lead }) {
  const el = document.createElement("div");
  el.className = `t ${cls}`;
  el.style.cssText = `top:${y}px;font-size:${size}px;${align === "center" ? `left:0;width:${W}px;text-align:center` : align === "right" ? `right:${W - x}px;text-align:right` : `left:${x}px`};${weight ? `font-weight:${weight};` : ""}${lead ? `line-height:${lead};` : ""}`;
  for (const [i, line] of str.split("\n").entries()) {
    if (i) el.append(document.createElement("br"));
    for (const [j, word] of line.split(" ").entries()) {
      if (j) el.append(" ");
      const span = document.createElement("span");
      span.textContent = word;
      el.append(span);
    }
  }
  s.el.append(el);
  settle(s, [...el.querySelectorAll("span")], { size, start, end, stagger });
  return el;
}
function settle(s, items, { size, start, end = Infinity, stagger = 0.07 }) {
  s.parts.push((t) => {
    const gone = seg(t, end, 0.45);
    items.forEach((item, i) => {
      const p = outq(seg(t, start + i * stagger, 0.95));
      item.style.opacity = clamp(p * 1.15) * (1 - gone);
      item.style.transform = `translateY(${(1 - p) * size * 0.28 - out(gone) * 14}px)`;
    });
  });
}
/* A centred line that can hold the mark and name of Boxkeel. */
const BOXKEEL = Symbol("Boxkeel");
function lockup(s, items, { y, size, start, end }) {
  const el = document.createElement("div");
  el.className = "t sans lockup";
  el.style.cssText = `left:0;width:${W}px;top:${y}px;font-size:${size}px;gap:${size * 0.3}px`;
  const parts = items.map((item) => {
    const span = document.createElement("span");
    if (item === BOXKEEL) {
      span.className = "pair";
      span.style.gap = `${size * 0.26}px`;
      const mark = svg("svg", { viewBox: "2 2 28 28", width: size * 1.02, height: size * 1.02, fill: "none" }, span);
      svg("rect", { x: 3, y: 3, width: 26, height: 26, fill: "#0a65db", stroke: "#000609", "stroke-width": 2 }, mark);
      svg("circle", { cx: 16, cy: 16, r: 5, fill: "#fff9f0" }, mark);
      const name = document.createElement("b");
      name.className = "name";
      name.textContent = "Boxkeel";
      span.append(name);
    } else span.textContent = item;
    el.append(span);
    return span;
  });
  s.el.append(el);
  settle(s, parts, { size, start, end, stagger: 0.12 });
}
/* A ground line across the whole picture. */
const horizon = (y) => `M-20 ${y + 6}C${W * 0.17} ${y - 8} ${W * 0.4} ${y + 9} ${W * 0.63} ${y}S${W * 0.88} ${y - 7} ${W + 20} ${y + 5}`;
const NS = "http://www.w3.org/2000/svg";
function svg(tag, attrs, parent) {
  const el = document.createElementNS(NS, tag);
  for (const [k, v] of Object.entries(attrs)) el.setAttribute(k, v);
  parent?.append(el);
  return el;
}
/* A drawing whose lines quiver a little, eight times a second, as if redrawn by hand. */
let filters = 0;
function drawing(s) {
  const root = svg("svg", { width: W, height: H, viewBox: `0 0 ${W} ${H}`, fill: "none", "stroke-linecap": "round", "stroke-linejoin": "round" }, s.el);
  const id = `boil${filters++}`;
  const f = svg("filter", { id, x: 0, y: 0, width: W, height: H, filterUnits: "userSpaceOnUse" }, svg("defs", {}, root));
  const noise = svg("feTurbulence", { type: "fractalNoise", baseFrequency: 0.018, numOctaves: 2, seed: 1, result: "n" }, f);
  svg("feDisplacementMap", { in: "SourceGraphic", in2: "n", scale: 6, xChannelSelector: "R", yChannelSelector: "G" }, f);
  const g = svg("g", { filter: `url(#${id})` }, root);
  s.parts.push((t) => noise.setAttribute("seed", 1 + (Math.floor(t * 8) % 5)));
  return g;
}
/* A line that is drawn from its start to its end. */
function line(s, parent, d, { width = 5, color = COLOR.slate, start, dur = 0.8, ease = inout, fill = "none", fillAt = 0.6 }) {
  const el = svg("path", { d, stroke: color, "stroke-width": width, pathLength: 1, "stroke-dasharray": "1 1", fill, "fill-opacity": 0 }, parent);
  s.parts.push((t) => {
    const p = ease(seg(t, start, dur));
    el.style.visibility = p > 0 ? "visible" : "hidden";
    if (p >= 1) el.removeAttribute("stroke-dasharray");
    else el.setAttribute("stroke-dasharray", "1 1");
    el.setAttribute("stroke-dashoffset", 1 - p);
    if (fill !== "none") el.setAttribute("fill-opacity", seg(t, start + dur * fillAt, dur * 0.5));
  });
  return el;
}
/* Pops up at (x, y) around its own origin. */
function pop(s, el, x, y, start, { dur = 0.5, scale = 1, extra } = {}) {
  s.parts.push((t) => {
    const p = seg(t, start, dur);
    const k = p <= 0 ? 0 : Math.max(0, back(p)) * scale;
    el.style.visibility = p > 0 ? "visible" : "hidden";
    el.setAttribute("transform", `translate(${x} ${y}) scale(${k})${extra ? extra(t) : ""}`);
  });
}
function typed(s, { str, keys, x, y, size, cls, until, prompt = "> " }) {
  const el = document.createElement("div");
  el.className = `t mono ${cls}`;
  el.dataset.full = prompt + str;
  el.style.cssText = `left:${x}px;top:${y}px;font-size:${size}px`;
  const p = document.createElement("span");
  p.textContent = prompt;
  p.style.opacity = 0.42;
  const body = document.createElement("span");
  const cursor = document.createElement("i");
  cursor.className = "cursor";
  el.append(p, body, cursor);
  s.el.append(el);
  const last = keys[keys.length - 1];
  s.parts.push((t) => {
    body.textContent = str.slice(0, keys.filter((k) => k <= t).length);
    const busy = t > keys[0] - 0.1 && t < last + 0.25;
    cursor.style.visibility = t < until && (busy || Math.floor((t - last - 0.25) * 2.2) % 2 === 0) ? "visible" : "hidden";
  });
  return el;
}

/* ---- the tree of the landing page (LsmTree.tsx), in the order it grows ---- */
function grow() {
  const rnd = random(22);
  const strokes = [];
  const leaves = [];
  const branch = (x, y, angle, length, width, depth, down) => {
    const bend = (rnd() - 0.5) * 0.7;
    const x2 = x + Math.cos(angle) * length;
    const y2 = y + Math.sin(angle) * length * (down ? 0.72 : 0.86);
    const cx = x + Math.cos(angle + bend) * length * 0.55;
    const cy = y + Math.sin(angle + bend) * length * 0.5;
    strokes.push({ d: `M${x} ${y}Q${cx} ${cy} ${x2} ${y2}`, width, depth, down });
    if (depth === (down ? 5 : 6)) {
      if (!down) leaves.push({ x: x2, y: y2, r: 3.5 + rnd() * 5, filled: rnd() > 0.42, order: rnd() });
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
  branch(600, 372, -Math.PI / 2, 96, 13, 0, false);
  branch(600, 368, Math.PI / 2, 62, 11, 0, true);
  return { strokes, leaves };
}
const TREE = grow();
const CANOPY = "M286 208C262 118 372 62 468 78 520 22 662 14 724 66 836 40 948 116 918 208 934 292 806 330 716 302 640 338 548 336 492 304 392 330 292 294 286 208Z";
function tree(s, parent, { x, y, scale, roots = true, crown = COLOR.ivory, rootsAt, start, dur = 1.6, leavesOver = 1.4, thick = 1 }) {
  const g = svg("g", { transform: `translate(${x} ${y}) scale(${scale})` }, parent);
  if (crown) {
    const blob = svg("path", { d: CANOPY, fill: crown }, g);
    s.parts.push((t) => {
      const p = out(seg(t, start + dur * 0.35, dur * 0.9));
      blob.setAttribute("opacity", clamp(p * 2));
      blob.setAttribute("transform", `translate(600 196) scale(${0.62 + 0.5 * p}) translate(-600 -230)`);
    });
  }
  for (const b of TREE.strokes) {
    if (b.down && !roots) continue;
    const step = dur / 7;
    line(s, g, b.d, { width: Math.max(1.4, b.width) * thick, start: (b.down ? rootsAt ?? start : start) + b.depth * step * 0.92, dur: step * 1.5, ease: (v) => v });
  }
  for (const l of TREE.leaves) {
    const at = start + dur * 0.86 + l.order * leavesOver;
    const color = CHRISTMAS ? FESTIVE[Math.floor(l.order * 97) % 4] : l.filled ? "clay" : "ivory";
    if (CHRISTMAS && l.order > 0.5) glow(s, g, l.x, l.y, l.r * 3.4, color === "moss" ? "sand" : color, l.order * 40, at);
    const c = svg("circle", { r: l.r, fill: COLOR[color], stroke: COLOR.slate, "stroke-width": 1.8 * thick }, g);
    pop(s, c, l.x, l.y, at, { dur: 0.45 });
  }
  if (CHRISTMAS) {
    const top = TREE.leaves.reduce((a, b) => (b.y < a.y ? b : a));
    star(s, g, top.x, top.y - 12, 0.62, start + dur * 0.86 + leavesOver * 0.9);
  }
  return g;
}

/* ---- 1. OK is a promise ---- */
scene(0, C.cut, COLOR.ivory, (s) => {
  const size = 72;
  const big = pick(190, 244);
  const command = typed(s, { str: C.SET, keys: C.setKeys, x: PROMPT.x, y: PROMPT.y, size, cls: "", until: C.ok });
  s.parts.push((t) => (command.style.opacity = 1 - inout(seg(t, 4.5, 0.6))));
  const mono = document.createElement("div");
  mono.className = "t mono clay";
  mono.textContent = "OK";
  mono.style.cssText = `left:0;top:0;font-size:${size}px;transform-origin:0 0`;
  const serif = document.createElement("div");
  serif.className = "t clay";
  serif.textContent = "OK";
  serif.style.cssText = `left:0;top:0;font-size:${big}px;transform-origin:0 0`;
  const rest = document.createElement("div");
  rest.className = "t";
  rest.innerHTML = pick("<span>is</span> <span>a</span> <span>promise.</span>", "<span>is</span> <span>a</span><br><span>promise.</span>");
  rest.style.cssText = `font-size:${big}px;${pick("left:0;top:440px", `left:0;width:${W}px;top:866px;text-align:center`)}`;
  s.el.append(mono, serif, rest);
  const words = [...rest.querySelectorAll("span")];
  const middle = pick(440, 820);
  s.ready = () => {
    s.ok = serif.offsetWidth;
    s.rest = rest.offsetWidth;
  };
  if (CHRISTMAS) snow(s, { amount: 90, start: C.ok, fade: 2.5, words: [pick([350, 450, 1570, 640], [110, 600, 970, 1390])] });
  s.parts.push((t) => {
    const gap = 44;
    const move = inout(seg(t, 4.7, 1.1)); // from the terminal to the middle
    const slide = inout(seg(t, C.promise - 0.25, 0.9)); // and aside for the rest of the sentence
    const alone = W / 2 - s.ok / 2;
    const x = lerp(lerp(PROMPT.x, alone, move), pick(W / 2 - (s.ok + gap + s.rest) / 2, alone), slide);
    const y = lerp(lerp(PROMPT.y + 118, middle, move), pick(middle, 597), slide);
    const k = lerp(size / big, 1, move);
    const swap = seg(t, 4.95, 0.35);
    mono.style.visibility = t >= C.ok ? "visible" : "hidden";
    mono.style.opacity = 1 - swap;
    mono.style.transform = `translate(${x}px, ${y}px) scale(${k * (big / size)})`;
    serif.style.opacity = swap;
    serif.style.transform = `translate(${x}px, ${y}px) scale(${k})`;
    if (!TALL) rest.style.left = `${W / 2 - (s.ok + gap + s.rest) / 2 + s.ok + gap}px`;
    words.forEach((w, i) => {
      const p = outq(seg(t, C.promise + pick(0.1, 0.3) + i * 0.13, 1));
      w.style.opacity = p;
      w.style.transform = `translateY(${(1 - p) * 44}px)`;
    });
  });
});

/* ---- 2. Then the power goes out ---- */
scene(C.cut, C.title, COLOR.slate, (s) => {
  if (CHRISTMAS) snow(s, { amount: 130, start: C.dark - 0.2, fade: 2, strength: 0.85 });
  text(s, pick("Then the power goes out.", "Then the power\ngoes out."), { y: pick(482, 812), size: pick(104, 136), cls: "ivory", align: "center", start: C.dark, end: 4 * C.BAR - 0.6, stagger: 0.09 });
  const again = typed(s, { str: C.GET, keys: C.getKeys, x: PROMPT.x, y: PROMPT.y, size: 72, cls: "ivory", until: C.paid });
  s.parts.push((t) => (again.style.opacity = seg(t, 4 * C.BAR, 0.2)));
  const reply = document.createElement("div");
  reply.className = "t mono clay";
  reply.textContent = "paid";
  reply.style.cssText = `left:${PROMPT.x}px;top:${PROMPT.y + 118}px;font-size:72px`;
  s.el.append(reply);
  s.parts.push((t) => (reply.style.visibility = t >= C.paid ? "visible" : "hidden"));
});

/* ---- 3. Title, on the paper ---- */
scene(C.title - 0.4, C.write + 0.2, null, (s) => {
  const top = pick(306, 690);
  if (CHRISTMAS) {
    snow(s, { amount: 170 });
    wood(s, { start: C.title - 0.1, end: C.titleOut - 0.1 });
  }
  text(s, "Introducing", { y: top, size: pick(76, 84), align: "center", start: C.title - 0.1, end: C.titleOut });
  text(s, "Sider 2.2", { y: top + pick(88, 100), size: pick(224, 244), align: "center", start: C.title + 0.05, end: C.titleOut, stagger: 0.12, lead: 1.02 });
  lockup(s, ["from", BOXKEEL], { y: top + pick(364, 398), size: pick(46, 52), start: C.title + 0.6, end: C.titleOut });
});

/* ---- 4. The path of a write ---- */
scene(C.write - 0.3, C.tree + 1.2, COLOR.ivory, (s) => {
  text(s, pick("Nothing is OK until it is on disk.", "Nothing is OK\nuntil it is\non disk."), { x: EDGE, y: pick(128, 216), size: pick(104, 142), start: C.write - 0.2 });
  const g = drawing(s);
  if (CHRISTMAS) {
    snow(s, { amount: 90, also: [pick([140, 440, 1780, 700], [70, 740, 1010, 1000])] }); // the disk stays free as well
    lights(s, g, pick("M-20 -6C200 74 420 74 640 6C860 74 1080 74 1290 6C1500 74 1720 74 1940 -6", "M-20 40C120 128 330 128 540 52C750 128 960 128 1100 40"), { start: C.write + 0.1 });
  }
  const top = pick(560, 860);
  const w = 100;
  const h = 118;
  const slot = (i) => EDGE + i * w;
  const FIRST = pick(8, 2);
  const NEW = 6;
  const SLOTS = pick(16, 9);
  const right = slot(SLOTS);
  line(s, g, `M${EDGE} ${top + 2}L${right - 2} ${top - 2} ${right} ${top + h} ${EDGE + 2} ${top + h + 2}Z`, { width: 6, start: 24.0, dur: 1.1 });
  for (let i = 1; i < SLOTS; i++) line(s, g, `M${slot(i)} ${top + 3}l${(i % 3) - 1} ${h - 4}`, { width: 3.5, start: 24.3 + i * 0.035, dur: 0.35 });
  /* what was synced before */
  for (let i = 0; i < FIRST; i++) {
    const old = svg("g", {}, g);
    svg("rect", { x: -w / 2 + 4, y: -h / 2 + 5, width: w - 8, height: h - 9, fill: COLOR.slate }, old);
    svg("circle", { r: 17, fill: CHRISTMAS ? COLOR[FESTIVE[(i + 1) % 4]] : [COLOR.sage, COLOR.sand, COLOR.ivory][(i * 2) % 3] }, old);
    s.parts.push((t) => old.setAttribute("opacity", out(seg(t, 24.45 + i * 0.04, 0.5))));
    old.setAttribute("transform", `translate(${slot(i) + w / 2} ${top + h / 2})`);
  }
  /* the new writes */
  const sweep = (t) => lerp(slot(FIRST) - 6, slot(FIRST + NEW) + 4, inout(seg(t, C.sync, 1.15)));
  for (let i = 0; i < NEW; i++) {
    const cx = slot(FIRST + i) + w / 2;
    const cy = top + h / 2;
    const done = svg("rect", { x: slot(FIRST + i) + 4, y: top + 5, width: 0, height: h - 9, fill: COLOR.slate }, g);
    const key = svg("g", {}, g);
    svg("circle", { r: 22, fill: CHRISTMAS && i % 2 ? COLOR.sand : COLOR.clay, stroke: COLOR.slate, "stroke-width": 4.5 }, key);
    if (CHRISTMAS) hook(key, 22);
    s.parts.push((t) => {
      done.setAttribute("width", clamp((sweep(t) - slot(FIRST + i) - 4) / (w - 8)) * (w - 8));
      const fly = out(seg(t, C.queue - 0.35 + i * 0.13, 1.0));
      const drop = seg(t, C.log + i * 0.1, 0.42);
      const land = drop < 1 ? drop * drop : 1;
      const float = Math.sin(t * 2.4 + i * 0.9) * 7 * fly * (1 - drop);
      const x = lerp(cx + 420 - i * 40, cx, fly);
      const y = lerp(lerp(top - 230 - i * 30, top - pick(120, 86), fly) + float, cy, land);
      const squash = Math.sin(clamp((t - C.log - i * 0.1 - 0.42) / 0.22) * Math.PI) * 0.16;
      key.setAttribute("opacity", clamp(fly * 3));
      key.setAttribute("transform", `translate(${x} ${y}) scale(${1 + squash} ${1 - squash})`);
    });
    const ok = svg("text", { fill: COLOR.slate, "font-family": "JetBrains Mono", "font-size": 40, "font-weight": 500, "text-anchor": "middle", x: 0, y: 0 }, g);
    ok.textContent = "OK";
    pop(s, ok, cx, top - 34, C.ack + i * 0.1, { dur: 0.45 });
  }
  const bar = svg("path", { stroke: COLOR.clay, "stroke-width": 9 }, g);
  s.parts.push((t) => {
    const p = seg(t, C.sync, 1.15);
    const x = sweep(t);
    bar.setAttribute("d", `M${x} ${top - 44}V${top + h + 44}`);
    bar.setAttribute("opacity", Math.min(seg(t, C.sync - 0.25, 0.25), 1 - seg(t, C.sync + 1.15, 0.25)));
    bar.style.visibility = p > 0 || t > C.sync - 0.25 ? "visible" : "hidden";
  });
  /* the four steps: side by side, or one below the other */
  const STEPS = [
    ["Queue", "Writers line up, and one\ncommits for the group.", C.queue],
    ["Log", "Each record is appended\nwith a checksum.", C.log],
    ["Sync", "One sync to disk covers\nthe whole group.", C.sync],
    ["OK", "Only now is the write\nacknowledged.", C.ack],
  ];
  STEPS.forEach(([name, body, at], i) => {
    const x = pick(EDGE + i * 408, EDGE);
    const y = pick(790, 1070 + i * 140);
    const rule = document.createElement("div");
    rule.style.cssText = `position:absolute;left:${x}px;top:${y}px;height:4px;background:${COLOR.slate};border-radius:2px`;
    s.el.append(rule);
    s.parts.push((t) => (rule.style.width = `${pick(376, 900) * inout(seg(t, at - 0.1, 0.9))}px`));
    text(s, name, { x, y: y + 22, size: pick(60, 66), start: at });
    text(s, body, { x: pick(x, 440), y: y + pick(102, 22), size: pick(30, 36), cls: "sans muted", start: at + 0.12, stagger: 0.02, lead: pick(1.4, 1.32) });
  });
  s.parts.push((t) => (s.el.style.transform = `translateY(${-160 * inout(seg(t, C.tree - 0.4, 1.4))}px)`));
});

/* ---- 5. The tree ---- */
scene(C.tree, C.numbers + 0.8, null, (s) => {
  const g = drawing(s);
  const [ox, oy, k] = pick([470, 196, 1.32], [-78, 930, 1.03]);
  const ground = 372 * k + oy;
  const X = (x) => ox + x * k;
  const Y = (y) => oy + y * k;
  const soil = svg("path", { fill: COLOR.oat, d: `${horizon(ground)}V${H + 20}H-20Z` }, g);
  s.parts.push((t) => soil.setAttribute("transform", `translate(0 ${(1 - outq(seg(t, C.tree + 0.25, 1.1))) * (H - ground + 60)})`));
  line(s, g, horizon(ground), { width: 5, start: C.tree + 0.8, dur: 0.9 });
  /* sorted tables: many short ones on top, one long one at the bottom */
  const LEVELS = [
    { y: 418, at: 1.2, tables: [[262, 96], [382, 74], [478, 104], [640, 88], [752, 112], [886, 70]] },
    { y: 486, at: 1.55, tables: [[196, 288], [512, 236], [778, 262]] },
    { y: 554, at: 1.9, tables: [[120, 960]] },
  ];
  for (const { y, at, tables } of LEVELS)
    tables.forEach(([x, width], i) => {
      const box = svg("g", {}, g);
      const [a, b, c, d] = [X(x), Y(y), width * k, 42 * k];
      line(s, box, `M${a + 6} ${b + 1}L${a + c - 7} ${b - 2}Q${a + c + 1} ${b} ${a + c} ${b + 9}L${a + c - 2} ${b + d - 8}Q${a + c - 3} ${b + d} ${a + c - 11} ${b + d}L${a + 8} ${b + d + 2}Q${a - 1} ${b + d + 1} ${a} ${b + d - 8}L${a - 1} ${b + 9}Q${a} ${b + 1} ${a + 6} ${b + 1}Z`, {
        width: 4, start: C.tree + at + i * 0.07, dur: 0.55 + width / 1800, fill: COLOR.ivory, fillAt: 0.3,
      });
      const marks = Math.floor(width / 24) - 1;
      for (let j = 0; j < marks; j++) {
        const m = line(s, box, `M${X(x + 24 * (j + 1))} ${b + 11 * k}l${((j % 3) - 1) * 1.3} ${18 * k}`, { width: 2.4, start: C.tree + at + 0.45 + i * 0.07 + j * (0.5 / marks), dur: 0.2 });
        m.setAttribute("opacity", 0.5);
      }
    });
  tree(s, g, { x: ox, y: oy, scale: k, start: C.tree + 1.6, rootsAt: C.tree + 1.5, dur: 2.0, leavesOver: 1.9 });
  if (CHRISTMAS) {
    snow(s, { amount: 120, floor: ground });
    settled(s, g, -30, W + 30, ground + 4, { start: C.tree + 1.5, dur: 4, height: 34, drip: 12, step: 88 });
  }
  text(s, "Room to\noutgrow\nmemory.", { x: pick(140, EDGE), y: pick(150, 216), size: pick(124, 172), start: C.tree + 0.9, stagger: 0.12 });
}, COLOR.sage);

/* ---- 6. The number ---- */
scene(C.numbers - 0.1, C.birds + 0.8, null, (s) => {
  const at = C.numbers + 0.42;
  if (CHRISTMAS) snow(s, { amount: 120, strength: 0.8 });
  text(s, "4.7×", { x: pick(142, 74), y: pick(96, 196), size: pick(400, 500), cls: "ivory", start: at, lead: 1 });
  text(s, "the throughput of Redis on\nmixed traffic, with every write\nsynced before the reply.", { x: pick(1010, EDGE), y: pick(214, 738), size: pick(62, 68), cls: "ivory", start: at + 0.35, stagger: 0.04, lead: 1.2 });
  const g = drawing(s);
  const BARS = [
    { name: "Sider 2.2", value: 42893, y: pick(588, 1116), color: COLOR.clay },
    { name: "Redis 8.12", value: 9186, y: pick(724, 1312), color: COLOR.moss },
  ];
  const [x0, full] = pick([400, 1090], [EDGE, 900]);
  const snowed = CHRISTMAS ? 18 : 0; // room for what settles on the bars
  for (const [i, b] of BARS.entries()) {
    text(s, b.name, { x: pick(150, EDGE), y: b.y + pick(21, -58 - snowed), size: pick(38, 38), cls: "sans ivory", start: at + 0.8 + i * 0.12 });
    const w = (b.value / 42893) * full;
    const rect = svg("path", { fill: b.color }, g);
    s.parts.push((t) => {
      const p = outq(seg(t, at + 1.0 + i * 0.12, 1.5));
      rect.setAttribute("d", `M${x0} ${b.y}H${x0 + w * p}V${b.y + 98}H${x0}Z`);
    });
    if (CHRISTMAS) settled(s, g, x0 - 5, x0 + w + 5, b.y + 3, { start: at + 2.2 + i * 0.2, dur: 2.6, height: 24, drip: 15 });
    text(s, b.value.toLocaleString("en-US"), { x: pick(x0 + w + 32, W - EDGE), align: pick("left", "right"), y: b.y + pick(14, -72 - snowed), size: 52, cls: "ivory", start: at + 1.5 + i * 0.12 }).style.fontVariantNumeric = "tabular-nums";
  }
  text(s, pick(
    "Operations per second. 80% reads and 20% writes from 50 connections on one Apple M2 laptop, median of three runs.\nRedis is faster at plain writes. All results: siderdb.vercel.app",
    "Operations per second. 80% reads and 20% writes from\n50 connections on one Apple M2 laptop, median of\nthree runs. Redis is faster at plain writes.",
  ), { x: pick(150, EDGE), y: pick(908, 1470), size: pick(29, 34), cls: "sans ivory", start: at + 1.6, stagger: 0.008 }).style.color = "#b9c4c4";
}, COLOR.pine);

/* ---- 7. Redis clients ---- */
function bird(s, parent, x, y, k, at, wing, name) {
  const g = svg("g", {}, parent);
  const stroke = { stroke: COLOR.slate, "stroke-width": 5 };
  svg("path", { d: "M-10 -34L-16 2M-24 4L-16 2 -4 5M16 -36L14 2M6 4L14 2 26 5", ...stroke, "stroke-width": 4 }, g);
  svg("path", { d: "M-70 -78C-52 -112 -14 -128 20 -126C30 -160 82 -164 94 -128L122 -116 94 -108C92 -60 46 -30 -6 -32C-34 -33 -54 -44 -70 -56L-136 -28 -122 -60Z", fill: COLOR.ivory, ...stroke }, g);
  svg("path", { d: "M-56 -84C-24 -106 18 -104 38 -82C12 -52 -30 -50 -56 -84Z", fill: wing, ...stroke }, g);
  svg("circle", { cx: 70, cy: -130, r: 5, fill: COLOR.slate }, g);
  if (CHRISTMAS) hat(g, wing === COLOR.clay || wing === COLOR.rust ? COLOR.pine : COLOR.clay, 6.5).setAttribute("transform", "translate(56 -151) rotate(5) scale(-.72 .72)");
  s.parts.push((t) => {
    const p = seg(t, at, 0.75);
    const land = out(p);
    const hop = Math.abs(Math.sin(clamp((t - at - 1.05) / 0.32) * Math.PI)) * 16;
    const flap = Math.sin(t * 34) * (1 - land) * 14;
    g.style.visibility = p > 0 ? "visible" : "hidden";
    g.setAttribute("transform", `translate(${x + (1 - land) * -520} ${y - (1 - land) * 380 - hop + flap}) scale(${k}) rotate(${(1 - land) * 16})`);
  });
  const label = text(s, name, { x: x - 200, y: y + 52, size: pick(34, 40), cls: "mono", start: at + 0.55 });
  label.style.width = "400px";
  label.style.textAlign = "center";
}
scene(C.birds, C.copy + 0.8, null, (s) => {
  text(s, pick("Bring your Redis client.", "Bring your\nRedis client."), { x: EDGE, y: pick(150, 216), size: pick(132, 164), start: C.birds + 0.38 });
  const g = drawing(s);
  const sprig = (x, y, start) => {
    line(s, g, `M${x} ${y}C${x + 50} ${y - 52} ${x + 90} ${y - 92} ${x + 152} ${y - 114}`, { width: 7, start, dur: 0.4 });
    for (const [i, [dx, dy]] of [[152, -118], [100, -76], [192, -142]].entries()) pop(s, svg("circle", { r: 15 - i * 2, fill: i ? COLOR.ivory : COLOR.clay, stroke: COLOR.slate, "stroke-width": 4 }, g), x + dx, y + dy, start + 0.3 + i * 0.08);
  };
  if (CHRISTMAS) snow(s, { amount: 110 });
  if (TALL) {
    const low = CHRISTMAS ? 100 : 0; // hats need headroom
    if (CHRISTMAS) {
      lights(s, g, "M-30 1014C160 990 360 1022 560 1006S930 994 1110 1016", { start: C.birds + 0.4, wire: 0, gap: 72, skip: [[150, 450], [650, 930]] });
      lights(s, g, "M-30 1496C160 1520 300 1522 500 1508S900 1526 1110 1502", { start: C.birds + 0.6, wire: 0, gap: 72, skip: [[110, 390], [560, 820]] });
    }
    line(s, g, "M-30 1008C160 984 360 1016 560 1000S930 988 1110 1010", { width: 15, start: C.birds + 0.1, dur: 0.7 });
    line(s, g, `M1110 ${1396 + low}C900 ${1420 + low} 700 ${1386 + low} 500 ${1402 + low}S160 ${1414 + low} -30 ${1390 + low}`, { width: 15, start: C.birds + 0.3, dur: 0.7 });
    sprig(868, 1392 + low, C.birds + 0.8);
    bird(s, g, 300, 992, 1.42, C.birds + 0.3, COLOR.clay, "redis-cli");
    bird(s, g, 790, 988, 1.22, C.birds + 0.5, COLOR.pine, "redis-py");
    bird(s, g, 250, 1398 + low, 1.24, C.birds + 0.7, COLOR.moss, "go-redis");
    bird(s, g, 690, 1388 + low, 1.42, C.birds + 0.9, COLOR.rust, "ioredis");
    return;
  }
  if (CHRISTMAS) lights(s, g, "M-30 798C240 770 520 812 860 790S1500 772 1950 806", { start: C.birds + 0.4, wire: 0, gap: 74, skip: [[210, 450], [630, 850], [1020, 1240], [1410, 1590]] });
  line(s, g, "M-30 792C240 764 520 806 860 784S1500 766 1950 800", { width: 15, start: C.birds + 0.1, dur: 0.8 });
  sprig(1560, 782, C.birds + 0.6);
  bird(s, g, 330, 780, 1.3, C.birds + 0.3, COLOR.clay, "redis-cli");
  bird(s, g, 740, 786, 1.12, C.birds + 0.5, COLOR.pine, "redis-py");
  bird(s, g, 1130, 776, 1.36, C.birds + 0.7, COLOR.moss, "go-redis");
  bird(s, g, 1500, 772, 1.06, C.birds + 0.9, COLOR.rust, "ioredis");
}, COLOR.sand);

/* ---- 8. Backups ---- */
scene(C.copy, C.seed + 0.8, null, (s) => {
  text(s, "Back up\nwhile it runs.", { x: EDGE, y: pick(170, 216), size: pick(132, 164), start: C.copy + 0.38 });
  text(s, "> BACKUP friday", { x: EDGE + 6, y: pick(520, 610), size: pick(42, 50), cls: "mono", start: C.copy + 0.6 });
  const g = drawing(s);
  const ground = pick(898, 1500);
  line(s, g, horizon(ground), { width: 5, start: C.copy + 0.05, dur: 0.6 });
  tree(s, g, { x: pick(640, -210), y: ground - 772, scale: 2.07, roots: false, crown: COLOR.ivory, start: C.copy - 0.15, dur: 0.8, leavesOver: 1.6, thick: 0.75 });
  /* the same tree, small, under glass */
  if (CHRISTMAS) {
    snow(s, { amount: 110, floor: ground });
    settled(s, g, -30, W + 30, ground + 4, { start: C.copy + 0.2, dur: 2.4, height: 26, drip: 10, step: 84 });
  }
  const jar = svg("g", { transform: `translate(${pick(0, -462)} ${ground - 894 - (CHRISTMAS ? 46 : 0)})` }, g);
  const glass = svg("path", { d: "M560 892V740C560 600 926 600 926 740V892Z", fill: CHRISTMAS ? "#94bdac" : COLOR.ivory }, jar);
  s.parts.push((t) => glass.setAttribute("opacity", 0.9 * seg(t, C.copy + 1.0, 0.5)));
  tree(s, jar, { x: 382, y: 663, scale: 0.6, roots: false, crown: null, start: C.copy + 0.75, dur: 0.6, leavesOver: 0.3, thick: 1.1 });
  line(s, jar, "M560 892V740C560 600 926 600 926 740V892", { width: 5, start: C.copy + 1.1, dur: 0.6 });
  line(s, jar, "M530 894H956", { width: 11, start: C.copy + 1.35, dur: 0.4 });
  if (CHRISTMAS) globe(s, jar, C.copy + 1.2);
  line(s, jar, "M743 632V612M743 612C724 612 722 584 743 584S762 612 743 612", { width: 5, start: C.copy + 1.6, dur: 0.3 });
}, COLOR.sage);

/* ---- 9. One binary ---- */
scene(C.seed, C.end + 0.8, null, (s) => {
  text(s, "One binary.\nNo dependencies.", { x: EDGE, y: pick(170, 216), size: pick(132, 134), start: C.seed + 0.38 });
  text(s, pick("go install github.com/AgnibhaRay/sider/v2@v2.2.0", "go install github.com/\nAgnibhaRay/sider/v2@v2.2.0"), { x: EDGE + 6, y: pick(918, 1440), size: pick(38, 50), cls: "mono", start: C.seed + 0.75, stagger: 0.12 });
  const root = drawing(s);
  const [gx, ground, k] = pick([1420, 688, 1], [540, 1060, 1.12]);
  line(s, root, horizon(ground), { width: 5, start: C.seed + 0.05, dur: 0.6 });
  const g = svg("g", { transform: `translate(${gx} ${ground}) scale(${k})` }, root);
  line(s, g, "M0 84C-12 142 22 172 4 242M2 144C-24 162 -46 170 -62 200M8 174C34 188 48 200 58 226", { width: 6, start: C.seed + 0.75, dur: 0.7 });
  const seed = svg("g", {}, g);
  svg("path", { d: "M0 -62C46 -34 50 34 0 62C-50 34 -46 -34 0 -62Z", fill: COLOR.slate, stroke: COLOR.slate, "stroke-width": 5 }, seed);
  svg("path", { d: "M-16 -30C-26 -8 -26 12 -18 30", stroke: COLOR.sand, "stroke-width": 5 }, seed);
  pop(s, seed, 0, 60, C.seed + 0.25, { dur: 0.55, scale: 1.12 });
  line(s, g, "M0 2C-18 -68 26 -148 4 -258", { width: 11, start: C.seed + 0.75, dur: 0.75 });
  const leaf = (tx, ty, r, size, at, fill) => {
    const l = svg("g", {}, g);
    const inner = svg("g", { transform: `rotate(${r})` }, l);
    svg("path", { d: "M0 0C30 -64 110 -82 170 -40C124 22 48 40 0 0Z", fill, stroke: COLOR.slate, "stroke-width": 5 }, inner);
    svg("path", { d: "M8 -4C56 -22 98 -36 150 -38", stroke: COLOR.slate, "stroke-width": 3.5 }, inner);
    pop(s, l, tx, ty, at, { dur: 0.7, scale: size, extra: (t) => ` rotate(${Math.sin(t * 1.9 + r) * 2.4})` });
  };
  if (CHRISTMAS) {
    snow(s, { amount: 110, floor: ground });
    const tall = pick(0.96, 0.78);
    fir(s, g, 2, -34, tall, { start: C.seed + 0.95, lines: 5, trunk: false });
    star(s, g, 3, -46 - 440 * tall, 0.8, C.seed + 1.75);
    settled(s, root, -30, W + 30, ground + 4, { start: C.seed + 0.2, dur: 2.4, height: 26, drip: 10, step: 84 });
    return;
  }
  leaf(6, -148, -8, 1.05, C.seed + 1.15, COLOR.ivory);
  leaf(-2, -192, -150, 0.92, C.seed + 1.3, COLOR.sage);
  leaf(4, -254, -52, 1.1, C.seed + 1.45, COLOR.ivory);
}, COLOR.clay);

/* ---- 10. End card: Boxkeel's circle comes apart and becomes Sider's S ---- */
scene(C.end, 99, null, (s) => {
  const top = pick(222, 590);
  const size = pick(156, 190);
  if (CHRISTMAS) {
    snow(s, { amount: 170, start: C.end + 0.6 });
    wood(s, { start: C.end + 1.2, size: 1.05 });
  }
  const mark = svg("svg", { viewBox: "2 2 28 28", width: size, height: size, fill: "none" }, s.el);
  mark.style.cssText = `inset:auto;left:${(W - size) / 2}px;top:${top}px`;
  const box = svg("rect", { x: 3, y: 3, width: 26, height: 26, stroke: COLOR.slate, "stroke-width": 2 }, mark);
  const left = svg("path", { fill: COLOR.ivory }, mark);
  const right = svg("path", { fill: COLOR.ivory }, mark);
  s.parts.push((t) => {
    const p = outq(seg(t, C.end + 0.95, 1.0));
    const split = inout(seg(t, C.split, 0.8));
    const r = lerp(5, 6.5, split);
    const d = (split * r) / 2;
    mark.style.opacity = p;
    mark.style.transform = `translateY(${(1 - p) * 30}px)`;
    box.setAttribute("fill", `color-mix(in oklab, #d97757 ${split * 100}%, #0a65db)`);
    left.setAttribute("d", `M16.02 ${16 - d - r}A${r} ${r} 0 0 0 16.02 ${16 - d + r}Z`);
    right.setAttribute("d", `M15.98 ${16 + d - r}A${r} ${r} 0 0 1 15.98 ${16 + d + r}Z`);
  });
  text(s, "Sider 2.2", { y: top + size + pick(22, 34), size: pick(184, 236), align: "center", start: C.split + 0.35, stagger: 0.12, lead: 1.05 });
  text(s, CHRISTMAS ? "Available today. Merry Christmas." : "Available today", { y: top + size + pick(230, CHRISTMAS ? 306 : 298), size: pick(58, CHRISTMAS ? 60 : 72), align: "center", start: C.split + 0.8 });
  if (CHRISTMAS) {
    const cap = hat(cutout(s));
    const k = size / 158;
    s.parts.push((t) => {
      const p = seg(t, C.hat - 0.5, 0.5);
      const squash = Math.sin(clamp((t - C.hat) / 0.3) * Math.PI) * 0.16;
      cap.style.visibility = p > 0 ? "visible" : "hidden";
      cap.setAttribute("transform", `translate(${W / 2 - size * 0.3} ${top + size * 0.07 - (1 - p * p) * (top + 160)}) rotate(${-24 - (1 - p) * 40}) scale(${-k * (1 + squash)} ${k * (1 - squash)})`);
    });
  }
  if (TALL) {
    lockup(s, ["An open-source project"], { y: top + size + 432, size: 42, start: C.split + 1.2 });
    lockup(s, ["from", BOXKEEL], { y: top + size + 496, size: 42, start: C.split + 1.35 });
    text(s, "siderdb.vercel.app", { y: top + size + 592, size: 42, cls: "sans", align: "center", start: C.split + 1.6, weight: 500 });
  } else {
    lockup(s, ["An open-source project from", BOXKEEL], { y: top + size + 340, size: 36, start: C.split + 1.2 });
    text(s, "siderdb.vercel.app", { y: top + size + 420, size: 36, cls: "sans", align: "center", start: C.split + 1.5, weight: 500 });
  }
});

/* ---- the paper between the scenes ---- */
const phase = (t) => 0.08 + t * 0.022;
const WIPES = [
  { at: C.tree - 0.35, dur: 1.5, sheets: [COLOR.sand, COLOR.sage], over: 4 },
  { at: C.numbers - 0.5, dur: 1.15, sheets: [COLOR.clay, COLOR.pine], over: 5 },
  { at: C.birds - 0.5, dur: 1.05, sheets: [COLOR.clay, COLOR.sand], over: 6 },
  { at: C.copy - 0.5, dur: 1.05, sheets: [COLOR.ivory, COLOR.sage], over: 7, side: true },
  { at: C.seed - 0.5, dur: 1.05, sheets: [COLOR.pine, COLOR.clay], over: 8 },
];
function drawPaper(t) {
  if (t < C.flood) return null;
  if (t < C.write + 0.3) {
    // rises over the dark, opens for the title, then opens until nothing else is left
    const rise = sine(seg(t, C.flood, 2.7)) * 0.95 + 0.05;
    const open = 1.0 * out(seg(t, C.title - 1.1, 1.7)) + 0.05 * seg(t, C.title, 3) + 4.4 * inout(seg(t, C.titleOut, 1.35));
    const covered = t > C.flood + 2.7;
    paper({ phase: phase(t), open, drift: t, rise, sheets: covered ? [] : [COLOR.clay, COLOR.sand, COLOR.sage, "strata"] });
    return 2;
  }
  if (t >= C.end - 0.45) {
    const covered = t > C.end + 1.55;
    const open = 1.14 * out(seg(t, C.end + 0.35, 1.7)) + 0.08 * seg(t, C.end + 1, 9);
    paper({ phase: phase(t), open, drift: t, rise: sine(seg(t, C.end - 0.45, 1.8)), sheets: covered ? [] : [COLOR.sage, COLOR.sand, "strata"] });
    return 9;
  }
  const w = WIPES.findLast((v) => t >= v.at);
  if (!w) return null;
  paper({ drift: t, rise: sine(seg(t, w.at, w.dur)), side: w.side, sheets: w.sheets });
  return w.over;
}

const curtain = document.createElement("div");
curtain.style.cssText = `position:absolute;inset:0;z-index:999;background:${COLOR.ivory}`;
stage.append(curtain);

window.seek = (t) => {
  const under = drawPaper(t);
  canvas.style.visibility = under === null ? "hidden" : "visible";
  if (under !== null) canvas.style.zIndex = under * 2 + 1;
  for (const s of scenes) {
    const on = t >= s.from && t < s.to;
    s.el.style.visibility = on ? "visible" : "hidden";
    s.el.style.display = on ? "block" : "none";
    if (on) for (const p of s.parts) p(t);
    if (s.ground) s.el.style.background = Number(canvas.style.zIndex) > Number(s.el.style.zIndex) ? s.ground : "none";
  }
  curtain.style.opacity = Math.max(1 - seg(t, 0, 0.35), inout(seg(t, C.fade, 1.3)));
  return true;
};
window.ready = document.fonts
  .load('400 190px "Source Serif 4"')
  .then(() => Promise.all([document.fonts.load('400 40px "Hanken Grotesk"'), document.fonts.load('500 40px "Hanken Grotesk"'), document.fonts.load('400 72px "JetBrains Mono"'), document.fonts.load('500 40px "JetBrains Mono"'), document.fonts.load('700 40px "Space Grotesk"')]))
  .then(() => {
    for (const s of scenes) s.ready?.();
    return seek(0);
  });
