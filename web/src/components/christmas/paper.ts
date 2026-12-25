/* The palette of the Christmas film, art/launch/film.html. */
export const PAPER = { snow: "#fffefb", frost: "#c3d9dc", ivory: "#faf9f5", slate: "#141413", clay: "#cf4432", rust: "#96291f", moss: "#5f9079", sand: "#edcb85", pine: "#163a31" };

/* The same numbers on every visit, so drifts and trees keep their shape. */
export function random(seed: number): () => number {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/* Snow lying on an edge at y = 0, from 0 to width: uneven on top, dripping a little below. */
export function drift(width: number, height: number, drip: number, seed: number): string {
  const rnd = random(seed);
  const n = Math.max(3, Math.round(width / (height * 2.2)));
  const point = (i: number, y: number): [number, number] => [Math.round((width * i) / n), Math.round(y * 10) / 10];
  const curve = (points: [number, number][]) =>
    points
      .slice(1)
      .map(([x, y], i) => `Q${points[i][0]} ${points[i][1]} ${(points[i][0] + x) / 2} ${(points[i][1] + y) / 2}`)
      .join("");
  const end = (i: number) => i === 0 || i === n;
  const above = Array.from({ length: n + 1 }, (_, i) => point(i, -height * (end(i) ? 0.12 : 0.6 + 0.4 * rnd())));
  const below = Array.from({ length: n + 1 }, (_, i) => point(i, end(i) ? 0 : 1 + drip * rnd())).reverse();
  return `M0 0${curve(above)}L${width} 0${curve(below)}L0 0Z`;
}
