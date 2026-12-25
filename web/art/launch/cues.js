/* The timing of the launch film, shared by the picture (film.html) and the sound
   (score.mjs). Seconds. The music runs at 75 beats a minute, so a bar is 3.2 s and
   every scene starts on one. */
(() => {
  const BAR = 3.2;
  const typing = (text, start, seed) => {
    let s = seed;
    let t = start;
    return [...text].map((ch) => {
      const at = t;
      s = (s * 1664525 + 1013904223) % 4294967296;
      t += (ch === " " ? 0.1 : 0.05) + (s / 4294967296) * 0.045;
      return at;
    });
  };
  const SET = "SET order:1042 paid";
  const GET = "GET order:1042";
  globalThis.CUES = {
    BAR,
    TALL_TEMPO: 0.914, // the 9:16 film runs 9% faster, because stories stop at 60 seconds
    END: 65,
    SET,
    setKeys: typing(SET, 0.9, 7),
    ok: BAR, // the reply
    promise: 2 * BAR,
    cut: 3 * BAR, // the power goes
    dark: 3 * BAR + 0.95,
    GET,
    getKeys: typing(GET, 4 * BAR + 0.35, 11),
    paid: 15.2,
    flood: 16.1, // paper covers the dark
    title: 6 * BAR,
    titleOut: 22.7,
    write: 23.6,
    queue: 24.9,
    log: 26.4,
    sync: 28.0,
    ack: 29.6,
    tree: 10 * BAR,
    numbers: 12 * BAR,
    birds: 14 * BAR,
    copy: 15 * BAR,
    seed: 16 * BAR,
    end: 17 * BAR,
    split: 17 * BAR + 2 * (BAR / 4), // Boxkeel becomes Sider
    hat: 17 * BAR + 4 * (BAR / 4), // Christmas only: it lands on the mark
    fade: 63.4,
  };
})();
