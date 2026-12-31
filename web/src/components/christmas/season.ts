import { useSyncExternalStore } from "react";

/* The decorations go up on December 18 and come down after Twelfth Night, every year. */
export function isChristmas(date: Date): boolean {
  const [month, day] = [date.getMonth(), date.getDate()];
  return (month === 11 && day >= 18) || (month === 0 && day <= 6);
}

/* The year that is being welcomed, from New Year's Eve until the decorations come down.
   left: seconds until it begins, 0 once it has. */
export function newYear(date: Date): { year: number; left: number } | null {
  const [year, month, day] = [date.getFullYear(), date.getMonth(), date.getDate()];
  if (month === 11 && day === 31) return { year: year + 1, left: Math.ceil((+new Date(year + 1, 0, 1) - +date) / 1000) };
  return month === 0 && isChristmas(date) ? { year, left: 0 } : null;
}

const STORED = "sider-snow";
const REDUCED = "(prefers-reduced-motion: reduce)";
const listeners = new Set<() => void>();
let chosen: "on" | "off" | null = null; // on this visit, also where storage is refused

function choice() {
  if (chosen) return chosen;
  try {
    return localStorage.getItem(STORED);
  } catch {
    return null;
  }
}

function setSnowing(on: boolean) {
  chosen = on ? "on" : "off";
  try {
    localStorage.setItem(STORED, chosen);
  } catch {}
  listeners.forEach((tell) => tell());
}

const never = () => () => {};
const asked = (name: string) => new URLSearchParams(window.location.search).has(name);

/* The reader's own calendar decides, so the server renders the page without decorations.
   They take no room, so nothing moves when they appear. ?christmas shows them all year,
   and ?newyear those of New Year too. */
export function useChristmas(): boolean {
  return useSyncExternalStore(
    never,
    () => isChristmas(new Date()) || asked("christmas") || asked("newyear"),
    () => false
  );
}

/* A page may stay open past midnight */
const everySecond = (onChange: () => void) => {
  const timer = setInterval(onChange, 1000);
  return () => clearInterval(timer);
};

/* The year being welcomed, or 0. */
export function useNewYear(): number {
  return useSyncExternalStore(
    everySecond,
    () => {
      const now = new Date();
      return newYear(now)?.year ?? (asked("newyear") ? now.getFullYear() + (now.getMonth() > 5 ? 1 : 0) : 0);
    },
    () => 0
  );
}

/* Seconds until it begins, 0 once it has. */
export function useSecondsLeft(): number {
  return useSyncExternalStore(
    everySecond,
    () => newYear(new Date())?.left ?? 0,
    () => 0
  );
}

/* Snow falls unless the reader has stopped it, here or by asking for less motion. */
export function useSnowing(): [boolean, (on: boolean) => void] {
  const snowing = useSyncExternalStore(
    (onChange) => {
      const reduced = window.matchMedia(REDUCED);
      listeners.add(onChange);
      reduced.addEventListener("change", onChange);
      return () => {
        listeners.delete(onChange);
        reduced.removeEventListener("change", onChange);
      };
    },
    () => (choice() ? choice() === "on" : !window.matchMedia(REDUCED).matches),
    () => false
  );
  return [snowing, setSnowing];
}
