import { useSyncExternalStore } from "react";

/* The decorations go up on December 18 and come down after Twelfth Night, every year. */
export function isChristmas(date: Date): boolean {
  const [month, day] = [date.getMonth(), date.getDate()];
  return (month === 11 && day >= 18) || (month === 0 && day <= 6);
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

/* The reader's own calendar decides, so the server renders the page without decorations.
   They take no room, so nothing moves when they appear. ?christmas shows them all year. */
export function useChristmas(): boolean {
  return useSyncExternalStore(
    never,
    () => isChristmas(new Date()) || new URLSearchParams(window.location.search).has("christmas"),
    () => false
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
