/* The console writes through the line protocol, which splits at spaces and trims
   the line. These helpers refuse what it would silently change. */

const SPACE = /[\s\u0085]/;

/* Why a key cannot be used in a line command, or null. */
export function keyProblem(key: string): string | null {
  if (key === "") return "Enter a key.";
  return SPACE.test(key) ? "The console cannot use keys with spaces. Use a Redis client instead." : null;
}

export function putCommand(key: string, value: string, ttl: string): { command: string } | { problem: string } {
  const problem = keyProblem(key);
  if (problem) return { problem };
  if (value === "" || SPACE.test(value.at(-1)!)) {
    return { problem: "The console cannot store a value that is empty or ends with a space or line break." };
  }
  if (ttl === "") return { command: `PUT ${key} ${value}` };
  if (!/^[1-9][0-9]*$/.test(ttl)) return { problem: "The time to live must be a whole number of seconds." };
  return { command: `PUTEX ${key} ${ttl} ${value}` };
}
