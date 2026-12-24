import { useEffect, useState } from "react";
import { type ConsoleError, toConsoleError } from "./source";

interface PollState<T> {
  source?: () => Promise<T>;
  data?: T;
  error?: ConsoleError;
}

/* Calls load now, whenever it changes and, if ms is given, that long after each
   answer while the page is visible. load must be stable (useCallback). After an
   error the last data is kept. */
export function usePoll<T>(load: () => Promise<T>, ms?: number) {
  const [state, setState] = useState<PollState<T>>({});
  const [round, setRound] = useState(0);

  useEffect(() => {
    let active = true;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const again = () => {
      if (active && ms) timer = setTimeout(run, ms);
    };
    const run = () => {
      if (document.hidden && ms) return again();
      load()
        .then(
          (data) => active && setState({ source: load, data }),
          (error) => active && setState((prev) => ({ source: load, data: prev.data, error: toConsoleError(error) }))
        )
        .finally(again);
    };
    run();
    return () => {
      active = false;
      clearTimeout(timer);
    };
  }, [load, ms, round]);

  return {
    data: state.data,
    error: state.error,
    /* The answer belongs to an earlier load. */
    pending: state.source !== load,
    refresh: () => setRound((n) => n + 1),
  };
}
