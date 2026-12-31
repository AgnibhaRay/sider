"use client";

import React, { useEffect, useRef, useState } from "react";
import { prefersReducedMotion } from "@/lib/motion";
import styles from "./release.module.css";

/* A silent 20 second loop. Its source is in art/. Readers who ask for less motion
   get the first frame and can start it themselves. Children lie on top of it. */
export function HeroVideo({ children }: { children?: React.ReactNode }) {
  const ref = useRef<HTMLVideoElement>(null);
  const [playing, setPlaying] = useState(false);
  const stopped = useRef(false); // by the reader, so scrolling back must not restart it

  useEffect(() => {
    const video = ref.current;
    if (!video) return;
    stopped.current = prefersReducedMotion();
    const observer = new IntersectionObserver(([entry]) => {
      if (!entry.isIntersecting) video.pause();
      else if (!stopped.current) video.play().catch(() => {}); // refused, for example to save power
    });
    observer.observe(video);
    return () => observer.disconnect();
  }, []);

  const toggle = () => {
    const video = ref.current;
    if (!video) return;
    stopped.current = !video.paused;
    if (video.paused) video.play().catch(() => {});
    else video.pause();
  };

  return (
    <figure className={styles.plate}>
      <video
        ref={ref}
        muted
        loop
        playsInline
        preload="metadata"
        poster="/art/poster.jpg"
        width={1600}
        height={854}
        aria-label="Abstract animation: layers of coloured paper slowly fold into one another."
        onPlay={() => setPlaying(true)}
        onPause={() => setPlaying(false)}
      >
        <source src="/art/strata-small.mp4" type="video/mp4" media="(max-width: 640px)" />
        <source src="/art/strata.webm" type="video/webm; codecs=av01.0.08M.08" />
        <source src="/art/strata.mp4" type="video/mp4" />
      </video>
      <button type="button" onClick={toggle} aria-label={playing ? "Pause animation" : "Play animation"}>
        <svg width="16" height="16" viewBox="0 0 16 16" fill="currentColor" aria-hidden="true">
          <path d={playing ? "M3.5 2h3v12h-3zM9.5 2h3v12h-3z" : "M4 2l10 6-10 6z"} />
        </svg>
      </button>
      {children}
    </figure>
  );
}
