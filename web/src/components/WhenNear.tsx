"use client";

import React, { useEffect, useRef, useState } from "react";

interface WhenNearProps {
  children: React.ReactNode;
  className?: string;
}

/* Renders its children once the reader has scrolled close to them. */
export function WhenNear({ children, className }: WhenNearProps) {
  const ref = useRef<HTMLDivElement>(null);
  const [near, setNear] = useState(false);

  useEffect(() => {
    const observer = new IntersectionObserver(([entry]) => entry.isIntersecting && setNear(true), {
      rootMargin: "400px 0px",
    });
    if (ref.current) observer.observe(ref.current);
    return () => observer.disconnect();
  }, []);

  return (
    <div ref={ref} className={className}>
      {near && children}
    </div>
  );
}
