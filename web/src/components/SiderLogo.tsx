import React from "react";

interface SiderLogoProps {
  size?: number;
  className?: string;
  /* For dark backgrounds. */
  inverted?: boolean;
}

/* Boxkeel's circle, cut in two and slid apart by one radius until it reads as an S.
   The same drawing is in app/icon.svg, .github/assets/logo.svg and art/launch/film.js. */
export function SiderLogo({ size = 36, className = "", inverted = false }: SiderLogoProps) {
  return (
    <svg width={size} height={size} viewBox="2 2 28 28" fill="none" className={`shrink-0 ${className}`} aria-hidden="true">
      <rect x="3" y="3" width="26" height="26" fill="#d97757" stroke={inverted ? "#faf9f5" : "#141413"} strokeWidth="2" />
      <path d="M16 6.25A6.5 6.5 0 0 0 16 19.25ZM16 12.75A6.5 6.5 0 0 1 16 25.75Z" fill="#faf9f5" />
    </svg>
  );
}
