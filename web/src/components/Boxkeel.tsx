import React from "react";
import { Space_Grotesk } from "next/font/google";

const grotesk = Space_Grotesk({ subsets: ["latin"], weight: "700", display: "swap" });

/* The mark and name of Boxkeel, which Sider is a project of, sized to the text around
   it. Not a link yet: Boxkeel has no public site. */
export function Boxkeel({ inverted = false }: { inverted?: boolean }) {
  return (
    <span className={grotesk.className} style={{ whiteSpace: "nowrap", fontWeight: 700, letterSpacing: "-0.01em" }}>
      <svg width="1em" height="1em" viewBox="2 2 28 28" fill="none" aria-hidden="true" style={{ display: "inline-block", verticalAlign: "-0.13em", marginRight: "0.32em" }}>
        <rect x="3" y="3" width="26" height="26" fill="#0a65db" stroke={inverted ? "#fff9f0" : "#000609"} strokeWidth="2" />
        <circle cx="16" cy="16" r="5" fill="#fff9f0" />
      </svg>
      Boxkeel
    </span>
  );
}
