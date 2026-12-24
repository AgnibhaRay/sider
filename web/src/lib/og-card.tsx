import { ImageResponse } from "next/og";

interface Card {
  site: string;
  tag: string;
  headline: [string, string];
  body: string;
  facts: { label: string; value: string }[];
  colors: { background: string; ink: string; muted: string; accent: string; line: string };
}

export const OG_SIZE = { width: 1200, height: 630 };

export const DARK = { background: "#0e0e0e", ink: "#ffffff", muted: "#a7a9ac", accent: "#7084ff", line: "#414042" };
export const PUTTY = { background: "#c4c3b6", ink: "#000000", muted: "#595855", accent: "#000000", line: "#8f8e83" };

export function renderCard({ site, tag, headline, body, facts, colors }: Card) {
  return new ImageResponse(
    (
      <div
        style={{
          width: "100%",
          height: "100%",
          display: "flex",
          flexDirection: "column",
          justifyContent: "space-between",
          padding: "64px 80px",
          backgroundColor: colors.background,
          color: colors.ink,
        }}
      >
        <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
          <span style={{ fontSize: 30, fontWeight: 700 }}>{site}</span>
          <span
            style={{
              padding: "8px 20px",
              borderRadius: 30,
              border: `1px solid ${colors.line}`,
              fontSize: 18,
              color: colors.muted,
            }}
          >
            {tag}
          </span>
        </div>
        <div style={{ display: "flex", flexDirection: "column", gap: 22 }}>
          <div style={{ display: "flex", flexDirection: "column", fontSize: 72, lineHeight: 1.08, letterSpacing: "-0.03em" }}>
            <span>{headline[0]}</span>
            <span style={{ color: colors.accent }}>{headline[1]}</span>
          </div>
          <span style={{ fontSize: 25, lineHeight: 1.4, color: colors.muted, maxWidth: 960 }}>{body}</span>
        </div>
        <div style={{ display: "flex", gap: 56, paddingTop: 26, borderTop: `1px solid ${colors.line}` }}>
          {facts.map((f) => (
            <div key={f.label} style={{ display: "flex", flexDirection: "column", gap: 4 }}>
              <span style={{ fontSize: 15, color: colors.muted }}>{f.label}</span>
              <span style={{ fontSize: 22 }}>{f.value}</span>
            </div>
          ))}
        </div>
      </div>
    ),
    OG_SIZE
  );
}
