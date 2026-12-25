import { ImageResponse } from "next/og";

/* The marks of SiderLogo.tsx and Boxkeel.tsx, drawn again because the image renderer
   takes no components with fonts or classes. */
const Mark = ({ size, stroke, boxkeel = false }: { size: number; stroke: string; boxkeel?: boolean }) => (
  <svg width={size} height={size} viewBox="2 2 28 28" fill="none">
    <rect x="3" y="3" width="26" height="26" fill={boxkeel ? "#0a65db" : "#d97757"} stroke={stroke} strokeWidth="2" />
    {boxkeel ? (
      <circle cx="16" cy="16" r="5" fill="#fff9f0" />
    ) : (
      <path d="M16 6.25A6.5 6.5 0 0 0 16 19.25ZM16 12.75A6.5 6.5 0 0 1 16 25.75Z" fill="#faf9f5" />
    )}
  </svg>
);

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
export const IVORY = { background: "#faf9f5", ink: "#141413", muted: "#63625c", accent: "#c05f3f", line: "#cfccc0" };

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
          <div style={{ display: "flex", alignItems: "center", gap: 18, fontSize: 32, fontWeight: 700 }}>
            <Mark size={56} stroke={colors.ink} />
            <span>{site}</span>
            <span style={{ fontSize: 22, fontWeight: 400, color: colors.muted, marginLeft: 6 }}>from</span>
            <Mark size={24} stroke={colors.ink} boxkeel />
            <span style={{ fontSize: 24, marginLeft: -8 }}>Boxkeel</span>
          </div>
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
